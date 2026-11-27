// The ONLY switch between mock data and the real gateway.
// - Live (default in a production build): EventSource on the RELATIVE url `events`, resolved against
//   document.baseURI, so the page works under any path prefix (Condense serves it at
//   https://app.condense.io/<deployment-uuid>/). VITE_SSE_URL overrides it (e.g. a dev server).
// - Mock: `npm run dev` without VITE_SSE_URL, or any build opened with `?mock` in the URL.
// The browser never calls /demo/inject: no demo token ships in the public bundle
// (the demo inject is tools/demo_inject.py, which reads DEMO_TOKEN from env).
import { EVENT_TYPES, type ConnStatus, type HmEvent } from './types';

export interface Source {
  /** Only in mock mode: a local "inject pothole". Undefined in live mode. */
  inject?: () => void;
  close(): void;
}

export function sseUrl(): string | null {
  const override = import.meta.env.VITE_SSE_URL as string | undefined;
  if (override) return override;
  if (new URLSearchParams(location.search).has('mock')) return null;
  if (import.meta.env.DEV) return null;
  return new URL('events', document.baseURI).toString();
}

export async function connect(onEvent: (ev: HmEvent) => void, onStatus: (s: ConnStatus) => void): Promise<Source> {
  const url = sseUrl();
  if (!url) {
    onStatus('mock');
    const { startMock } = await import('./mock');
    const m = startMock(onEvent);
    return { inject: () => m.inject(), close: () => m.stop() };
  }
  onStatus('connecting');
  const es = new EventSource(url);
  es.onopen = () => onStatus('live');
  es.onerror = () => onStatus('reconnecting'); // EventSource retries by itself; gateway resends `snapshot`
  for (const t of EVENT_TYPES) {
    es.addEventListener(t, (msg) => {
      try { onEvent({ type: t, data: JSON.parse((msg as MessageEvent<string>).data) } as HmEvent); }
      catch (err) { console.warn('bad SSE payload', t, err); }
    });
  }
  return { close: () => es.close() };
}
