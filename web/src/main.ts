// Integrator: holds state, wires source -> map + UI. Contract: CONTRACT.md / src/types.ts.
import './tokens.css';
import type { Advisory, HazardCell, HmEvent, RoaddeskRow, VanPosition } from './types';
import { connect, type Source } from './source';
import type { HmMap } from './map';
import { createUI } from './ui';

const THEME_KEY = 'hazardmesh.theme';
const html = document.documentElement;
try { const t = localStorage.getItem(THEME_KEY); if (t === 'light' || t === 'dark') html.dataset.theme = t; } catch { /* storage blocked */ }
if (!html.dataset.theme) html.dataset.theme = 'dark';

const vans = new Map<string, VanPosition>();
const hazards = new Map<string, HazardCell>();
const roaddesk = new Map<string, RoaddeskRow>();
const advisories = new Map<string, Advisory>();
const latencies: number[] = []; // ms, last 200
// A pothole and a harsh-braking hotspot can share one H3 cell; braking is keyed "hb:"+cell (same key the gateway tombstones).
const hazardKey = (c: HazardCell): string => (c.type === 'harsh_braking' ? 'hb:' + c.cell_id : c.cell_id);
let selected: string | null = null;
let map: HmMap | null = null;

const ui = createUI(document.getElementById('app')!, {
  onInject: () => { src?.inject?.(); },
  onTab: (tab) => { ui.setTab(tab); if (tab === 'map') requestAnimationFrame(() => map?.resize()); },
  onToggleTheme: () => {
    html.dataset.theme = html.dataset.theme === 'light' ? 'dark' : 'light';
    try { localStorage.setItem(THEME_KEY, html.dataset.theme); } catch { /* ignore */ }
    map?.refreshTheme();
  },
  onSelectVan: (id) => selectVan(id),
});
// MapLibre + deck.gl are ~2 MB: load them in their own chunks after the shell has painted.
import('./map').then(({ createMap }) => {
  map = createMap(ui.mapContainer, { onVanClick: (id) => selectVan(id) });
  map.setSelectedVan(selected);
  dirty = hazardsDirty = true;
}).catch((e) => console.error('map failed to load', e));
window.addEventListener('resize', () => map?.resize());

function selectVan(id: string | null): void { selected = id; map?.setSelectedVan(id); dirty = true; }

function recordLatency(eventTs: number): void {
  const d = Date.now() - eventTs;
  if (!Number.isFinite(d) || d < 0 || d > 600_000) return;
  latencies.push(d);
  if (latencies.length > 200) latencies.splice(0, latencies.length - 200);
}
function pct(sorted: number[], p: number): number { return sorted[Math.min(sorted.length - 1, Math.floor(p * (sorted.length - 1) + 0.5))]; }

let dirty = true, hazardsDirty = true, deskDirty = true;
function handle(ev: HmEvent): void {
  switch (ev.type) {
    case 'snapshot':
      vans.clear(); hazards.clear(); roaddesk.clear();
      ev.data.vans.forEach((v) => vans.set(v.vehicle_id, v));
      ev.data.hazards.forEach((c) => hazards.set(hazardKey(c), c));
      ev.data.roaddesk.forEach((r) => roaddesk.set(r.cell_id, r));
      ui.setHealth(ev.data.health); ui.setAccuracy(ev.data.accuracy); ui.setAlerts(ev.data.alerts ?? []);
      hazardsDirty = deskDirty = true; break;
    case 'van_position': vans.set(ev.data.vehicle_id, ev.data); recordLatency(ev.data.event_ts_ms); break;
    case 'hazard_cell': hazards.set(hazardKey(ev.data), ev.data); recordLatency(ev.data.event_ts_ms); hazardsDirty = true; break;
    case 'hazard_removed': // tombstone: the cell was purged, drop it from the map and the road desk
      hazards.delete(ev.data.cell_id); roaddesk.delete(ev.data.cell_id); hazardsDirty = deskDirty = true; break;
    case 'roaddesk_row': roaddesk.set(ev.data.cell_id, ev.data); deskDirty = true; break;
    case 'advisory': {
      const prev = advisories.get(ev.data.vehicle_id);
      advisories.set(ev.data.vehicle_id, ev.data);
      if (!prev || prev.cell_id !== ev.data.cell_id || prev.valid_until_ms < Date.now()) ui.showToast(ev.data);
      break;
    }
    case 'latency_sample': recordLatency(ev.data.event_ts_ms); break;
    case 'topic_health': ui.setHealth(ev.data); break;
    case 'accuracy_stats': ui.setAccuracy(ev.data); break;
    case 'vehicle_alert': ui.addAlert(ev.data); break;
  }
  dirty = true;
}

// Render at most 5x per second; events can arrive at 40+/s.
setInterval(() => {
  if (!dirty) return;
  dirty = false;
  const now = Date.now();
  for (const [k, a] of advisories) if (a.valid_until_ms < now) advisories.delete(k);
  const vanList = [...vans.values()];
  map?.setVans(vanList);
  ui.setVanList(vanList, advisories);
  const v = selected ? vans.get(selected) ?? null : null;
  ui.setVanPanel(v, v ? advisories.get(v.vehicle_id) ?? null : null);
  if (hazardsDirty) {
    hazardsDirty = false;
    const cells = [...hazards.values()];
    map?.setHazards(cells);
    const c = { suspect: 0, confirmed: 0, expired: 0 };
    const b = { suspect: 0, confirmed: 0 };
    cells.forEach((x) => {
      if (x.type !== 'harsh_braking') c[x.state]++;
      else if (x.state !== 'expired') b[x.state]++;
    });
    ui.setHazardCounts(c, b);
  }
  if (deskDirty) { deskDirty = false; ui.setRoaddesk([...roaddesk.values()]); }
  if (latencies.length) {
    const s = [...latencies].sort((a, b) => a - b);
    ui.setLatency(pct(s, 0.5), pct(s, 0.95), s.length);
  } else ui.setLatency(null, null, 0);
}, 200);

let src: Source | null = null;
connect(handle, (s) => ui.setConnection(s)).then((s) => { src = s; ui.setInjectAvailable(!!s.inject); });
ui.setTab('map');
