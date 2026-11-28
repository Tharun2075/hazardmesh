import './styles.css';
import type {
  AccuracyStats,
  Advisory,
  ConnStatus,
  HazardState,
  RoaddeskRow,
  TopicHealth,
  VanPosition,
  VehicleAlert,
} from './types';

export interface UIHandlers {
  onInject(): void;
  onTab(tab: 'map' | 'desk'): void;
  onToggleTheme(): void;
  onSelectVan(vehicle_id: string | null): void;
}

export interface HmUI {
  mapContainer: HTMLElement;
  setTab(tab: 'map' | 'desk'): void;
  setConnection(s: ConnStatus): void;
  setVanPanel(van: VanPosition | null, advisory: Advisory | null): void;
  setVanList(vans: VanPosition[], advisories: Map<string, Advisory>): void;
  setLatency(p50_ms: number | null, p95_ms: number | null, samples: number): void;
  setHealth(h: TopicHealth | null): void;
  setHazardCounts(
    c: { suspect: number; confirmed: number; expired: number },
    brake?: { suspect: number; confirmed: number },
  ): void;
  setRoaddesk(rows: RoaddeskRow[]): void;
  setAccuracy(a: AccuracyStats | null): void;
  setAlerts(alerts: VehicleAlert[]): void;
  addAlert(a: VehicleAlert): void;
  setInjectAvailable(on: boolean): void;
  showToast(a: Advisory): void;
}

const ALERT_LABELS: Record<VehicleAlert['rule'], string> = {
  low_tyre_pressure: 'Low tyre pressure',
  tyre_imbalance: 'Tyre imbalance',
  engine_overheat: 'Engine hot',
  low_fuel: 'Low fuel',
};
const ALERT_UNITS: Record<VehicleAlert['unit'], string> = { psi: ' psi', C: ' °C', pct: '%' };
const MAX_ALERTS_SHOWN = 6;

const SVG_NS = 'http://www.w3.org/2000/svg';
const COMPASS_DIRS = ['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW'] as const;

const CONN_LABELS: Record<ConnStatus, string> = {
  mock: 'Mock data',
  connecting: 'Connecting',
  live: 'Live',
  reconnecting: 'Reconnecting',
};

const STATE_ORDER: Record<HazardState, number> = {
  confirmed: 0,
  suspect: 1,
  expired: 2,
};

const STATE_LABELS: Record<HazardState, string> = {
  suspect: 'Suspect',
  confirmed: 'Confirmed',
  expired: 'Expired',
};

function el<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  className?: string,
  text?: string,
): HTMLElementTagNameMap[K] {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function svgEl<K extends keyof SVGElementTagNameMap>(
  tag: K,
  attrs: Record<string, string>,
): SVGElementTagNameMap[K] {
  const node = document.createElementNS(SVG_NS, tag) as SVGElementTagNameMap[K];
  for (const [k, v] of Object.entries(attrs)) {
    node.setAttribute(k, v);
  }
  return node;
}

function createHexIcon(state: HazardState, size = 18): SVGSVGElement {
  const svg = svgEl('svg', {
    width: String(size),
    height: String(size),
    viewBox: '0 0 24 24',
    'aria-hidden': 'true',
    class: `hm-hex hm-hex--${state}`,
  });
  const attrs: Record<string, string> = {
    points: '12,2 21,7 21,17 12,22 3,17 3,7',
    stroke: 'currentColor',
    'stroke-width': '2',
    'stroke-linejoin': 'round',
  };
  if (state === 'confirmed') {
    attrs.fill = 'currentColor';
  } else if (state === 'suspect') {
    attrs.fill = 'none';
  } else {
    attrs.fill = 'none';
    attrs['stroke-dasharray'] = '3.5 2.5';
  }
  svg.appendChild(svgEl('polygon', attrs));
  return svg;
}

function createWarningTriangleIcon(size = 22): SVGSVGElement {
  const svg = svgEl('svg', {
    width: String(size),
    height: String(size),
    viewBox: '0 0 24 24',
    fill: 'none',
    stroke: 'currentColor',
    'stroke-width': '2',
    'stroke-linecap': 'round',
    'stroke-linejoin': 'round',
    'aria-hidden': 'true',
    class: 'hm-warn-svg',
  });
  svg.appendChild(
    svgEl('path', {
      d: 'M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z',
    }),
  );
  svg.appendChild(svgEl('line', { x1: '12', y1: '9', x2: '12', y2: '13' }));
  svg.appendChild(svgEl('line', { x1: '12', y1: '17', x2: '12.01', y2: '17' }));
  return svg;
}

function createThemeIcon(): SVGSVGElement {
  const svg = svgEl('svg', {
    width: '18',
    height: '18',
    viewBox: '0 0 24 24',
    fill: 'none',
    stroke: 'currentColor',
    'stroke-width': '2',
    'stroke-linecap': 'round',
    'stroke-linejoin': 'round',
    'aria-hidden': 'true',
  });
  svg.appendChild(svgEl('circle', { cx: '12', cy: '12', r: '4' }));
  svg.appendChild(svgEl('path', { d: 'M12 2v2' }));
  svg.appendChild(svgEl('path', { d: 'M12 20v2' }));
  svg.appendChild(svgEl('path', { d: 'M4.93 4.93l1.41 1.41' }));
  svg.appendChild(svgEl('path', { d: 'M17.66 17.66l1.41 1.41' }));
  svg.appendChild(svgEl('path', { d: 'M2 12h2' }));
  svg.appendChild(svgEl('path', { d: 'M20 12h2' }));
  svg.appendChild(svgEl('path', { d: 'M6.34 17.66l-1.41 1.41' }));
  svg.appendChild(svgEl('path', { d: 'M19.07 4.93l-1.41 1.41' }));
  return svg;
}

function headingToCompass(deg: number): string {
  const normalized = ((deg % 360) + 360) % 360;
  const idx = Math.round(normalized / 45) % 8;
  return COMPASS_DIRS[idx];
}

function formatSec(ms: number | null): string {
  if (ms === null || !Number.isFinite(ms)) return '—';
  return `${(ms / 1000).toFixed(1)} s`;
}

function formatTimeLocal(ms: number): string {
  const d = new Date(ms);
  const hh = String(d.getHours()).padStart(2, '0');
  const mm = String(d.getMinutes()).padStart(2, '0');
  const ss = String(d.getSeconds()).padStart(2, '0');
  return `${hh}:${mm}:${ss}`;
}

function severityWord(sev: number): string {
  if (sev >= 3) return 'severe';
  if (sev === 2) return 'moderate';
  return 'minor';
}

/** "n/3": never more than the required count (a cell seen by 5 vans is still 3/3 confirmed). */
function vansText(n: number, required = 3): string {
  return `${Math.max(0, Math.min(n, required))}/${required}`;
}

function formatPct(ratio: number): string {
  return `${(ratio * 100).toFixed(1)}%`;
}

interface VanRowRefs {
  button: HTMLButtonElement;
  idEl: HTMLSpanElement;
  speedEl: HTMLSpanElement;
  tagEl: HTMLSpanElement;
}

export function createUI(root: HTMLElement, h: UIHandlers): HmUI {
  root.replaceChildren();

  const shell = el('div', 'hm-shell');

  // Toast stack (top-centre)
  const toastStack = el('div', 'hm-toast-stack');
  toastStack.setAttribute('aria-live', 'polite');
  toastStack.setAttribute('aria-atomic', 'false');
  shell.appendChild(toastStack);

  // Header
  const header = el('header', 'hm-header');
  const brand = el('div', 'hm-brand');
  brand.appendChild(el('h1', 'hm-title', 'HazardMesh'));
  brand.appendChild(el('p', 'hm-subtitle', 'Live road-hazard mesh · Bengaluru'));
  header.appendChild(brand);

  // Tabs
  const tablist = el('div', 'hm-tabs');
  tablist.setAttribute('role', 'tablist');
  tablist.setAttribute('aria-label', 'Dashboard views');

  const tabMapBtn = el('button', 'hm-tab', 'Map');
  tabMapBtn.type = 'button';
  tabMapBtn.id = 'hm-tab-map';
  tabMapBtn.setAttribute('role', 'tab');
  tabMapBtn.setAttribute('aria-controls', 'hm-panel-map');
  tabMapBtn.setAttribute('aria-selected', 'true');

  const tabDeskBtn = el('button', 'hm-tab', 'Road desk');
  tabDeskBtn.type = 'button';
  tabDeskBtn.id = 'hm-tab-desk';
  tabDeskBtn.setAttribute('role', 'tab');
  tabDeskBtn.setAttribute('aria-controls', 'hm-panel-desk');
  tabDeskBtn.setAttribute('aria-selected', 'false');
  tabDeskBtn.tabIndex = -1;

  tablist.appendChild(tabMapBtn);
  tablist.appendChild(tabDeskBtn);
  header.appendChild(tablist);

  // Header controls
  const controls = el('div', 'hm-controls');

  const connPill = el('div', 'hm-conn hm-conn--connecting');
  connPill.setAttribute('role', 'status');
  const connDot = el('span', 'hm-conn-dot');
  connDot.setAttribute('aria-hidden', 'true');
  const connText = el('span', 'hm-conn-text', CONN_LABELS.connecting);
  connPill.appendChild(connDot);
  connPill.appendChild(connText);
  controls.appendChild(connPill);

  const injectBtn = el('button', 'hm-btn hm-btn--accent', 'Inject pothole');
  injectBtn.type = 'button';
  injectBtn.hidden = true; // mock mode only: the live demo inject is tools/demo_inject.py (no token in the page)
  let injectTimer: number | null = null;
  injectBtn.addEventListener('click', () => {
    if (injectBtn.disabled) return;
    injectBtn.disabled = true;
    h.onInject();
    if (injectTimer !== null) window.clearTimeout(injectTimer);
    injectTimer = window.setTimeout(() => {
      injectBtn.disabled = false;
      injectTimer = null;
    }, 2000);
  });
  controls.appendChild(injectBtn);

  const themeBtn = el('button', 'hm-btn hm-btn--icon');
  themeBtn.type = 'button';
  themeBtn.setAttribute('aria-label', 'Toggle light/dark theme');
  themeBtn.appendChild(createThemeIcon());
  themeBtn.addEventListener('click', () => h.onToggleTheme());
  controls.appendChild(themeBtn);

  header.appendChild(controls);
  shell.appendChild(header);

  // Health strip
  const healthStrip = el('section', 'hm-health');
  healthStrip.setAttribute('aria-label', 'Pipeline health');
  healthStrip.setAttribute('role', 'region');
  healthStrip.tabIndex = 0;
  const healthPlaceholder = el('span', 'hm-health-empty', 'Waiting for pipeline health…');
  healthStrip.appendChild(healthPlaceholder);
  shell.appendChild(healthStrip);

  // Main area
  const main = el('main', 'hm-main');

  // Map tab panel
  const mapPanel = el('div', 'hm-panel hm-panel--map');
  mapPanel.id = 'hm-panel-map';
  mapPanel.setAttribute('role', 'tabpanel');
  mapPanel.setAttribute('aria-labelledby', 'hm-tab-map');

  const mapContainer = el('div', 'hm-map-container');
  mapContainer.id = 'map';
  mapPanel.appendChild(mapContainer);

  const sidebar = el('aside', 'hm-sidebar');

  // (a) Van panel card
  const vanCard = el('section', 'hm-card');
  vanCard.appendChild(el('h2', 'hm-card-title', 'Van display preview'));
  const vanBody = el('div', 'hm-van-body');
  const vanEmpty = el('p', 'hm-muted-text', 'Select a van on the map or in the list');
  vanBody.appendChild(vanEmpty);

  const vanDetails = el('div', 'hm-van-details');
  vanDetails.hidden = true;
  const vanMeta = el('div', 'hm-van-meta');
  const vanIdEl = el('span', 'hm-van-id hm-mono');
  const vanTelemetryEl = el('span', 'hm-van-telemetry hm-mono');
  vanMeta.appendChild(vanIdEl);
  vanMeta.appendChild(vanTelemetryEl);
  vanDetails.appendChild(vanMeta);

  const cabScreen = el('div', 'hm-cab-screen');
  const cabEmptyText = el('p', 'hm-cab-clear', 'No hazard reported ahead');
  const cabAlert = el('div', 'hm-cab-alert');
  cabAlert.hidden = true;
  const cabAlertHeader = el('div', 'hm-cab-alert-head');
  cabAlertHeader.appendChild(createWarningTriangleIcon(22));
  const cabSevEl = el('span', 'hm-cab-sev hm-mono');
  cabAlertHeader.appendChild(cabSevEl);
  const cabMsgEl = el('p', 'hm-cab-msg');
  cabAlert.appendChild(cabAlertHeader);
  cabAlert.appendChild(cabMsgEl);

  cabScreen.appendChild(cabEmptyText);
  cabScreen.appendChild(cabAlert);
  vanDetails.appendChild(cabScreen);
  vanBody.appendChild(vanDetails);
  vanCard.appendChild(vanBody);

  vanCard.appendChild(
    el(
      'p',
      'hm-footnote',
      'Advisory only. The driver decides; emergencies use 112 / AIS-140 emergency button.',
    ),
  );
  sidebar.appendChild(vanCard);

  // (b) Latency meter card
  const latencyCard = el('section', 'hm-card');
  latencyCard.appendChild(el('h2', 'hm-card-title', 'Event → screen latency'));

  const latNums = el('div', 'hm-lat-nums');
  const p50Wrap = el('div', 'hm-lat-metric');
  p50Wrap.appendChild(el('span', 'hm-lat-label', 'p50'));
  const p50Val = el('span', 'hm-lat-value hm-mono', '—');
  p50Wrap.appendChild(p50Val);

  const p95Wrap = el('div', 'hm-lat-metric');
  p95Wrap.appendChild(el('span', 'hm-lat-label', 'p95'));
  const p95Val = el('span', 'hm-lat-value hm-mono', '—');
  p95Wrap.appendChild(p95Val);

  latNums.appendChild(p50Wrap);
  latNums.appendChild(p95Wrap);
  latencyCard.appendChild(latNums);

  const latTrack = el('div', 'hm-lat-track');
  latTrack.setAttribute('aria-hidden', 'true');
  const latTick = el('div', 'hm-lat-tick');
  const latMarker = el('div', 'hm-lat-marker');
  latMarker.hidden = true;
  latTrack.appendChild(latTick);
  latTrack.appendChild(latMarker);
  latencyCard.appendChild(latTrack);

  const latMetaRow = el('div', 'hm-lat-meta');
  const latState = el('span', 'hm-lat-state', '—');
  const latSamples = el('span', 'hm-lat-samples hm-mono', '0 samples');
  latMetaRow.appendChild(latState);
  latMetaRow.appendChild(latSamples);
  latencyCard.appendChild(latMetaRow);

  latencyCard.appendChild(el('p', 'hm-footnote', 'target p95 ≤ 5 s · hard max 10 s'));
  sidebar.appendChild(latencyCard);

  // (c) Hazard counts card
  const countsCard = el('section', 'hm-card');
  countsCard.appendChild(el('h2', 'hm-card-title', 'Hazard cells'));
  const countsGrid = el('div', 'hm-counts-grid');

  const createCountTile = (state: HazardState, label: string): HTMLSpanElement => {
    const tile = el('div', `hm-count-tile hm-count-tile--${state}`);
    const top = el('div', 'hm-count-top');
    top.appendChild(createHexIcon(state, 18));
    const num = el('span', 'hm-count-num hm-mono', '0');
    top.appendChild(num);
    tile.appendChild(top);
    tile.appendChild(el('span', 'hm-count-label', label));
    countsGrid.appendChild(tile);
    return num;
  };

  const countSuspectEl = createCountTile('suspect', 'Suspect');
  const countConfirmedEl = createCountTile('confirmed', 'Confirmed');
  const countExpiredEl = createCountTile('expired', 'Expired');
  countsCard.appendChild(countsGrid);
  // Second hazard type: harsh-braking hotspots get their own line and colour (highlight), never mixed into pothole tiles.
  const brakeCountRow = el('p', 'hm-brake-row');
  brakeCountRow.appendChild(el('span', 'hm-brake-swatch'));
  const brakeCountText = el('span', 'hm-mono', 'Harsh-braking hotspots: 0 confirmed · 0 suspect');
  brakeCountRow.appendChild(brakeCountText);
  countsCard.appendChild(brakeCountRow);
  sidebar.appendChild(countsCard);

  // (d) Accuracy card
  const accCard = el('section', 'hm-card');
  const accTitle = el('h2', 'hm-card-title', 'Accuracy vs simulator truth');
  accCard.appendChild(accTitle);
  const accEmpty = el('p', 'hm-muted-text', 'Collecting…');
  accCard.appendChild(accEmpty);

  const accContent = el('div', 'hm-acc-content');
  accContent.hidden = true;
  accContent.appendChild(el('span', 'hm-lat-label', 'Potholes'));
  const accMetrics = el('div', 'hm-acc-metrics');

  const farWrap = el('div', 'hm-acc-metric');
  farWrap.appendChild(el('span', 'hm-lat-label', 'False-alarm rate'));
  const farVal = el('span', 'hm-acc-val hm-mono', '—');
  farWrap.appendChild(farVal);

  const recWrap = el('div', 'hm-acc-metric');
  recWrap.appendChild(el('span', 'hm-lat-label', 'Recall'));
  const recVal = el('span', 'hm-acc-val hm-mono', '—');
  recWrap.appendChild(recVal);

  accMetrics.appendChild(farWrap);
  accMetrics.appendChild(recWrap);
  accContent.appendChild(accMetrics);

  const accConfusion = el('p', 'hm-acc-counts hm-mono');
  accContent.appendChild(accConfusion);
  const accBrake = el('p', 'hm-brake-row');
  accBrake.hidden = true;
  accBrake.appendChild(el('span', 'hm-brake-swatch'));
  const accBrakeText = el('span', 'hm-mono');
  accBrake.appendChild(accBrakeText);
  accContent.appendChild(accBrake);
  accCard.appendChild(accContent);

  accCard.appendChild(el('p', 'hm-footnote', 'Measured against synthetic ground truth.'));
  sidebar.appendChild(accCard);

  // (e) Vehicle health card: last fleet-health alerts (raised / cleared, reading vs limit)
  const alertCard = el('section', 'hm-card');
  alertCard.appendChild(el('h2', 'hm-card-title', 'Vehicle health'));
  const alertEmpty = el('p', 'hm-muted-text', 'No alerts yet');
  alertCard.appendChild(alertEmpty);
  const alertList = el('ul', 'hm-alert-list');
  alertList.setAttribute('aria-live', 'polite');
  alertCard.appendChild(alertList);
  sidebar.appendChild(alertCard);
  let alerts: VehicleAlert[] = [];

  // (f) Van list card
  const vanListCard = el('section', 'hm-card');
  vanListCard.appendChild(el('h2', 'hm-card-title', 'Active vans'));
  const vanListWrap = el('div', 'hm-van-list');
  const vanListEmpty = el('p', 'hm-muted-text', 'No vans reporting yet');
  vanListWrap.appendChild(vanListEmpty);
  vanListCard.appendChild(vanListWrap);
  sidebar.appendChild(vanListCard);

  mapPanel.appendChild(sidebar);
  main.appendChild(mapPanel);

  // Road desk tab panel
  const deskPanel = el('div', 'hm-panel hm-panel--desk');
  deskPanel.id = 'hm-panel-desk';
  deskPanel.setAttribute('role', 'tabpanel');
  deskPanel.setAttribute('aria-labelledby', 'hm-tab-desk');
  deskPanel.hidden = true;

  const deskCard = el('section', 'hm-card hm-desk-card');
  deskCard.appendChild(el('h2', 'hm-card-title', 'Municipal road-desk queue'));

  const deskNote = el(
    'div',
    'hm-desk-note',
    'Human review: a human dispatches crews; emergencies use 112 / AIS-140 emergency button. This queue is decision support only.',
  );
  deskCard.appendChild(deskNote);

  // Civic export: the gateway serves confirmed cells as Open311-style rows (relative urls, like `events`).
  const exportRow = el('div');
  exportRow.style.cssText = 'display:flex;flex-wrap:wrap;align-items:center;gap:8px';
  exportRow.appendChild(el('span', 'hm-muted-text', 'Download for city portal'));
  for (const [label, file] of [['CSV', 'roaddesk.csv'], ['GeoJSON', 'roaddesk.geojson']]) {
    const a = el('a', 'hm-btn hm-btn--accent', label);
    a.href = file;
    a.download = `hazardmesh-${file}`;
    a.style.textDecoration = 'none';
    exportRow.appendChild(a);
  }
  deskCard.appendChild(exportRow);

  const tableWrap = el('div', 'hm-table-wrap');
  tableWrap.setAttribute('role', 'region');
  tableWrap.setAttribute('aria-label', 'Road desk queue');
  tableWrap.tabIndex = 0;
  const deskTable = el('table', 'hm-table');
  const thead = el('thead');
  const headRow = el('tr');
  const headers = [
    'Cell',
    'Street',
    'Severity',
    'State',
    'Vans confirming',
    'First seen',
    'Last seen',
  ];
  for (const label of headers) {
    headRow.appendChild(el('th', undefined, label));
  }
  thead.appendChild(headRow);
  deskTable.appendChild(thead);

  const deskTbody = el('tbody');
  deskTable.appendChild(deskTbody);
  tableWrap.appendChild(deskTable);
  deskCard.appendChild(tableWrap);

  const deskEmpty = el('p', 'hm-muted-text hm-desk-empty', 'No cells in the queue yet');
  deskCard.appendChild(deskEmpty);

  deskPanel.appendChild(deskCard);
  main.appendChild(deskPanel);
  shell.appendChild(main);

  // Footer
  const footer = el('footer', 'hm-footer');
  footer.appendChild(
    el('span', undefined, 'Prototype, synthetic data, not a certified product (decision support only).'),
  );
  footer.appendChild(el('span', 'hm-footer-sep', '·'));
  footer.appendChild(el('span', undefined, 'Map data © OpenStreetMap contributors (ODbL)'));
  shell.appendChild(footer);

  root.appendChild(shell);

  // Tab interaction
  const activateTab = (tab: 'map' | 'desk', notify: boolean): void => {
    const isMap = tab === 'map';
    tabMapBtn.setAttribute('aria-selected', String(isMap));
    tabMapBtn.tabIndex = isMap ? 0 : -1;
    tabDeskBtn.setAttribute('aria-selected', String(!isMap));
    tabDeskBtn.tabIndex = isMap ? -1 : 0;

    mapPanel.hidden = !isMap;
    deskPanel.hidden = isMap;

    if (isMap) {
      window.dispatchEvent(new Event('resize'));
    }
    if (notify) {
      h.onTab(tab);
    }
  };

  tabMapBtn.addEventListener('click', () => activateTab('map', true));
  tabDeskBtn.addEventListener('click', () => activateTab('desk', true));

  tablist.addEventListener('keydown', (e: KeyboardEvent) => {
    if (e.key === 'ArrowRight' || e.key === 'ArrowLeft' || e.key === 'Home' || e.key === 'End') {
      e.preventDefault();
      const currentIsMap = tabMapBtn.getAttribute('aria-selected') === 'true';
      let next: 'map' | 'desk';
      if (e.key === 'Home') {
        next = 'map';
      } else if (e.key === 'End') {
        next = 'desk';
      } else {
        next = currentIsMap ? 'desk' : 'map';
      }
      activateTab(next, true);
      (next === 'map' ? tabMapBtn : tabDeskBtn).focus();
    }
  });

  // Keyed van list state
  const vanRows = new Map<string, VanRowRefs>();
  let selectedVanId: string | null = null;

  const setVanPanel = (van: VanPosition | null, advisory: Advisory | null): void => {
    selectedVanId = van ? van.vehicle_id : null;
    for (const [id, refs] of vanRows) {
      refs.button.classList.toggle('hm-van-row--selected', id === selectedVanId);
    }

    if (!van) {
      vanEmpty.hidden = false;
      vanDetails.hidden = true;
      return;
    }

    vanEmpty.hidden = true;
    vanDetails.hidden = false;
    vanIdEl.textContent = van.vehicle_id;
    vanTelemetryEl.textContent = `${Math.round(van.speed_kmh)} km/h · ${headingToCompass(van.heading_deg)}`;

    const isActiveAdvisory = advisory !== null && Date.now() <= advisory.valid_until_ms;
    if (isActiveAdvisory && advisory) {
      cabEmptyText.hidden = true;
      cabAlert.hidden = false;
      cabScreen.classList.add('hm-cab-screen--alert');
      cabSevEl.textContent = `Severity ${advisory.severity}/3`;
      cabMsgEl.textContent = advisory.message;
    } else {
      cabEmptyText.hidden = false;
      cabAlert.hidden = true;
      cabScreen.classList.remove('hm-cab-screen--alert');
    }
  };

  const setVanList = (vans: VanPosition[], advisories: Map<string, Advisory>): void => {
    const sorted = [...vans].sort((a, b) => a.vehicle_id.localeCompare(b.vehicle_id));
    vanListEmpty.hidden = sorted.length > 0;

    const seen = new Set<string>();
    const now = Date.now();

    for (const van of sorted) {
      seen.add(van.vehicle_id);
      let refs = vanRows.get(van.vehicle_id);
      if (!refs) {
        const button = el('button', 'hm-van-row');
        button.type = 'button';
        const idEl = el('span', 'hm-van-row-id hm-mono');
        const speedEl = el('span', 'hm-van-row-speed hm-mono');
        const tagEl = el('span', 'hm-van-row-tag', 'Hazard ahead');
        tagEl.hidden = true;
        button.appendChild(idEl);
        button.appendChild(speedEl);
        button.appendChild(tagEl);
        const vehicleId = van.vehicle_id;
        button.addEventListener('click', () => h.onSelectVan(vehicleId));
        refs = { button, idEl, speedEl, tagEl };
        vanRows.set(vehicleId, refs);
      }

      const speedText = `${Math.round(van.speed_kmh)} km/h`;
      if (refs.idEl.textContent !== van.vehicle_id) {
        refs.idEl.textContent = van.vehicle_id;
      }
      if (refs.speedEl.textContent !== speedText) {
        refs.speedEl.textContent = speedText;
      }

      const adv = advisories.get(van.vehicle_id);
      const hasHazard = adv !== undefined && now <= adv.valid_until_ms;
      refs.tagEl.hidden = !hasHazard;
      refs.button.classList.toggle('hm-van-row--selected', van.vehicle_id === selectedVanId);
    }

    for (const [id, refs] of vanRows) {
      if (!seen.has(id)) {
        refs.button.remove();
        vanRows.delete(id);
      }
    }

    // Reconcile DOM order without rebuilding nodes
    let cursor: ChildNode | null = vanListEmpty.nextSibling;
    for (const van of sorted) {
      const refs = vanRows.get(van.vehicle_id);
      if (!refs) continue;
      if (refs.button !== cursor) {
        vanListWrap.insertBefore(refs.button, cursor);
      } else {
        cursor = cursor.nextSibling;
      }
    }
  };

  let connMode: ConnStatus = 'connecting';
  let lastHealth: TopicHealth | null = null;
  const setConnection = (s: ConnStatus): void => {
    const wasMock = connMode === 'mock';
    connMode = s;
    if (wasMock !== (s === 'mock')) setHealth(lastHealth);
    connPill.className = `hm-conn hm-conn--${s}`;
    connText.textContent = CONN_LABELS[s];
  };

  const setLatency = (p50_ms: number | null, p95_ms: number | null, samples: number): void => {
    p50Val.textContent = formatSec(p50_ms);
    p95Val.textContent = formatSec(p95_ms);
    latSamples.textContent = `${samples} samples`;

    if (p95_ms === null || !Number.isFinite(p95_ms)) {
      latMarker.hidden = true;
      latState.textContent = '—';
      latState.className = 'hm-lat-state';
      return;
    }

    const clampedPct = Math.max(0, Math.min(100, (p95_ms / 10000) * 100));
    latMarker.hidden = false;
    latMarker.style.left = `${clampedPct}%`;

    const within = p95_ms <= 5000;
    latState.textContent = within ? 'within target' : 'over target';
    latState.className = within
      ? 'hm-lat-state hm-lat-state--ok'
      : 'hm-lat-state hm-lat-state--warn';
    latMarker.className = within
      ? 'hm-lat-marker hm-lat-marker--ok'
      : 'hm-lat-marker hm-lat-marker--warn';
  };

  function setHealth(health: TopicHealth | null): void {
    lastHealth = health;
    healthStrip.replaceChildren();
    if (connMode === 'mock') {
      // Never a Condense claim on mock data.
      const badge = el('span', 'hm-chip hm-chip--warn');
      badge.appendChild(el('span', 'hm-chip-bang', '!'));
      badge.appendChild(el('span', undefined, 'Mock data · not from Condense'));
      healthStrip.appendChild(badge);
    }
    if (!health) {
      healthStrip.appendChild(el('span', 'hm-health-empty', 'Waiting for pipeline health…'));
      return;
    }

    for (const t of health.topics) {
      const shortName = t.topic.startsWith('hazardmesh_')
        ? t.topic.slice('hazardmesh_'.length)
        : t.topic;
      const chip = el('span', 'hm-chip');
      chip.appendChild(el('span', 'hm-chip-name', shortName));
      chip.appendChild(el('span', 'hm-chip-val hm-mono', `${t.msg_per_s.toFixed(1)}/s`));
      healthStrip.appendChild(chip);
    }

    // The chip shows the rolling window (default 15 min), so a one-off replay at start-up ages out;
    // the lifetime totals stay in the tooltip.
    const dlqCount = health.dlq_count ?? null;
    const dlqWin = health.dlq_window_count ?? null;
    const winMin = Math.round((health.window_s ?? 900) / 60);
    const shown = dlqWin ?? dlqCount;
    let dlqText = shown === null ? 'DLQ unknown' : dlqWin !== null ? `DLQ ${dlqWin} / ${winMin} min` : `DLQ ${dlqCount}`;
    const byReason = Object.entries(health.dlq_window_by_reason ?? {}).filter(([, n]) => (n ?? 0) > 0);
    if (dlqWin !== null) {
      const top = byReason.sort((a, b) => (b[1] ?? 0) - (a[1] ?? 0))[0];
      if (top) dlqText += ` · ${top[0]}`;
    } else if (health.dlq_last_reason) {
      dlqText += ` · ${health.dlq_last_reason}`;
    }
    const dlqChip = el(
      'span',
      shown !== null && shown > 0 ? 'hm-chip hm-chip--warn hm-mono' : 'hm-chip hm-mono',
      dlqText,
    );
    const dlqTip = [`Dead-letter queue, last ${winMin} min: ${dlqWin ?? 'unknown'}`];
    for (const [r, n] of byReason) dlqTip.push(`  ${r}: ${n}`);
    dlqTip.push(`Since start: ${dlqCount ?? 'unknown'}${health.dlq_last_reason ? ` (last reason: ${health.dlq_last_reason})` : ''}`);
    dlqChip.title = dlqTip.join('\n');
    healthStrip.appendChild(dlqChip);

    const dedupe = health.dedupe_count ?? null;
    const dedupeWin = health.dedupe_window_count ?? null;
    const dedupeChip = el(
      'span',
      'hm-chip hm-mono',
      dedupeWin !== null ? `dedupe ${dedupeWin} / ${winMin} min` : dedupe === null ? 'dedupe unknown' : `dedupe ${dedupe}`,
    );
    dedupeChip.title = `Duplicates dropped by event_id, last ${winMin} min: ${dedupeWin ?? 'unknown'}\nSince start: ${dedupe ?? 'unknown'}`;
    healthStrip.appendChild(dedupeChip);

    if (connMode === 'mock') return; // mock: no stages line at all

    // The stages line comes only from the per-stage evidence list; null/absent = unknown.
    const stages = Array.isArray(health.stages) ? health.stages : null;
    if (!stages || stages.length === 0) {
      const badge = el('span', 'hm-chip hm-chip--warn');
      badge.appendChild(el('span', 'hm-chip-bang', '!'));
      badge.appendChild(el('span', undefined, 'Stages unknown'));
      healthStrip.insertBefore(badge, healthStrip.firstChild);
      return;
    }
    const running = stages.filter((x) => x.state === 'running').length;
    const allRunning = running === stages.length;
    const where = health.all_stages_on_condense === true ? ' · all on Condense' : '';
    const badge = el('span', allRunning ? 'hm-chip hm-chip--ok' : 'hm-chip hm-chip--warn');
    if (!allRunning) badge.appendChild(el('span', 'hm-chip-bang', '!'));
    badge.appendChild(el('span', undefined, `${running}/${stages.length} stages running${where}`));
    badge.title = stages.map((x) => `${x.stage}: ${x.state}`).join('\n');
    healthStrip.insertBefore(badge, healthStrip.firstChild);
  }

  const setHazardCounts = (
    c: { suspect: number; confirmed: number; expired: number },
    brake: { suspect: number; confirmed: number } = { suspect: 0, confirmed: 0 },
  ): void => {
    brakeCountText.textContent = `Harsh-braking hotspots: ${brake.confirmed} confirmed · ${brake.suspect} suspect`;
    countSuspectEl.textContent = String(c.suspect);
    countConfirmedEl.textContent = String(c.confirmed);
    countExpiredEl.textContent = String(c.expired);
  };

  const setRoaddesk = (rows: RoaddeskRow[]): void => {
    deskTbody.replaceChildren();
    if (rows.length === 0) {
      deskEmpty.hidden = false;
      tableWrap.hidden = true;
      return;
    }

    deskEmpty.hidden = true;
    tableWrap.hidden = false;

    const sorted = [...rows].sort((a, b) => {
      const stateDiff = STATE_ORDER[a.state] - STATE_ORDER[b.state];
      if (stateDiff !== 0) return stateDiff;
      if (b.severity !== a.severity) return b.severity - a.severity;
      return b.last_seen_ms - a.last_seen_ms;
    });

    for (const row of sorted) {
      const tr = el('tr');

      const cellTd = el('td', 'hm-mono', `…${row.cell_id.slice(-10, -4)}`);
      cellTd.title = row.cell_id;
      tr.appendChild(cellTd);

      tr.appendChild(el('td', undefined, row.street_name));

      const sevTd = el('td', 'hm-mono', `${row.severity}/3 ${severityWord(row.severity)}`);
      tr.appendChild(sevTd);

      const stateTd = el('td');
      const statePill = el('span', `hm-state-pill hm-state-pill--${row.state}`);
      statePill.appendChild(createHexIcon(row.state, 14));
      statePill.appendChild(el('span', undefined, STATE_LABELS[row.state]));
      stateTd.appendChild(statePill);
      tr.appendChild(stateTd);

      tr.appendChild(el('td', 'hm-mono', vansText(row.vans_confirming)));
      tr.appendChild(el('td', 'hm-mono', formatTimeLocal(row.first_seen_ms)));
      tr.appendChild(el('td', 'hm-mono', formatTimeLocal(row.last_seen_ms)));

      deskTbody.appendChild(tr);
    }
  };

  const setAccuracy = (a: AccuracyStats | null): void => {
    // Hide until there is something to measure (no confirmed cell and no seeded hazard reached yet).
    const n = (x: { true_positives: number; false_positives: number; false_negatives: number }): number =>
      x.true_positives + x.false_positives + x.false_negatives;
    if (!a || n(a) + (a.braking ? n(a.braking) : 0) === 0) {
      accTitle.textContent = 'Accuracy vs simulator truth';
      accEmpty.hidden = false;
      accContent.hidden = true;
      return;
    }

    accTitle.textContent = `Accuracy vs simulator truth (last ${a.window_min} min)`;
    accEmpty.hidden = true;
    accContent.hidden = false;
    farVal.textContent = formatPct(a.false_alarm_rate);
    recVal.textContent = formatPct(a.recall);
    accConfusion.textContent = `TP ${a.true_positives} · FP ${a.false_positives} · FN ${a.false_negatives}`;
    const b = a.braking;
    accBrake.hidden = !b;
    if (b) {
      accBrakeText.textContent = `Harsh braking: false alarms ${formatPct(b.false_alarm_rate)} · recall ${formatPct(b.recall)} · TP ${b.true_positives} · FP ${b.false_positives} · FN ${b.false_negatives}`;
    }
  };

  const renderAlerts = (): void => {
    alertEmpty.hidden = alerts.length > 0;
    alertList.replaceChildren();
    for (const a of alerts.slice(-MAX_ALERTS_SHOWN).reverse()) {
      const li = el('li', `hm-alert hm-alert--${a.state}`);
      const top = el('div', 'hm-alert-top');
      top.appendChild(el('span', `hm-alert-state hm-alert-state--${a.state}`, a.state === 'raised' ? 'Raised' : 'Cleared'));
      top.appendChild(el('span', 'hm-alert-vehicle hm-mono', a.vehicle_id));
      top.appendChild(el('span', 'hm-alert-time hm-mono', formatTimeLocal(a.event_ts_ms)));
      li.appendChild(top);
      const unit = ALERT_UNITS[a.unit] ?? ` ${a.unit}`;
      const what = `${ALERT_LABELS[a.rule] ?? a.rule}${a.where ? ` (${a.where.replace(/([A-Z])/g, ' $1').toLowerCase()})` : ''}`;
      li.appendChild(el('div', 'hm-alert-reading hm-mono', `${what}: ${a.value}${unit} vs limit ${a.threshold}${unit}`));
      alertList.appendChild(li);
    }
  };
  const setAlerts = (list: VehicleAlert[]): void => { alerts = list.slice(-20); renderAlerts(); };
  const addAlert = (a: VehicleAlert): void => {
    alerts = [...alerts.filter((x) => x.alert_id !== a.alert_id || x.state !== a.state), a].slice(-20);
    renderAlerts();
  };

  const showToast = (a: Advisory): void => {
    while (toastStack.children.length >= 3) {
      toastStack.firstElementChild?.remove();
    }
    const toast = el('div', 'hm-toast');
    toast.appendChild(createWarningTriangleIcon(16));
    toast.appendChild(el('span', undefined, `${a.vehicle_id}: ${a.message}`));
    toastStack.appendChild(toast);

    window.setTimeout(() => {
      toast.remove();
    }, 4000);
  };

  return {
    mapContainer,
    setTab: (tab) => activateTab(tab, false),
    setConnection,
    setVanPanel,
    setVanList,
    setLatency,
    setHealth,
    setHazardCounts,
    setRoaddesk,
    setAccuracy,
    setAlerts,
    addAlert,
    setInjectAvailable: (on: boolean) => { injectBtn.hidden = !on; },
    showToast,
  };
}
