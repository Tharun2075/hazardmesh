import maplibregl from 'maplibre-gl';
import 'maplibre-gl/dist/maplibre-gl.css';
import type { Layer, PickingInfo } from '@deck.gl/core';
import { H3HexagonLayer } from '@deck.gl/geo-layers';
import { ScatterplotLayer, SolidPolygonLayer } from '@deck.gl/layers';
import { MapboxOverlay } from '@deck.gl/mapbox';
import type { HazardCell, VanPosition } from './types';

export interface HmMap {
  setVans(vans: VanPosition[]): void;
  setHazards(cells: HazardCell[]): void;
  setSelectedVan(vehicle_id: string | null): void;
  refreshTheme(): void;
  resize(): void;
}

type ThemeMode = 'light' | 'dark';
type RGBA = [number, number, number, number];

interface ThemePalette {
  warnFill: RGBA;
  warnLine: RGBA;
  quietFill: RGBA;
  quietLine: RGBA;
  errorFill: RGBA;
  errorLine: RGBA;
  errorDisk: RGBA;
  warnDisk: RGBA;
  mutedFill: RGBA;
  mutedLine: RGBA;
  chart1: RGBA;
  accent: RGBA;
  brakeFill: RGBA;
  brakeFaint: RGBA;
  brakeLine: RGBA;
}

const STYLE_DARK = 'https://tiles.openfreemap.org/styles/dark';
const STYLE_LIGHT = 'https://tiles.openfreemap.org/styles/positron';
const BENGALURU_CENTER: [number, number] = [77.63, 12.945];
const NARROW_WIDTH_PX = 500;
const ZOOM_DEFAULT = 13;
const ZOOM_NARROW = 12.3;
const METRES_PER_DEG_LAT = 111_320;
const SELECTED_VAN_SCALE = 1.35;
const MAX_ZOOM_VAN_SCALE = 8;
const FALLBACK_RGBA: RGBA = [128, 128, 128, 255];

// Arrow outline in local metres: 28 m long (-14..+14), 16 m wide (-8..+8), pointing north (+y).
const ARROW_LOCAL_M: ReadonlyArray<readonly [number, number]> = [
  [0, 14],
  [8, -14],
  [0, -8],
  [-8, -14],
  [0, 14],
];

const tokenBaseCache = new Map<string, RGBA>();

function clampByte(value: number): number {
  return Math.max(0, Math.min(255, Math.round(value)));
}

function parseCssColor(raw: string): RGBA | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;

  // Hex notation (3, 4, 6, or 8 digits), checked by ASCII code 35 to avoid hex literals.
  if (trimmed.charCodeAt(0) === 35) {
    const hex = trimmed.slice(1);
    if (!/^[0-9a-fA-F]+$/.test(hex)) return null;

    if (hex.length === 3 || hex.length === 4) {
      const r = Number.parseInt(hex.charAt(0) + hex.charAt(0), 16);
      const g = Number.parseInt(hex.charAt(1) + hex.charAt(1), 16);
      const b = Number.parseInt(hex.charAt(2) + hex.charAt(2), 16);
      const a = hex.length === 4 ? Number.parseInt(hex.charAt(3) + hex.charAt(3), 16) : 255;
      return [r, g, b, a];
    }

    if (hex.length === 6 || hex.length === 8) {
      const r = Number.parseInt(hex.slice(0, 2), 16);
      const g = Number.parseInt(hex.slice(2, 4), 16);
      const b = Number.parseInt(hex.slice(4, 6), 16);
      const a = hex.length === 8 ? Number.parseInt(hex.slice(6, 8), 16) : 255;
      return [r, g, b, a];
    }

    return null;
  }

  const fnMatch = /^rgba?\(\s*([^)]+)\s*\)$/i.exec(trimmed);
  if (!fnMatch || !fnMatch[1]) return null;

  const slashParts = fnMatch[1].trim().split('/');
  if (slashParts.length > 2) return null;

  const [rgbPart = '', slashAlpha] = slashParts;
  const channels = rgbPart
    .trim()
    .split(/[\s,]+/)
    .filter(Boolean);

  let alphaToken: string | undefined = slashAlpha?.trim();  // guard-scan: allow (colour alpha, not a secret)
  if (channels.length === 4 && alphaToken === undefined) {
    alphaToken = channels.pop();  // guard-scan: allow (colour alpha, not a secret)
  }
  if (channels.length !== 3) return null;

  const [c0, c1, c2] = channels;
  if (c0 === undefined || c1 === undefined || c2 === undefined) return null;

  const parseChannel = (part: string): number | null => {
    const isPercent = part.endsWith('%');
    const numeric = Number.parseFloat(isPercent ? part.slice(0, -1) : part);
    if (!Number.isFinite(numeric)) return null;
    return clampByte(isPercent ? (numeric / 100) * 255 : numeric);
  };

  const r = parseChannel(c0);
  const g = parseChannel(c1);
  const b = parseChannel(c2);
  if (r === null || g === null || b === null) return null;

  let a = 255;
  if (alphaToken !== undefined && alphaToken.length > 0) {
    const isPercent = alphaToken.endsWith('%');
    const numeric = Number.parseFloat(isPercent ? alphaToken.slice(0, -1) : alphaToken);
    if (!Number.isFinite(numeric)) return null;
    a = clampByte((isPercent ? numeric / 100 : numeric) * 255);
  }

  return [r, g, b, a];
}

// Suspect hexes always use the DARK-theme amber (brand note: light --warn is a text brown).
// A hidden probe with data-theme="dark" resolves dark tokens in either theme; ask with '--dark-warn'.
let darkProbe: HTMLElement | null = null;
function tokenElement(name: string): Element {
  if (!name.startsWith('--dark-')) return document.documentElement;
  if (!darkProbe) {
    darkProbe = document.createElement('span');
    darkProbe.dataset.theme = 'dark';
    darkProbe.hidden = true;
    document.body.appendChild(darkProbe);
  }
  return darkProbe;
}

function readTokenBase(name: string): RGBA {
  const cached = tokenBaseCache.get(name);
  if (cached) return cached;

  const raw =
    typeof document !== 'undefined' && typeof getComputedStyle === 'function'
      ? getComputedStyle(tokenElement(name)).getPropertyValue(name.replace(/^--dark/, '-'))
      : '';
  const parsed = parseCssColor(raw);
  if (parsed) {
    tokenBaseCache.set(name, parsed);
    return parsed;
  }

  if (name !== '--ink') {
    const ink = readTokenBase('--ink');
    tokenBaseCache.set(name, ink);
    return ink;
  }

  const fallback: RGBA = [FALLBACK_RGBA[0], FALLBACK_RGBA[1], FALLBACK_RGBA[2], FALLBACK_RGBA[3]];
  tokenBaseCache.set(name, fallback);
  return fallback;
}

function tokenRGBA(name: string, alpha = 255): RGBA {
  const [r, g, b, baseAlpha] = readTokenBase(name);
  const combinedAlpha = clampByte((baseAlpha / 255) * clampByte(alpha));
  return [r, g, b, combinedAlpha];
}

function clearTokenCache(): void {
  tokenBaseCache.clear();
}

function readPalette(): ThemePalette {
  return {
    // soft fills + thin full-colour strokes: state reads from hue (error = confirmed, warn = suspect, muted = expired)
    warnFill: tokenRGBA('--dark-warn', 80),
    warnLine: tokenRGBA('--dark-warn', 230),
    warnDisk: tokenRGBA('--dark-warn', 46),
    quietFill: tokenRGBA('--dark-warn', 34),
    quietLine: tokenRGBA('--dark-warn', 110),
    errorFill: tokenRGBA('--error', 96),
    errorLine: tokenRGBA('--error', 240),
    errorDisk: tokenRGBA('--error', 56),
    mutedFill: tokenRGBA('--muted', 28),
    mutedLine: tokenRGBA('--muted', 140),
    chart1: tokenRGBA('--chart-1', 255),
    accent: tokenRGBA('--accent', 255),
    // harsh-braking hotspots: their own layer in highlight (lavender), so they never read as potholes (error/warn)
    brakeFill: tokenRGBA('--highlight', 70),
    brakeFaint: tokenRGBA('--highlight', 28),
    brakeLine: tokenRGBA('--highlight', 200),
  };
}

function resolveTheme(): ThemeMode {
  if (typeof document !== 'undefined') {
    const attr = document.documentElement.dataset.theme;
    if (attr === 'light' || attr === 'dark') return attr;
  }
  if (typeof window !== 'undefined' && typeof window.matchMedia === 'function') {
    return window.matchMedia('(prefers-color-scheme: light)').matches ? 'light' : 'dark';
  }
  return 'dark';
}

function styleForTheme(theme: ThemeMode): string {
  return theme === 'light' ? STYLE_LIGHT : STYLE_DARK;
}

function computeVanZoomScale(zoom: number): number {
  // Integrator: keep the 28 m arrow at least ~18 px long at any zoom (metres per pixel at Bengaluru latitude).
  const metresPerPx = (40075016 * Math.cos((12.95 * Math.PI) / 180)) / (512 * Math.pow(2, zoom));
  return Math.min(MAX_ZOOM_VAN_SCALE * 4, Math.max(1, (18 * metresPerPx) / 28));
}

function buildVanArrow(van: VanPosition, scale: number): [number, number][] {
  const headingRad = (van.heading_deg * Math.PI) / 180;
  const sinH = Math.sin(headingRad);
  const cosH = Math.cos(headingRad);
  const cosLat = Math.max(0.01, Math.cos((van.lat * Math.PI) / 180));
  const metresPerDegLon = METRES_PER_DEG_LAT * cosLat;

  return ARROW_LOCAL_M.map(([lx, ly]): [number, number] => {
    const sx = lx * scale;
    const sy = ly * scale;
    // Rotate clockwise from north (0 deg = +y / north, 90 deg = +x / east).
    const eastM = sx * cosH + sy * sinH;
    const northM = -sx * sinH + sy * cosH;
    return [van.lon + eastM / metresPerDegLon, van.lat + northM / METRES_PER_DEG_LAT];
  });
}

function hazardLabelText(cell: HazardCell): string {
  if (cell.state === 'confirmed') {
    return `CONFIRMED ${cell.vans_required}/${cell.vans_required}`;
  }
  if (cell.state === 'suspect') {
    return `SUSPECT ${Math.min(cell.vans_confirming, cell.vans_required)}/${cell.vans_required}`;
  }
  return 'EXPIRED';
}

/** A 1/n suspect (one van, one shock) is weak evidence: drawn small and faint, never labelled. */
function isQuiet(cell: HazardCell): boolean {
  return cell.state === 'suspect' && cell.vans_confirming < 2;
}

interface DomLabel {
  lon: number;
  lat: number;
  offset: [number, number];
  text: string;
  kind: HazardCell['state'] | 'van';
  anchor: 'center' | 'bottom';
}

interface PlacedLabel {
  cell: HazardCell;
  text: string;
  count: number;
  offset: [number, number];
}

const LABEL_CHAR_PX = 7.4; // Geist Mono 12 px advance
const LABEL_H_PX = 18;
const LABEL_GAP_PX = 3;
const LABEL_OFFSETS: ReadonlyArray<[number, number]> = [
  [0, -28], [0, 28], [0, -50], [0, 50], [0, -72], [0, 72],
];

/** Greedy screen-space placement: confirmed first, then by severity. A label that lands on a label with the same
 * text merges into it ("2 x CONFIRMED 3/3"); otherwise it moves to the next free slot above or below its cell,
 * and a suspect label with no free slot is dropped (the ring still shows it). */
function placeLabels(
  cells: HazardCell[],
  project: (lon: number, lat: number) => [number, number],
  viewWidth: number,
): PlacedLabel[] {
  const order = [...cells].sort(
    (a, b) => Number(b.state === 'confirmed') - Number(a.state === 'confirmed') || b.severity - a.severity,
  );
  const placed: { label: PlacedLabel; box: [number, number, number, number]; anchor: [number, number] }[] = [];
  const overlaps = (a: [number, number, number, number], b: [number, number, number, number]) =>
    a[0] < b[2] + LABEL_GAP_PX && b[0] < a[2] + LABEL_GAP_PX && a[1] < b[3] + LABEL_GAP_PX && b[1] < a[3] + LABEL_GAP_PX;
  for (const cell of order) {
    const text = hazardLabelText(cell);
    const [x, y] = project(cell.lon, cell.lat);
    const same = placed.find(
      (p) => p.label.text === text && Math.hypot(p.anchor[0] - x, p.anchor[1] - y) < LABEL_H_PX * 2.5,
    );
    if (same) {
      same.label.count += 1;
      continue;
    }
    const w = (text.length + 4) * LABEL_CHAR_PX + 8;
    let done = false;
    // keep the label inside the map: shift it sideways at the left/right edge
    const edge = 4 + w / 2;
    const dx = viewWidth > 2 * edge ? Math.min(Math.max(x, edge), viewWidth - edge) - x : 0;
    for (const base of LABEL_OFFSETS) {
      const off: [number, number] = [base[0] + dx, base[1]];
      const cx = x + off[0];
      const cy = y + off[1];
      const box: [number, number, number, number] = [cx - w / 2, cy - LABEL_H_PX / 2, cx + w / 2, cy + LABEL_H_PX / 2];
      if (!placed.some((p) => overlaps(p.box, box))) {
        placed.push({ label: { cell, text, count: 1, offset: [off[0], off[1]] }, box, anchor: [x, y] });
        done = true;
        break;
      }
    }
    if (!done && cell.state === 'confirmed') {
      const off: [number, number] = [dx, (LABEL_OFFSETS[0] as [number, number])[1]];
      const box: [number, number, number, number] = [x + dx - w / 2, y + off[1] - 9, x + dx + w / 2, y + off[1] + 9];
      placed.push({ label: { cell, text, count: 1, offset: [off[0], off[1]] }, box, anchor: [x, y] });
    }
  }
  return placed.map((p) => p.label);
}

function hasWebGLSupport(): boolean {
  if (typeof document === 'undefined') return false;
  try {
    const canvas = document.createElement('canvas');
    const gl = canvas.getContext('webgl2') ?? canvas.getContext('webgl');
    if (!gl) return false;
    const loseExt = gl.getExtension('WEBGL_lose_context');
    if (loseExt) loseExt.loseContext();
    return true;
  } catch {
    return false;
  }
}

function renderWebGLFallback(container: HTMLElement): HmMap {
  const notice = document.createElement('div');
  notice.setAttribute('role', 'status');
  notice.style.display = 'grid';
  notice.style.placeItems = 'center';
  notice.style.height = '100%';
  notice.style.padding = '1.5rem';
  notice.style.textAlign = 'center';
  notice.style.background = 'var(--surface)';
  notice.style.color = 'var(--ink)';
  notice.style.border = '1px solid var(--line)';
  notice.textContent =
    'Interactive map unavailable: WebGL is disabled or unsupported in this browser.';
  container.replaceChildren(notice);

  return {
    setVans(): void {},
    setHazards(): void {},
    setSelectedVan(): void {},
    refreshTheme(): void {},
    resize(): void {},
  };
}

export function createMap(
  container: HTMLElement,
  opts: { onVanClick(vehicle_id: string): void }
): HmMap {
  if (!hasWebGLSupport()) {
    return renderWebGLFallback(container);
  }

  let currentTheme: ThemeMode = resolveTheme();
  const initialWidth =
    container.clientWidth || (typeof window !== 'undefined' ? window.innerWidth : 1024);
  const isNarrow = initialWidth < NARROW_WIDTH_PX;
  const initialZoom = isNarrow ? ZOOM_NARROW : ZOOM_DEFAULT;

  let map: maplibregl.Map;
  let overlay: MapboxOverlay;

  try {
    map = new maplibregl.Map({
      container,
      style: styleForTheme(currentTheme),
      center: BENGALURU_CENTER,
      zoom: initialZoom,
      attributionControl: false,
      cooperativeGestures: false,
    });

    map.addControl(
      new maplibregl.AttributionControl({
        compact: isNarrow, // phones: an (i) button, so the credit never covers map labels
        customAttribution: '© OpenStreetMap contributors (ODbL) · OpenFreeMap',
      }),
      'bottom-right'
    );
    if (isNarrow) {
      // MapLibre opens a compact attribution until the first drag; start it closed on phones.
      map.once('idle', () => {
        container.querySelector('.maplibregl-ctrl-attrib')?.classList.remove('maplibregl-compact-show');
      });
    }

    map.addControl(
      new maplibregl.NavigationControl({
        showCompass: !isNarrow,
      }),
      'top-right'
    );

    overlay = new MapboxOverlay({
      interleaved: false,
      layers: [],
    });

    // VERIFY: MapboxOverlay implements IControl; cast bridges minor @deck.gl/mapbox vs maplibre-gl v5 type differences.
    map.addControl(overlay as unknown as maplibregl.IControl);
  } catch {
    return renderWebGLFallback(container);
  }

  let vans: VanPosition[] = [];
  let hazards: HazardCell[] = [];
  let selectedVanId: string | null = null;
  let palette: ThemePalette = readPalette();
  let themeRevision = 0;
  let domLabels: DomLabel[] = []; // label placement depends on zoom: recomputed on each rebuild
  let labelNodes: HTMLElement[] = [];
  let labelSizes: [number, number][] = [];
  const labelHost = document.createElement('div');
  labelHost.className = 'hm-map-labels';
  labelHost.setAttribute('aria-hidden', 'true');
  container.appendChild(labelHost);
  let zoomScale = computeVanZoomScale(initialZoom);
  let rafId: number | null = null;

  function buildLayers(): Layer[] {
    const activePalette = palette;
    const allCells = hazards;
    const brakes = allCells.filter((d) => d.type === 'harsh_braking');
    const potholes = allCells.filter((d) => d.type !== 'harsh_braking');
    const activeZoomScale = zoomScale;
    const activeSelectedId = selectedVanId;
    const selectedVans =
      activeSelectedId === null
        ? []
        : vans.filter((van) => van.vehicle_id === activeSelectedId);

    const hazardHexLayer = new H3HexagonLayer<HazardCell>({
      id: 'hazard-hexes',
      data: potholes,
      getHexagon: (d: HazardCell) => d.cell_id,
      extruded: false,
      stroked: true,
      filled: true,
      lineWidthUnits: 'pixels',
      lineWidthMinPixels: 1,
      getFillColor: (d: HazardCell) => {
        if (d.state === 'confirmed') return activePalette.errorFill;
        if (isQuiet(d)) return activePalette.quietFill;
        if (d.state === 'suspect') return activePalette.warnFill;
        return activePalette.mutedFill;
      },
      getLineColor: (d: HazardCell) => {
        if (d.state === 'confirmed') return activePalette.errorLine;
        if (isQuiet(d)) return activePalette.quietLine;
        if (d.state === 'suspect') return activePalette.warnLine;
        return activePalette.mutedLine;
      },
      getLineWidth: 1,
      pickable: true,
      updateTriggers: {
        getFillColor: [themeRevision],
        getLineColor: [themeRevision],
      },
    });

    // Integrator: a res-10 hex is only a few pixels at city zoom, so each cell also gets a marker
    // that never shrinks below 9 px: one soft disk with a thin ring per cell. State is shown by hue + the text label.
    // 1/n suspects (one van) get a small faint dot instead, so dozens of single shocks never hide the map.
    const quietHazards = potholes.filter(isQuiet);
    const loudHazards = potholes.filter((d) => !isQuiet(d));
    const quietMarkerLayer = new ScatterplotLayer<HazardCell>({
      id: 'hazard-markers-quiet',
      data: quietHazards,
      getPosition: (d: HazardCell) => [d.lon, d.lat],
      radiusUnits: 'meters',
      getRadius: 30,
      radiusMinPixels: 3,
      radiusMaxPixels: 8,
      stroked: true,
      filled: true,
      lineWidthUnits: 'pixels',
      getFillColor: activePalette.quietFill,
      getLineColor: activePalette.quietLine,
      getLineWidth: 1,
      pickable: false,
      updateTriggers: { getFillColor: [themeRevision], getLineColor: [themeRevision] },
    });
    const hazardMarkerLayer = new ScatterplotLayer<HazardCell>({
      id: 'hazard-markers',
      data: loudHazards,
      getPosition: (d: HazardCell) => [d.lon, d.lat],
      radiusUnits: 'meters',
      getRadius: 70,
      radiusMinPixels: 9,
      stroked: true,
      filled: true,
      lineWidthUnits: 'pixels',
      getFillColor: (d: HazardCell) =>
        d.state === 'confirmed' ? activePalette.errorDisk : d.state === 'suspect' ? activePalette.warnDisk : [0, 0, 0, 0],
      getLineColor: (d: HazardCell) =>
        d.state === 'confirmed' ? activePalette.errorLine : d.state === 'suspect' ? activePalette.warnLine : activePalette.mutedLine,
      getLineWidth: (d: HazardCell) => (d.state === 'confirmed' ? 1.75 : 1.25),
      pickable: false,
      updateTriggers: { getFillColor: [themeRevision], getLineColor: [themeRevision] },
    });

    // Live data has dozens of 1/3 suspects (single shocks); labelling them all hides the map. The ring colour already
    // says "suspect", so label only confirmed cells and, on wide screens, suspects that a second van has hit.
    const wide = container.clientWidth >= NARROW_WIDTH_PX;
    const labelled = placeLabels(
      potholes.filter((d) => d.state === 'confirmed' || (wide && d.state === 'suspect' && d.vans_confirming >= 2)),
      (lon, lat) => {
        const p = map.project([lon, lat]);
        return [p.x, p.y];
      },
      container.clientWidth,
    );
    domLabels = labelled.map((d) => ({
      lon: d.cell.lon,
      lat: d.cell.lat,
      offset: d.offset,
      text: d.count > 1 ? `${d.count} x ${d.text}` : d.text,
      kind: d.cell.state,
      anchor: 'center' as const,
    }));

    const selectedRingLayer = new ScatterplotLayer<VanPosition>({
      id: 'selected-van-ring',
      data: selectedVans,
      getPosition: (d: VanPosition) => [d.lon, d.lat],
      getRadius: () => 26 * activeZoomScale,
      radiusUnits: 'meters',
      radiusMinPixels: 16,
      filled: false,
      stroked: true,
      getLineColor: activePalette.accent,
      getLineWidth: 2.5,
      lineWidthUnits: 'pixels',
      pickable: false,
      updateTriggers: {
        getRadius: [activeZoomScale],
        getLineColor: [themeRevision],
      },
    });

    const vanArrowLayer = new SolidPolygonLayer<VanPosition>({
      id: 'vans-arrows',
      data: vans,
      getPolygon: (d: VanPosition) =>
        buildVanArrow(
          d,
          activeZoomScale * (d.vehicle_id === activeSelectedId ? SELECTED_VAN_SCALE : 1)
        ),
      getFillColor: (d: VanPosition) =>
        d.vehicle_id === activeSelectedId ? activePalette.accent : activePalette.chart1,
      filled: true,
      extruded: false,
      pickable: true,
      onHover: (info: PickingInfo<VanPosition>) => {
        map.getCanvas().style.cursor = info.object ? 'pointer' : '';
      },
      onClick: (info: PickingInfo<VanPosition>) => {
        if (info.object) {
          opts.onVanClick(info.object.vehicle_id);
          return true;
        }
        return false;
      },
      updateTriggers: {
        getPolygon: [activeZoomScale, activeSelectedId],
        getFillColor: [themeRevision, activeSelectedId],
      },
    });

    for (const van of selectedVans) {
      domLabels.push({ lon: van.lon, lat: van.lat, offset: [0, -24], text: van.vehicle_id, kind: 'van', anchor: 'bottom' });
    }

    const brakeHexLayer = new H3HexagonLayer<HazardCell>({
      id: 'brake-hexes',
      data: brakes,
      getHexagon: (d: HazardCell) => d.cell_id,
      extruded: false,
      stroked: true,
      filled: true,
      lineWidthUnits: 'pixels',
      lineWidthMinPixels: 1,
      getFillColor: (d: HazardCell) => (d.state === 'confirmed' ? activePalette.brakeFill : activePalette.brakeFaint),
      getLineColor: activePalette.brakeLine,
      getLineWidth: 1,
      pickable: false,
      updateTriggers: { getFillColor: [themeRevision], getLineColor: [themeRevision] },
    });
    // Suspect brake cells (1-2 vans) stay hex-only; a confirmed hotspot gets a ring marker like a pothole, other colour.
    const brakeMarkerLayer = new ScatterplotLayer<HazardCell>({
      id: 'brake-markers',
      data: brakes.filter((d) => d.state === 'confirmed'),
      getPosition: (d: HazardCell) => [d.lon, d.lat],
      radiusUnits: 'meters',
      getRadius: 70,
      radiusMinPixels: 8,
      stroked: true,
      filled: true,
      lineWidthUnits: 'pixels',
      getFillColor: activePalette.brakeFaint,
      getLineColor: activePalette.brakeLine,
      getLineWidth: 1.25,
      pickable: false,
      updateTriggers: { getFillColor: [themeRevision], getLineColor: [themeRevision] },
    });

    return [
      brakeHexLayer,
      hazardHexLayer,
      quietMarkerLayer,
      brakeMarkerLayer,
      hazardMarkerLayer,
      selectedRingLayer,
      vanArrowLayer,
    ];
  }

  function rebuildLayers(): void {
    domLabels = [];
    overlay.setProps({ layers: buildLayers() });
    renderDomLabels();
  }

  // Labels are DOM text, not a GL font atlas: the browser renders them at full devicePixelRatio, so they stay sharp
  // on 2x screens and in 4K captures. Placement is still computed in buildLayers; pans only move them.
  function renderDomLabels(): void {
    labelHost.replaceChildren();
    labelNodes = domLabels.map((d) => {
      const node = document.createElement('span');
      node.className = `hm-map-label hm-map-label--${d.kind}`;
      if (d.kind !== 'van') node.appendChild(document.createElement('i'));
      node.appendChild(document.createTextNode(d.text));
      labelHost.appendChild(node);
      return node;
    });
    labelSizes = labelNodes.map((node) => [node.offsetWidth, node.offsetHeight]);
    positionDomLabels();
  }

  function positionDomLabels(): void {
    domLabels.forEach((d, i) => {
      const node = labelNodes[i];
      const size = labelSizes[i];
      if (!node || !size) return;
      const p = map.project([d.lon, d.lat]);
      const x = Math.round(p.x + d.offset[0] - size[0] / 2);
      const y = Math.round(p.y + d.offset[1] - (d.anchor === 'bottom' ? size[1] : size[1] / 2));
      node.style.transform = `translate(${x}px, ${y}px)`;
    });
  }

  function scheduleRebuild(): void {
    if (rafId !== null) return;
    rafId = requestAnimationFrame(() => {
      rafId = null;
      rebuildLayers();
    });
  }

  map.on('zoom', () => {
    const nextScale = computeVanZoomScale(map.getZoom());
    if (Math.abs(nextScale - zoomScale) > 0.01) {
      zoomScale = nextScale;
    }
    scheduleRebuild(); // label collisions change with zoom
  });
  map.on('rotate', scheduleRebuild);
  map.on('move', positionDomLabels);
  map.on('resize', positionDomLabels);
  // calm basemap: on the dark style, street names and POI icons step back so the hazard layer leads
  map.on('style.load', () => {
    if (currentTheme !== 'dark') return;
    for (const layer of map.getStyle().layers ?? []) {
      if (layer.type !== 'symbol') continue;
      map.setPaintProperty(layer.id, 'text-opacity', 0.62);
      map.setPaintProperty(layer.id, 'icon-opacity', 0.45);
    }
  });

  scheduleRebuild();

  return {
    setVans(nextVans: VanPosition[]): void {
      vans = nextVans;
      scheduleRebuild();
    },

    setHazards(nextCells: HazardCell[]): void {
      hazards = nextCells;
      scheduleRebuild();
    },

    setSelectedVan(vehicle_id: string | null): void {
      if (vehicle_id === selectedVanId) return;
      selectedVanId = vehicle_id;
      scheduleRebuild();
    },

    refreshTheme(): void {
      const nextTheme = resolveTheme();
      if (nextTheme !== currentTheme) {
        currentTheme = nextTheme;
        map.setStyle(styleForTheme(currentTheme));
      }
      clearTokenCache();
      palette = readPalette();
      themeRevision += 1;
      scheduleRebuild();
    },

    resize(): void {
      map.resize();
    },
  };
}
