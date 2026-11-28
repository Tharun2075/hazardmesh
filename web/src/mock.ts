import { latLngToCell, cellToLatLng } from 'h3-js';
import {
  SCHEMA_VERSION,
  type AccuracyStats,
  type Advisory,
  type HazardCell,
  type HazardState,
  type HmEvent,
  type RoaddeskRow,
  type TopicHealth,
  type VanPosition,
  type VehicleAlert,
} from './types';

/** Mock fleet-health alerts: same shape as schemas/vehicle-alert.json, cycling raised -> cleared. */
const MOCK_ALERT_RULES: Array<Pick<VehicleAlert, 'rule' | 'unit' | 'where' | 'threshold' | 'severity'> & { bad: number; good: number }> = [
  { rule: 'low_tyre_pressure', unit: 'psi', where: 'rearLeft', threshold: 28, severity: 2, bad: 24.5, good: 32 },
  { rule: 'engine_overheat', unit: 'C', threshold: 105, severity: 3, bad: 112, good: 92 },
  { rule: 'low_fuel', unit: 'pct', threshold: 10, severity: 1, bad: 7, good: 45 },
  { rule: 'tyre_imbalance', unit: 'psi', where: 'front', threshold: 4, severity: 2, bad: 6.5, good: 1 },
];
function mockAlert(n: number, nowMs: number): VehicleAlert {
  const r = MOCK_ALERT_RULES[Math.floor(n / 2) % MOCK_ALERT_RULES.length];
  const vehicle_id = `VAN-${String((Math.floor(n / 2) % 6) + 1).padStart(2, '0')}`;
  const raised = n % 2 === 0;
  const value = raised ? r.bad : r.good;
  const { bad: _b, good: _g, ...rule } = r;
  return {
    schema_version: 1, alert_id: `${vehicle_id}:${r.rule}${r.where ? `:${r.where}` : ''}`, vehicle_id, ...rule,
    state: raised ? 'raised' : 'cleared', value, readings: raised ? 3 : 2, window: 5,
    since_ts_ms: nowMs - 6_000, event_ts_ms: nowMs - 500, emitted_ms: nowMs,
    message: `${vehicle_id} ${r.rule} ${raised ? 'raised' : 'cleared'}: ${value} vs ${r.threshold}`,
  };
}

interface RouteDef {
  street_name: string;
  points: [number, number][]; // [lat, lon]
}

interface VanState {
  vehicle_id: string;
  route_idx: number;
  seg_idx: number;
  seg_t: number; // 0..1 along current segment
  dir: 1 | -1;
  speed_kmh: number;
  phase_ms: number; // stagger 0..999 ms
  last_fix_bucket: number;
  seq: number;
  lat: number;
  lon: number;
  heading_deg: number;
}

interface HazardTracker {
  cell_id: string;
  street_name: string;
  severity: number;
  lat: number;
  lon: number;
  is_true_hazard: boolean;
  force_next_3: boolean;
  first_seen_ms: number;
  last_seen_ms: number;
  expires_at_ms: number;
  state: HazardState;
  vans_confirming: number;
  hits_by_van: Map<string, number>; // vehicle_id -> last hit timestamp ms
  all_time_vans: Set<string>;
}

interface PotholeSource {
  id: string;
  route_idx: number;
  seg_idx: number;
  seg_t: number;
  lat: number;
  lon: number;
  cell_id: string;
  street_name: string;
  severity: number;
  is_true_hazard: boolean;
  active_after_ms: number;
  force_next_3: boolean;
}

interface PersistedHazard {
  cell_id: string;
  street_name: string;
  severity: number;
  lat: number;
  lon: number;
  is_true_hazard: boolean;
  first_seen_ms: number;
  last_seen_ms: number;
  expires_at_ms: number;
  state: HazardState;
  vans_confirming: number;
  hits: [string, number][];
}

const STORAGE_KEY = 'hazardmesh.mock.hazards.v1';
const BOX_LAT_MIN = 12.900;
const BOX_LAT_MAX = 12.990;
const BOX_LON_MIN = 77.590;
const BOX_LON_MAX = 77.680;

const CONFIRM_WINDOW_MS = 15 * 60 * 1000;
const EXPIRY_DURATION_MS = 60 * 60 * 1000;
const VAN_COOLDOWN_MS = 90 * 1000;
const HIT_RADIUS_M = 25;

const ROUTES: RouteDef[] = [
  {
    street_name: '80 Feet Road Koramangala',
    points: [
      [12.9275, 77.6145],
      [12.9310, 77.6182],
      [12.9348, 77.6221],
      [12.9372, 77.6255],
      [12.9401, 77.6290],
      [12.9435, 77.6328],
      [12.9470, 77.6365],
    ],
  },
  {
    street_name: '100 Feet Road Indiranagar',
    points: [
      [12.9585, 77.6408],
      [12.9632, 77.6409],
      [12.9680, 77.6410],
      [12.9718, 77.6411],
      [12.9762, 77.6412],
      [12.9805, 77.6410],
      [12.9845, 77.6405],
    ],
  },
  {
    street_name: '27th Main HSR',
    points: [
      [12.9045, 77.6512],
      [12.9082, 77.6514],
      [12.9120, 77.6515],
      [12.9165, 77.6516],
      [12.9210, 77.6517],
      [12.9255, 77.6518],
    ],
  },
  {
    street_name: 'Outer Ring Road',
    points: [
      [12.9140, 77.6240],
      [12.9165, 77.6340],
      [12.9195, 77.6450],
      [12.9235, 77.6565],
      [12.9310, 77.6660],
      [12.9420, 77.6715],
      [12.9550, 77.6730],
      [12.9685, 77.6725],
      [12.9810, 77.6710],
    ],
  },
  {
    street_name: 'Hosur Road',
    points: [
      [12.9520, 77.6030],
      [12.9445, 77.6085],
      [12.9370, 77.6135],
      [12.9295, 77.6185],
      [12.9215, 77.6230],
      [12.9135, 77.6270],
      [12.9055, 77.6305],
    ],
  },
  {
    street_name: 'Sarjapur Road',
    points: [
      [12.9245, 77.6245],
      [12.9225, 77.6335],
      [12.9205, 77.6430],
      [12.9185, 77.6530],
      [12.9160, 77.6630],
      [12.9135, 77.6735],
    ],
  },
  {
    street_name: 'Old Airport Road',
    points: [
      [12.9605, 77.6150],
      [12.9602, 77.6255],
      [12.9598, 77.6360],
      [12.9592, 77.6475],
      [12.9585, 77.6590],
      [12.9578, 77.6705],
    ],
  },
  {
    street_name: 'Inner Ring Road',
    points: [
      [12.9355, 77.6260],
      [12.9405, 77.6295],
      [12.9455, 77.6330],
      [12.9505, 77.6365],
      [12.9555, 77.6395],
      [12.9600, 77.6415],
    ],
  },
];

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function clampBox(lat: number, lon: number): [number, number] {
  return [
    Math.min(BOX_LAT_MAX, Math.max(BOX_LAT_MIN, lat)),
    Math.min(BOX_LON_MAX, Math.max(BOX_LON_MIN, lon)),
  ];
}

function toRad(deg: number): number {
  return (deg * Math.PI) / 180;
}

function toDeg(rad: number): number {
  return (rad * 180) / Math.PI;
}

function haversineMeters(lat1: number, lon1: number, lat2: number, lon2: number): number {
  const R = 6371000;
  const dLat = toRad(lat2 - lat1);
  const dLon = toRad(lon2 - lon1);
  const a =
    Math.sin(dLat / 2) * Math.sin(dLat / 2) +
    Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) * Math.sin(dLon / 2);
  return 2 * R * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
}

function bearingDeg(lat1: number, lon1: number, lat2: number, lon2: number): number {
  const phi1 = toRad(lat1);
  const phi2 = toRad(lat2);
  const dLambda = toRad(lon2 - lon1);
  const y = Math.sin(dLambda) * Math.cos(phi2);
  const x = Math.cos(phi1) * Math.sin(phi2) - Math.sin(phi1) * Math.cos(phi2) * Math.cos(dLambda);
  return (toDeg(Math.atan2(y, x)) + 360) % 360;
}

function angleDiffDeg(a: number, b: number): number {
  const d = Math.abs(a - b) % 360;
  return d > 180 ? 360 - d : d;
}

function interpolateSegment(
  route: RouteDef,
  segIdx: number,
  t: number
): [number, number] {
  const p0 = route.points[segIdx];
  const p1 = route.points[segIdx + 1];
  const lat = p0[0] + (p1[0] - p0[0]) * t;
  const lon = p0[1] + (p1[1] - p0[1]) * t;
  return clampBox(lat, lon);
}

function segmentLengthMeters(route: RouteDef, segIdx: number): number {
  const p0 = route.points[segIdx];
  const p1 = route.points[segIdx + 1];
  return Math.max(1, haversineMeters(p0[0], p0[1], p1[0], p1[1]));
}

function segmentHeading(route: RouteDef, segIdx: number, dir: 1 | -1): number {
  const p0 = route.points[segIdx];
  const p1 = route.points[segIdx + 1];
  return dir === 1
    ? bearingDeg(p0[0], p0[1], p1[0], p1[1])
    : bearingDeg(p1[0], p1[1], p0[0], p0[1]);
}

export function startMock(emit: (ev: HmEvent) => void): { inject(): void; stop(): void } {
  const rng = mulberry32(20260515);
  const startMs = Date.now();
  let stopped = false;

  // Counters for topic_health over the last 1 s window
  let rawCount = 0;
  let cleanCount = 0;
  let posCount = 0;
  let hazardUiCount = 0;
  let advisoryCount = 0;
  let roaddeskCount = 0;
  let dlqDelta = 0;

  let dlqTotal = 3;
  let dedupeTotal = 14;
  let nextDlqAtMs = startMs + 25000;
  const dlqReasons: TopicHealth['dlq_last_reason'][] = [
    'late',
    'out_of_box',
    'bad_speed',
    'missing_field',
  ];
  let dlqReasonIdx = 0;

  // Build 40 vans distributed across the 8 routes
  const vans: VanState[] = [];
  for (let i = 0; i < 40; i++) {
    const vehicle_id = `VAN-${String(i + 1).padStart(2, '0')}`;
    const route_idx = i % ROUTES.length;
    const route = ROUTES[route_idx];
    const maxSeg = route.points.length - 2;
    const seg_idx = Math.floor(rng() * (maxSeg + 1));
    const seg_t = rng();
    const dir: 1 | -1 = rng() < 0.5 ? 1 : -1;
    const speed_kmh = Math.round((18 + rng() * 22) * 10) / 10;
    const phase_ms = (i * 25) % 1000;
    const [lat, lon] = interpolateSegment(route, seg_idx, seg_t);
    const heading_deg = Math.round(segmentHeading(route, seg_idx, dir) * 10) / 10;

    vans.push({
      vehicle_id,
      route_idx,
      seg_idx,
      seg_t,
      dir,
      speed_kmh,
      phase_ms,
      last_fix_bucket: -1,
      seq: 0,
      lat,
      lon,
      heading_deg,
    });
  }

  // Position first 3 vans on Route 0 right upstream of seeded pothole #1 so it confirms within ~45-60 s
  const r0 = ROUTES[0];
  const r0Heading = Math.round(segmentHeading(r0, 2, 1) * 10) / 10;
  const [v0Lat, v0Lon] = interpolateSegment(r0, 2, 0.25);
  vans[0].route_idx = 0;
  vans[0].seg_idx = 2;
  vans[0].seg_t = 0.25;
  vans[0].dir = 1;
  vans[0].speed_kmh = 28;
  vans[0].lat = v0Lat;
  vans[0].lon = v0Lon;
  vans[0].heading_deg = r0Heading;

  const [v1Lat, v1Lon] = interpolateSegment(r0, 1, 0.65);
  vans[8].route_idx = 0;
  vans[8].seg_idx = 1;
  vans[8].seg_t = 0.65;
  vans[8].dir = 1;
  vans[8].speed_kmh = 30;
  vans[8].lat = v1Lat;
  vans[8].lon = v1Lon;
  vans[8].heading_deg = Math.round(segmentHeading(r0, 1, 1) * 10) / 10;

  const [v2Lat, v2Lon] = interpolateSegment(r0, 1, 0.15);
  vans[16].route_idx = 0;
  vans[16].seg_idx = 1;
  vans[16].seg_t = 0.15;
  vans[16].dir = 1;
  vans[16].speed_kmh = 32;
  vans[16].lat = v2Lat;
  vans[16].lon = v2Lon;
  vans[16].heading_deg = Math.round(segmentHeading(r0, 1, 1) * 10) / 10;

  // Seeded potholes (3 true hazards + 1 false alarm speed bump that activates later)
  const sources: PotholeSource[] = [];

  function addSource(
    id: string,
    route_idx: number,
    seg_idx: number,
    seg_t: number,
    severity: number,
    is_true_hazard: boolean,
    active_after_ms: number,
    force_next_3: boolean
  ): PotholeSource {
    const route = ROUTES[route_idx];
    const [lat, lon] = interpolateSegment(route, seg_idx, seg_t);
    const cell_id = latLngToCell(lat, lon, 10);
    const src: PotholeSource = {
      id,
      route_idx,
      seg_idx,
      seg_t,
      lat,
      lon,
      cell_id,
      street_name: route.street_name,
      severity,
      is_true_hazard,
      active_after_ms,
      force_next_3,
    };
    sources.push(src);
    return src;
  }

  // 3 seeded ground-truth potholes on busy segments
  addSource('seed-1', 0, 2, 0.55, 3, true, startMs, false); // 80 Feet Road Koramangala
  addSource('seed-2', 1, 2, 0.50, 2, true, startMs, false); // 100 Feet Road Indiranagar
  addSource('seed-3', 3, 3, 0.45, 3, true, startMs, false); // Outer Ring Road

  // 1 seeded false-alarm speed bump (triggers after ~2.5 min so it confirms around ~3 min)
  addSource('false-alarm-1', 4, 2, 0.50, 2, false, startMs + 145_000, true);

  const trackers = new Map<string, HazardTracker>();

  function loadPersistedHazards(): boolean {
    try {
      if (typeof sessionStorage === 'undefined') return false;
      const raw = sessionStorage.getItem(STORAGE_KEY);
      if (!raw) return false;
      const parsed = JSON.parse(raw) as PersistedHazard[];
      if (!Array.isArray(parsed)) return false;
      for (const item of parsed) {
        if (!item || typeof item.cell_id !== 'string') continue;
        const hitsMap = new Map<string, number>();
        if (Array.isArray(item.hits)) {
          for (const pair of item.hits) {
            if (Array.isArray(pair) && typeof pair[0] === 'string' && typeof pair[1] === 'number') {
              hitsMap.set(pair[0], pair[1]);
            }
          }
        }
        trackers.set(item.cell_id, {
          cell_id: item.cell_id,
          street_name: item.street_name,
          severity: item.severity,
          lat: item.lat,
          lon: item.lon,
          is_true_hazard: Boolean(item.is_true_hazard),
          force_next_3: false,
          first_seen_ms: item.first_seen_ms,
          last_seen_ms: item.last_seen_ms,
          expires_at_ms: item.expires_at_ms,
          state: item.state,
          vans_confirming: item.vans_confirming,
          hits_by_van: hitsMap,
          all_time_vans: new Set(hitsMap.keys()),
        });
      }
      return trackers.size > 0;
    } catch {
      return false;
    }
  }

  function savePersistedHazards(): void {
    try {
      if (typeof sessionStorage === 'undefined') return;
      const out: PersistedHazard[] = [];
      for (const t of trackers.values()) {
        out.push({
          cell_id: t.cell_id,
          street_name: t.street_name,
          severity: t.severity,
          lat: t.lat,
          lon: t.lon,
          is_true_hazard: t.is_true_hazard,
          first_seen_ms: t.first_seen_ms,
          last_seen_ms: t.last_seen_ms,
          expires_at_ms: t.expires_at_ms,
          state: t.state,
          vans_confirming: t.vans_confirming,
          hits: Array.from(t.hits_by_van.entries()),
        });
      }
      sessionStorage.setItem(STORAGE_KEY, JSON.stringify(out));
    } catch {
      // Ignore storage unavailability
    }
  }

  const restored = loadPersistedHazards();
  if (!restored) {
    // Pre-seed one already-expired cell on Sarjapur Road so expired styling is visible immediately
    const expRoute = ROUTES[5];
    const [expLat, expLon] = interpolateSegment(expRoute, 2, 0.5);
    const expCellId = latLngToCell(expLat, expLon, 10);
    const [cLat, cLon] = cellToLatLng(expCellId);
    const firstSeen = startMs - 75 * 60 * 1000;
    const lastSeen = startMs - 65 * 60 * 1000;
    trackers.set(expCellId, {
      cell_id: expCellId,
      street_name: expRoute.street_name,
      severity: 2,
      lat: cLat,
      lon: cLon,
      is_true_hazard: false,
      force_next_3: false,
      first_seen_ms: firstSeen,
      last_seen_ms: lastSeen,
      expires_at_ms: startMs - 5 * 60 * 1000,
      state: 'expired',
      vans_confirming: 3,
      hits_by_van: new Map([
        ['VAN-06', lastSeen - 120_000],
        ['VAN-14', lastSeen - 60_000],
        ['VAN-22', lastSeen],
      ]),
      all_time_vans: new Set(['VAN-06', 'VAN-14', 'VAN-22']),
    });
    savePersistedHazards();
  }

  function toHazardCell(t: HazardTracker, now: number): HazardCell {
    return {
      schema_version: SCHEMA_VERSION,
      cell_id: t.cell_id,
      state: t.state,
      vans_confirming: t.vans_confirming,
      vans_required: 3,
      severity: t.severity,
      street_name: t.street_name,
      lat: t.lat,
      lon: t.lon,
      first_seen_ms: t.first_seen_ms,
      last_seen_ms: t.last_seen_ms,
      expires_at_ms: t.expires_at_ms,
      event_ts_ms: t.last_seen_ms,
      gateway_ts_ms: now,
    };
  }

  function toRoaddeskRow(t: HazardTracker): RoaddeskRow {
    return {
      schema_version: SCHEMA_VERSION,
      cell_id: t.cell_id,
      street_name: t.street_name,
      severity: t.severity,
      state: t.state,
      vans_confirming: t.vans_confirming,
      first_seen_ms: t.first_seen_ms,
      last_seen_ms: t.last_seen_ms,
    };
  }

  function toVanPosition(v: VanState, now: number, delayMs: number): VanPosition {
    return {
      schema_version: SCHEMA_VERSION,
      event_id: `${v.vehicle_id}-${v.seq}`,
      vehicle_id: v.vehicle_id,
      lat: v.lat,
      lon: v.lon,
      heading_deg: v.heading_deg,
      speed_kmh: v.speed_kmh,
      cell_id: latLngToCell(v.lat, v.lon, 10),
      event_ts_ms: now - delayMs,
      gateway_ts_ms: now,
    };
  }

  // Lognormal-ish pipeline delay: median ~900 ms, p95 ~2500 ms, rare tail up to 6000 ms
  function sampleDelayMs(): number {
    const u1 = Math.max(1e-6, rng());
    const u2 = rng();
    const z = Math.sqrt(-2 * Math.log(u1)) * Math.cos(2 * Math.PI * u2);
    const raw = Math.exp(Math.log(900) + 0.62 * z);
    return Math.round(Math.min(6000, Math.max(120, raw)));
  }

  function emitHazardUpdate(t: HazardTracker, now: number): void {
    savePersistedHazards();
    emit({ type: 'hazard_cell', data: toHazardCell(t, now) });
    hazardUiCount += 1;
    if (t.severity >= 2) {
      emit({ type: 'roaddesk_row', data: toRoaddeskRow(t) });
      roaddeskCount += 1;
    }
  }

  function computeAccuracy(now: number): AccuracyStats {
    const trueCells = new Set<string>();
    for (const s of sources) {
      if (s.is_true_hazard && now >= s.active_after_ms) {
        trueCells.add(s.cell_id);
      }
    }

    let tp = 0;
    let fp = 0;
    const confirmedTrue = new Set<string>();

    for (const t of trackers.values()) {
      if (t.state === 'confirmed') {
        if (trueCells.has(t.cell_id) || t.is_true_hazard) {
          tp += 1;
          confirmedTrue.add(t.cell_id);
        } else {
          fp += 1;
        }
      }
    }

    let fn = 0;
    // Mock recall counts only seeded hazards that some van has already driven over (a tracker exists):
    // early in a run most seeds are not reached yet, and counting them would show a meaningless low recall.
    for (const cid of trueCells) {
      if (!confirmedTrue.has(cid) && trackers.has(cid)) {
        fn += 1;
      }
    }

    const false_alarm_rate = tp + fp === 0 ? 0 : Math.round((fp / (tp + fp)) * 1000) / 1000;
    const recall = tp + fn === 0 ? 0 : Math.round((tp / (tp + fn)) * 1000) / 1000;

    return {
      schema_version: SCHEMA_VERSION,
      ts_ms: now,
      window_min: 15,
      true_positives: tp,
      false_positives: fp,
      false_negatives: fn,
      false_alarm_rate,
      recall,
    };
  }

  // Emit initial snapshot immediately on start
  const initVans: VanPosition[] = vans.map((v) => {
    v.seq = 1;
    return toVanPosition(v, startMs, 450);
  });
  const initHazards: HazardCell[] = [];
  const initRoaddesk: RoaddeskRow[] = [];
  for (const t of trackers.values()) {
    initHazards.push(toHazardCell(t, startMs));
    if (t.severity >= 2) {
      initRoaddesk.push(toRoaddeskRow(t));
    }
  }

  emit({
    type: 'snapshot',
    data: {
      schema_version: SCHEMA_VERSION,
      server_ts_ms: startMs,
      vans: initVans,
      hazards: initHazards,
      roaddesk: initRoaddesk,
      health: null,
      accuracy: null,
      alerts: [mockAlert(0, startMs - 40_000), mockAlert(2, startMs - 20_000)],
    },
  });

  function advanceVan(v: VanState, dtSec: number): void {
    const route = ROUTES[v.route_idx];
    let remainingMeters = ((v.speed_kmh * 1000) / 3600) * dtSec;

    while (remainingMeters > 0) {
      const segLen = segmentLengthMeters(route, v.seg_idx);
      const distToEnd = v.dir === 1 ? (1 - v.seg_t) * segLen : v.seg_t * segLen;

      if (remainingMeters < distToEnd) {
        const deltaT = remainingMeters / segLen;
        v.seg_t += v.dir * deltaT;
        remainingMeters = 0;
      } else {
        remainingMeters -= distToEnd;
        if (v.dir === 1) {
          if (v.seg_idx < route.points.length - 2) {
            v.seg_idx += 1;
            v.seg_t = 0;
          } else {
            v.dir = -1;
            v.seg_t = 1;
          }
        } else {
          if (v.seg_idx > 0) {
            v.seg_idx -= 1;
            v.seg_t = 1;
          } else {
            v.dir = 1;
            v.seg_t = 0;
          }
        }
      }
    }

    const [lat, lon] = interpolateSegment(route, v.seg_idx, v.seg_t);
    v.lat = lat;
    v.lon = lon;
    v.heading_deg = Math.round(segmentHeading(route, v.seg_idx, v.dir) * 10) / 10;
  }

  function evaluateHit(v: VanState, now: number): void {
    for (const src of sources) {
      if (now < src.active_after_ms) continue;
      if (v.route_idx !== src.route_idx) continue;

      const dist = haversineMeters(v.lat, v.lon, src.lat, src.lon);
      if (dist > HIT_RADIUS_M) continue;

      let tracker = trackers.get(src.cell_id);
      if (!tracker) {
        const [cLat, cLon] = cellToLatLng(src.cell_id);
        tracker = {
          cell_id: src.cell_id,
          street_name: src.street_name,
          severity: src.severity,
          lat: cLat,
          lon: cLon,
          is_true_hazard: src.is_true_hazard,
          force_next_3: src.force_next_3,
          first_seen_ms: now,
          last_seen_ms: now,
          expires_at_ms: now + EXPIRY_DURATION_MS,
          state: 'suspect',
          vans_confirming: 0,
          hits_by_van: new Map(),
          all_time_vans: new Set(),
        };
        trackers.set(src.cell_id, tracker);
      }

      // If expired, allow fresh reactivation on new hit
      if (tracker.state === 'expired') {
        tracker.hits_by_van.clear();
        tracker.all_time_vans.clear();
        tracker.first_seen_ms = now;
        tracker.state = 'suspect';
        tracker.vans_confirming = 0;
      }

      const prevHit = tracker.hits_by_van.get(v.vehicle_id);
      if (prevHit !== undefined && now - prevHit < VAN_COOLDOWN_MS) {
        continue;
      }

      if (tracker.force_next_3 && tracker.all_time_vans.has(v.vehicle_id) && tracker.vans_confirming < 3) {
        continue;
      }

      tracker.hits_by_van.set(v.vehicle_id, now);
      tracker.all_time_vans.add(v.vehicle_id);
      tracker.last_seen_ms = now;
      tracker.expires_at_ms = now + EXPIRY_DURATION_MS;

      // Prune hits older than 15 minutes
      for (const [vid, ts] of tracker.hits_by_van.entries()) {
        if (now - ts > CONFIRM_WINDOW_MS) {
          tracker.hits_by_van.delete(vid);
        }
      }

      const distinctCount = tracker.hits_by_van.size;
      tracker.vans_confirming = distinctCount;
      tracker.state = distinctCount >= 3 ? 'confirmed' : 'suspect';

      if (tracker.force_next_3 && distinctCount >= 3) {
        tracker.force_next_3 = false;
        src.force_next_3 = false;
      }

      emitHazardUpdate(tracker, now);
    }
  }

  function emitAdvisories(now: number): void {
    const activeHazards: HazardTracker[] = [];
    for (const t of trackers.values()) {
      if (t.state === 'suspect' || t.state === 'confirmed') {
        activeHazards.push(t);
      }
    }
    if (activeHazards.length === 0) return;

    for (const v of vans) {
      let bestHazard: HazardTracker | null = null;
      let bestDist = Infinity;

      for (const h of activeHazards) {
        const dist = haversineMeters(v.lat, v.lon, h.lat, h.lon);
        if (dist < 50 || dist > 800) continue;
        const brg = bearingDeg(v.lat, v.lon, h.lat, h.lon);
        if (angleDiffDeg(v.heading_deg, brg) <= 35 && dist < bestDist) {
          bestDist = dist;
          bestHazard = h;
        }
      }

      if (bestHazard) {
        const roundedDist = Math.max(50, Math.round(bestDist / 50) * 50);
        const message =
          bestHazard.state === 'confirmed'
            ? `Hazard ahead ${roundedDist} m, slow down`
            : `Possible hazard ahead ${roundedDist} m, slow down`;

        const adv: Advisory = {
          schema_version: SCHEMA_VERSION,
          vehicle_id: v.vehicle_id,
          cell_id: bestHazard.cell_id,
          distance_m: roundedDist,
          severity: bestHazard.severity,
          message,
          event_ts_ms: now,
          valid_until_ms: now + 4000,
        };
        emit({ type: 'advisory', data: adv });
        advisoryCount += 1;
      }
    }
  }

  function checkExpirations(now: number): void {
    for (const t of trackers.values()) {
      if (t.state !== 'expired' && now >= t.expires_at_ms) {
        t.state = 'expired';
        emitHazardUpdate(t, now);
      }
    }
  }

  let lastTickMs = startMs;
  let lastSecBucket = Math.floor(startMs / 1000);
  let lastAccuracyAtMs = startMs;
  let lastAlertAtMs = startMs;
  let alertCount = 3;
  let injectCounter = 0;

  const timerId = setInterval(() => {
    if (stopped) return;
    const now = Date.now();
    const dtSec = Math.min(1.0, Math.max(0.05, (now - lastTickMs) / 1000));
    lastTickMs = now;

    for (const v of vans) {
      advanceVan(v, dtSec);

      // 1 Hz staggered fix per van
      const fixBucket = Math.floor((now - v.phase_ms) / 1000);
      if (fixBucket > v.last_fix_bucket) {
        v.last_fix_bucket = fixBucket;
        v.seq += 1;
        const delayMs = sampleDelayMs();
        const pos = toVanPosition(v, now, delayMs);

        emit({ type: 'van_position', data: pos });
        rawCount += 1;
        cleanCount += 1;
        posCount += 1;

        if (rng() < 0.2) {
          emit({
            type: 'latency_sample',
            data: {
              schema_version: SCHEMA_VERSION,
              event_id: pos.event_id,
              event_ts_ms: pos.event_ts_ms,
              gateway_ts_ms: pos.gateway_ts_ms,
            },
          });
        }

        evaluateHit(v, now);
      }
    }

    const secBucket = Math.floor(now / 1000);
    if (secBucket > lastSecBucket) {
      lastSecBucket = secBucket;
      checkExpirations(now);
      emitAdvisories(now);

      if (now >= nextDlqAtMs) {
        dlqTotal += 1;
        dlqDelta += 1;
        dlqReasonIdx = (dlqReasonIdx + 1) % dlqReasons.length;
        nextDlqAtMs = now + 20_000 + Math.floor(rng() * 20_000);
      }
      if (rng() < 0.35) {
        dedupeTotal += 1;
      }

      const health: TopicHealth = {
        schema_version: SCHEMA_VERSION,
        ts_ms: now,
        topics: [
          { topic: 'hazardmesh_raw-telemetry', msg_per_s: rawCount + dlqDelta },
          { topic: 'hazardmesh_clean-telemetry', msg_per_s: cleanCount },
          { topic: 'hazardmesh_positions', msg_per_s: posCount },
          { topic: 'hazardmesh_hazards-ui', msg_per_s: hazardUiCount },
          { topic: 'hazardmesh_advisories', msg_per_s: advisoryCount },
          { topic: 'hazardmesh_roaddesk-queue', msg_per_s: roaddeskCount },
          { topic: 'hazardmesh_dlq', msg_per_s: dlqDelta },
        ],
        dlq_count: dlqTotal,
        dlq_last_reason: dlqReasons[dlqReasonIdx],
        dedupe_count: dedupeTotal,
        // Mock data: no stage evidence and no Condense claim (the UI shows "Mock data" instead).
        stages_running: 0,
        stages_total: 0,
        all_stages_on_condense: null,
        stages: null,
        source: 'gateway',
      };
      emit({ type: 'topic_health', data: health });

      rawCount = 0;
      cleanCount = 0;
      posCount = 0;
      hazardUiCount = 0;
      advisoryCount = 0;
      roaddeskCount = 0;
      dlqDelta = 0;
    }

    if (now - lastAccuracyAtMs >= 10_000) {
      lastAccuracyAtMs = now;
      emit({ type: 'accuracy_stats', data: computeAccuracy(now) });
    }

    if (now - lastAlertAtMs >= 12_000) {
      lastAlertAtMs = now;
      emit({ type: 'vehicle_alert', data: mockAlert(alertCount, now) });
      alertCount += 1;
    }
  }, 200);

  function inject(): void {
    if (stopped) return;
    const now = Date.now();
    injectCounter += 1;

    // Pick a busy route and place a new pothole slightly ahead of a van so 3 distinct vans hit it within ~20-35 s
    const targetRouteIdx = (injectCounter + 1) % ROUTES.length;
    const route = ROUTES[targetRouteIdx];
    const routeVans = vans.filter((v) => v.route_idx === targetRouteIdx);
    const leadVan = routeVans[0] ?? vans[0];

    const segIdx = leadVan.seg_idx;
    const segLen = segmentLengthMeters(route, segIdx);
    const stepT = Math.min(0.45, 55 / segLen);
    let targetT = leadVan.seg_t + leadVan.dir * stepT;
    targetT = Math.min(0.95, Math.max(0.05, targetT));

    const [lat, lon] = interpolateSegment(route, segIdx, targetT);
    const cellId = latLngToCell(lat, lon, 10);

    // Ensure unique H3 cell per inject by nudging along the route if already tracked
    let finalLat = lat;
    let finalLon = lon;
    let finalCellId = cellId;
    let finalSegIdx = segIdx;
    let finalT = targetT;

    for (let attempt = 1; attempt <= 12 && (trackers.has(finalCellId) || sources.some((s) => s.cell_id === finalCellId || haversineMeters(s.lat, s.lon, finalLat, finalLon) < 150)); attempt++) {
      finalSegIdx = (segIdx + attempt) % (route.points.length - 1);
      finalT = 0.25 + ((attempt * 0.13) % 0.6);
      [finalLat, finalLon] = interpolateSegment(route, finalSegIdx, finalT);
      finalCellId = latLngToCell(finalLat, finalLon, 10);
    }

    const src: PotholeSource = {
      id: `injected-${injectCounter}-${now}`,
      route_idx: targetRouteIdx,
      seg_idx: finalSegIdx,
      seg_t: finalT,
      lat: finalLat,
      lon: finalLon,
      cell_id: finalCellId,
      street_name: route.street_name,
      severity: 3,
      is_true_hazard: true,
      active_after_ms: now,
      force_next_3: true,
    };
    sources.push(src);

    // Stage 3 distinct vans on this route at ~40 m, ~110 m, and ~190 m upstream so they hit sequentially within ~20-30 s
    const stagedVans = routeVans.length >= 3 ? routeVans.slice(0, 3) : [vans[1], vans[9], vans[17]];
    const offsetsMeters = [35, 105, 180];

    stagedVans.forEach((sv, idx) => {
      sv.route_idx = targetRouteIdx;
      sv.dir = 1;
      sv.speed_kmh = 28;
      let backMeters = offsetsMeters[idx];
      let sIdx = finalSegIdx;
      let sT = finalT;

      while (backMeters > 0) {
        const len = segmentLengthMeters(route, sIdx);
        const avail = sT * len;
        if (backMeters <= avail) {
          sT -= backMeters / len;
          backMeters = 0;
        } else {
          backMeters -= avail;
          if (sIdx > 0) {
            sIdx -= 1;
            sT = 1;
          } else {
            sT = 0.02;
            backMeters = 0;
          }
        }
      }

      sv.seg_idx = sIdx;
      sv.seg_t = sT;
      const [vLat, vLon] = interpolateSegment(route, sIdx, sT);
      sv.lat = vLat;
      sv.lon = vLon;
      sv.heading_deg = Math.round(segmentHeading(route, sIdx, 1) * 10) / 10;
    });
  }

  function stop(): void {
    stopped = true;
    clearInterval(timerId);
  }

  return { inject, stop };
}
