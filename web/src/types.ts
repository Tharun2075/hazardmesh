// TypeScript mirror of CONTRACT.md (the contract wins on conflict). snake_case = wire format.
export const SCHEMA_VERSION = 1 as const;
export type HazardState = 'suspect' | 'confirmed' | 'expired';

export interface VanPosition {
  schema_version: number; event_id: string; vehicle_id: string;
  lat: number; lon: number; heading_deg: number; speed_kmh: number;
  cell_id: string; event_ts_ms: number; gateway_ts_ms: number;
}
export interface HazardCell {
  schema_version: number; cell_id: string; state: HazardState;
  vans_confirming: number; vans_required: number; severity: number; street_name: string;
  lat: number; lon: number; first_seen_ms: number; last_seen_ms: number; expires_at_ms: number;
  event_ts_ms: number; gateway_ts_ms: number;
  /** "harsh_braking" = harsh-braking hotspot (keyed "hb:"+cell_id in the UI); absent = pothole */
  type?: 'harsh_braking';
}
export interface Advisory {
  schema_version: number; vehicle_id: string; cell_id: string; distance_m: number;
  severity: number; message: string; event_ts_ms: number; valid_until_ms: number;
}
export interface LatencySample {
  schema_version: number; event_id: string; event_ts_ms: number; gateway_ts_ms: number;
}
export interface TopicRate { topic: string; msg_per_s: number }
export type DlqReason = '' | 'late' | 'out_of_box' | 'bad_speed' | 'missing_field' | 'bad_type' | 'bad_json' | 'future_ts';
export type StageRunState = 'running' | 'stale' | 'unknown';
export interface StageStatus { stage: string; state: StageRunState; last_seen_ms: number | null }
export interface TopicHealth {
  schema_version: number; ts_ms: number; topics: TopicRate[];
  /** null = unknown (engine health not available) */
  dlq_count: number | null; dlq_last_reason: DlqReason;
  dedupe_count: number | null; stages_running: number; stages_total: number;
  /** rolling window (window_s, default 15 min); absent/null = unknown (older engine) */
  dlq_window_count?: number | null; dlq_window_by_reason?: Partial<Record<Exclude<DlqReason, ''>, number>> | null;
  dedupe_window_count?: number | null; window_s?: number | null;
  /** null = unknown: Kafka cannot tell where a stage runs, the gateway never guesses */
  all_stages_on_condense: boolean | null;
  /** per-stage evidence; the UI's stages line comes only from this list (null/absent = unknown) */
  stages: StageStatus[] | null;
  source: 'engine' | 'gateway';
}
export interface RoaddeskRow {
  schema_version: number; cell_id: string; street_name: string; severity: number; state: HazardState;
  vans_confirming: number; first_seen_ms: number; last_seen_ms: number;
}
export interface AccuracyStats {
  schema_version: number; ts_ms: number; window_min: number;
  true_positives: number; false_positives: number; false_negatives: number;
  false_alarm_rate: number; recall: number;
  /** harsh-braking hotspots, same fields; top-level fields are potholes */
  braking?: Pick<AccuracyStats, 'true_positives' | 'false_positives' | 'false_negatives' | 'false_alarm_rate' | 'recall'>;
}
/** Fleet-health alert (schemas/vehicle-alert.json), passed through by the gateway. */
export type AlertRule = 'low_tyre_pressure' | 'tyre_imbalance' | 'engine_overheat' | 'low_fuel';
export interface VehicleAlert {
  schema_version: number; alert_id: string; vehicle_id: string; rule: AlertRule; state: 'raised' | 'cleared';
  severity: number; value: number; threshold: number; unit: 'psi' | 'C' | 'pct'; where?: string;
  readings: number; window: number; since_ts_ms: number; event_ts_ms: number; emitted_ms: number; message: string;
  gateway_ts_ms?: number;
}
export interface HazardRemoved { schema_version: number; cell_id: string; gateway_ts_ms: number }
export interface Snapshot {
  schema_version: number; server_ts_ms: number; vans: VanPosition[]; hazards: HazardCell[];
  roaddesk: RoaddeskRow[]; health: TopicHealth | null; accuracy: AccuracyStats | null;
  /** last 20 fleet-health alerts, oldest first (gateway 1.7.0+; absent from older gateways) */
  alerts?: VehicleAlert[];
}
/** One SSE message: `type` is the SSE event name, `data` its JSON body. */
export type HmEvent =
  | { type: 'snapshot'; data: Snapshot }
  | { type: 'van_position'; data: VanPosition }
  | { type: 'hazard_cell'; data: HazardCell }
  | { type: 'hazard_removed'; data: HazardRemoved }
  | { type: 'advisory'; data: Advisory }
  | { type: 'latency_sample'; data: LatencySample }
  | { type: 'topic_health'; data: TopicHealth }
  | { type: 'roaddesk_row'; data: RoaddeskRow }
  | { type: 'accuracy_stats'; data: AccuracyStats }
  | { type: 'vehicle_alert'; data: VehicleAlert };
export type HmEventType = HmEvent['type'];
export const EVENT_TYPES: HmEventType[] = [
  'snapshot', 'van_position', 'hazard_cell', 'hazard_removed', 'advisory', 'latency_sample', 'topic_health', 'roaddesk_row', 'accuracy_stats',
  'vehicle_alert',
];
export type ConnStatus = 'mock' | 'connecting' | 'live' | 'reconnecting';
