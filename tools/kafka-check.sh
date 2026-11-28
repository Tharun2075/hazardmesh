#!/usr/bin/env bash
# kafka-check.sh: list our topics / tail N messages from one topic, using env creds.
#   tools/kafka-check.sh topics
#   tools/kafka-check.sh tail raw-telemetry 5
#   tools/kafka-check.sh count raw-telemetry [SINCE_MS]
#   tools/kafka-check.sh lag [SECONDS]     (group lag + msg/s per topic over a window, default 60)
#   tools/kafka-check.sh create            (topics from pipeline/topics.yaml)
# Needs KAFKA_BOOTSTRAP, KAFKA_USER, KAFKA_PASSWORD (TOPIC_PREFIX optional). The password is never printed.
# Our client password: KAFKA_PASSWORD="$(secret-get condense-kafka-sandbox hazardmesh-kafka)"
# (the Kafka client password from the dashboard's Connection details, not the dashboard login).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PY="$ROOT/.venv/bin/python"; [ -x "$PY" ] || PY=python3
for v in KAFKA_BOOTSTRAP KAFKA_USER KAFKA_PASSWORD; do
  [ -n "${!v:-}" ] || { echo "missing env $v" >&2; exit 2; }
done
echo "kafka-check: user=${KAFKA_USER} prefix=${TOPIC_PREFIX:-hazardmesh_} password=(set, hidden)" >&2
cmd="${1:-topics}"; shift || true
case "$cmd" in
  topics) exec "$PY" "$ROOT/tools/kafka_tool.py" topics ;;
  tail)   exec "$PY" "$ROOT/tools/kafka_tool.py" tail "${1:?topic}" -n "${2:-5}" ;;
  count)  if [ -n "${2:-}" ]; then exec "$PY" "$ROOT/tools/kafka_tool.py" count "${1:?topic}" --since-ms "$2";
          else exec "$PY" "$ROOT/tools/kafka_tool.py" count "${1:?topic}"; fi ;;
  lag)    exec "$PY" "$ROOT/tools/kafka_tool.py" lag --window "${1:-60}" ;;
  create) exec "$PY" "$ROOT/tools/kafka_tool.py" create "$@" ;;
  *) echo "usage: $0 topics | tail TOPIC [N] | count TOPIC [SINCE_MS] | lag [SECONDS] | create [--dry-run]" >&2; exit 2 ;;
esac
