# hazardmesh-fleet-health: Condense custom transform (or external Kafka client).
# Build context: services/fleet-health  ->  docker build -t hazardmesh-fleet-health services/fleet-health
FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 -r requirements.txt
COPY hazardmesh_fleet_health/ hazardmesh_fleet_health/
RUN chmod -R a+rX /app && useradd --uid 10001 --no-create-home fleet
USER fleet
# Settings come from env only: KAFKA_BOOTSTRAP, KAFKA_USER, KAFKA_PASSWORD, TOPIC_PREFIX,
# and optional FLEET_N, FLEET_M, FLEET_CLEAR_N, FLEET_PLACARD_PSI, FLEET_LOW_TYRE_PCT, FLEET_IMBALANCE_PSI,
# FLEET_OVERHEAT_C, FLEET_LOW_FUEL_PCT, FLEET_FUTURE_SKEW_S, FLEET_MAX_VEHICLES.
ENTRYPOINT ["python", "-m", "hazardmesh_fleet_health"]
