# hazardmesh-advisor: Condense custom transform (or external Kafka client).
# Build context: services/advisor  ->  docker build -t hazardmesh-advisor services/advisor
FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY hazardmesh_advisor/ hazardmesh_advisor/
RUN chmod -R a+rX /app && useradd --uid 10001 --no-create-home advisor
USER advisor
# Settings come from env only: KAFKA_BOOTSTRAP, KAFKA_USER, KAFKA_PASSWORD, TOPIC_PREFIX,
# and optional ADVISOR_RADIUS_M, ADVISOR_CONE_DEG, ADVISOR_VALID_S, ADVISOR_REPEAT_S, ADVISOR_HEALTH_TOPIC.
ENTRYPOINT ["python", "-m", "hazardmesh_advisor"]
