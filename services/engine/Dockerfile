# hazardmesh-engine: Condense Custom Transform (or external Kafka client).
# Build context: services/engine  ->  docker build -t hazardmesh-engine services/engine
FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY hazardmesh_engine/ hazardmesh_engine/
COPY data/ data/
RUN chmod -R a+rX /app && useradd --uid 10001 --no-create-home engine
USER engine
# Settings come from env only: KAFKA_BOOTSTRAP, KAFKA_USER, KAFKA_PASSWORD, TOPIC_PREFIX (default hazardmesh_),
# optional ENGINE_* tuning (see README.md). Consumer group: ${TOPIC_PREFIX}engine.
ENTRYPOINT ["python", "-m", "hazardmesh_engine"]
