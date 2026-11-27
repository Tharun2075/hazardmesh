# hazardmesh-archiver: Condense custom output connector (or external Kafka client).
# Build context: services/archiver  ->  docker build -t hazardmesh-archiver services/archiver
FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY hazardmesh_archiver/ hazardmesh_archiver/
RUN chmod -R a+rX /app && useradd --uid 10001 --no-create-home archiver
USER archiver
# Settings come from env only: KAFKA_BOOTSTRAP, KAFKA_USER, KAFKA_PASSWORD, TOPIC_PREFIX,
# MONGO_HOST, MONGO_USER, MONGO_PASSWORD, MONGO_DB and optional ARCHIVER_* (see README.md).
ENTRYPOINT ["python", "-m", "hazardmesh_archiver"]
