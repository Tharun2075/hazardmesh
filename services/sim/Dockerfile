# hazardmesh-sim: Condense custom input connector (or external Kafka client).
# Build context: services/sim  ->  docker build -t hazardmesh-sim services/sim
FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY hazardmesh_sim/ hazardmesh_sim/
COPY data/ data/
RUN chmod -R a+rX /app && useradd --uid 10001 --no-create-home sim
USER sim
# Settings come from env only: KAFKA_BOOTSTRAP, KAFKA_USER, KAFKA_PASSWORD, TOPIC_PREFIX,
# and optional SIM_VANS, SIM_RATE, SIM_SEED, SIM_DURATION, SIM_INJECT_LATE/DUP/BAD, SIM_DRY_RUN.
ENTRYPOINT ["python", "-m", "hazardmesh_sim"]
