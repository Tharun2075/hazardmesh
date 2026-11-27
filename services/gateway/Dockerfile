# hazardmesh-gateway: Condense custom app with "Expose HTTPs Server" (FastAPI + SSE).
# Build context: services/gateway  ->  docker build -t hazardmesh-gateway services/gateway
FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY hazardmesh_gateway/ hazardmesh_gateway/
RUN chmod -R a+rX /app && useradd --uid 10001 --no-create-home gateway
USER gateway
EXPOSE 8080
# Settings come from env only: KAFKA_BOOTSTRAP, KAFKA_USER, KAFKA_PASSWORD, TOPIC_PREFIX, portNumber (Condense sets it),
# and optional ALLOWED_ORIGINS, ROOT_PATH, SSE_MAX_CLIENTS, GATEWAY_DEMO_INJECT + DEMO_TOKEN, GATEWAY_STAGES, GATEWAY_STATIC_DIR.
ENTRYPOINT ["python", "-m", "hazardmesh_gateway"]
