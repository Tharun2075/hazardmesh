# hazardmesh-gateway: Condense custom app with "Expose HTTPs Server" (FastAPI + SSE + the dashboard).
# Build context: services/gateway. Condense builds from the uploaded app folder (Dockerfile at its root, no repo
# around it), so the dashboard is pre-built on the Mac and copied in: tools/bundle_gateway.sh runs `npm run build`
# in web/, copies web/dist into services/gateway/static/ and makes the upload tarball.
#   tools/bundle_gateway.sh && docker build -t hazardmesh-gateway services/gateway
FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
# The Condense builder cannot reach PyPI, so tools/bundle_gateway.sh vendors the linux wheels into wheels/ (empty in git):
#   pip download -r requirements.txt --platform manylinux_2_28_x86_64 --python-version 3.11 --only-binary=:all: -d wheels
COPY wheels/ wheels/
RUN if ls wheels/*.whl >/dev/null 2>&1; then pip install --no-cache-dir --no-index --find-links wheels -r requirements.txt; \
    else pip install --no-cache-dir --default-timeout=120 --retries 10 -r requirements.txt; fi && rm -rf wheels
COPY hazardmesh_gateway/ hazardmesh_gateway/
# The dashboard build (web/dist). Without the bundle step it holds only .gitkeep and "/" answers 404 (API still works).
COPY static/ static/
ENV GATEWAY_STATIC_DIR=/app/static
RUN chmod -R a+rX /app && useradd --uid 10001 --no-create-home gateway
USER gateway
EXPOSE 8080
# Settings come from env only: KAFKA_BOOTSTRAP, KAFKA_USER, KAFKA_PASSWORD, TOPIC_PREFIX, portNumber (Condense sets it),
# and optional ALLOWED_ORIGINS, ROOT_PATH, SSE_MAX_CLIENTS, GATEWAY_DEMO_INJECT + DEMO_TOKEN, GATEWAY_STAGES, GATEWAY_STATIC_DIR.
ENTRYPOINT ["python", "-m", "hazardmesh_gateway"]
