# Feast feature store: loads CSV feature data and serves it online over HTTP.
FROM python:3.11-slim

# Build tooling occasionally needed by feast's transitive wheels.
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Feature repo (definitions + shared schema/config) and the loader utility.
COPY feature_repo/ ./feature_repo/
COPY loader.py entrypoint.sh ./
RUN chmod +x entrypoint.sh

# Configurable locations (overridable at run time).
#   FEATURES_HOME  - mount your CSV tree here
#   FEAST_DATA_DIR - parquet sources + sqlite online store + registry
ENV FEATURES_HOME=/data/features \
    FEAST_DATA_DIR=/app/feature_repo/data \
    FEAST_SERVE_PORT=6566

EXPOSE 6566

HEALTHCHECK --interval=15s --timeout=5s --start-period=40s --retries=5 \
    CMD curl -fsS "http://localhost:${FEAST_SERVE_PORT:-6566}/health" || exit 1

ENTRYPOINT ["/app/entrypoint.sh"]
