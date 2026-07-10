#!/usr/bin/env bash
# Container entrypoint: load CSV data into Feast, then serve the online store
# over HTTP so the Java InferenceService can call POST /get-online-features.
set -euo pipefail

echo "==> Loading features from ${FEATURES_HOME:-/data/features}"
python /app/loader.py --verify

echo "==> Starting Feast feature server on 0.0.0.0:${FEAST_SERVE_PORT:-6566}"
cd /app/feature_repo
exec feast serve -h 0.0.0.0 -p "${FEAST_SERVE_PORT:-6566}"
