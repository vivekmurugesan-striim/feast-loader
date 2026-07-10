"""
Runtime configuration for the Feast repo and CSV loader.

Every path is overridable via an environment variable so the same image / code
runs unchanged against different data locations (requirement: file locations
must be configurable).

    FEATURES_HOME   Root directory holding the per-group CSV sub-directories
                    (CustomerFeatures, MerchantFeatures, ...). Default: ./features
    FEAST_DATA_DIR  Directory where parquet sources + the sqlite online store
                    and registry live. Default: <repo>/data
    EVENT_TIMESTAMP Optional ISO-8601 timestamp stamped on every loaded row.
                    Default: current UTC time at load.
"""

import os
from datetime import datetime, timezone
from pathlib import Path

# Directory containing this feature repo (where feature_store.yaml lives).
REPO_DIR = Path(__file__).resolve().parent


def features_home() -> Path:
    return Path(os.environ.get("FEATURES_HOME", REPO_DIR.parent / "features")).resolve()


def data_dir() -> Path:
    return Path(os.environ.get("FEAST_DATA_DIR", REPO_DIR / "data")).resolve()


def parquet_path(parquet_name: str) -> Path:
    return data_dir() / parquet_name


def event_timestamp() -> datetime:
    raw = os.environ.get("EVENT_TIMESTAMP")
    if raw:
        # Accept a trailing 'Z' as UTC.
        return datetime.fromisoformat(raw.replace("Z", "+00:00"))
    return datetime.now(timezone.utc)


# --- Parallel online-load tuning (all overridable via environment) ----------
#   FEAST_LOAD_MODE            "fast" (parallel sharded writers, default) or
#                              "feast" (fall back to store.materialize()).
#   FEAST_LOAD_WORKERS         Number of parallel writer processes.
#   FEAST_LOAD_MIN_PARALLEL_ROWS  Views smaller than this load in a single
#                              process (parallelism overhead not worth it).
#   FEAST_LOAD_SHARD_DIR       Scratch directory for per-worker shard DBs.

def load_mode() -> str:
    return os.environ.get("FEAST_LOAD_MODE", "fast").strip().lower()


def load_workers() -> int:
    default = os.cpu_count() or 4
    return max(1, int(os.environ.get("FEAST_LOAD_WORKERS", default)))


def parallel_min_rows() -> int:
    return max(1, int(os.environ.get("FEAST_LOAD_MIN_PARALLEL_ROWS", "200000")))


def shard_dir() -> Path:
    return Path(os.environ.get("FEAST_LOAD_SHARD_DIR", data_dir() / "_shards")).resolve()
