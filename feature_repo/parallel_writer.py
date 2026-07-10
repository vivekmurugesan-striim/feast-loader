"""
High-throughput parallel writer for the Feast SQLite online store.

Feast's built-in ``store.materialize()`` writes the online store one
``UPDATE`` + ``INSERT OR IGNORE`` per feature per row, single-threaded. For the
large views (e.g. ``customer_merchant_features`` with ~7.5M rows / ~7 features,
i.e. ~50M statements) that takes over an hour.

This module replaces that hot path with a **parallel, sharded** loader that
produces byte-for-byte the same rows Feast's own writer would, so the running
``feast serve`` feature server reads them transparently:

  1. Each view's deduplicated rows are partitioned into N disjoint ranges.
  2. N worker processes run concurrently. Each one serializes its partition
     (entity keys via :func:`serialize_entity_key`, feature values via the
     Feast ``Value`` proto) and writes it into its **own** SQLite shard file.
     Because every worker owns a private database file there is no writer-lock
     contention (SQLite allows only one writer per file).
  3. The shards are merged into Feast's real online-store table with
     ``ATTACH DATABASE`` + ``INSERT OR REPLACE ... SELECT`` (a set-based, C-level
     copy).

Safety / no-overwrite guarantees:
  * Partitions are disjoint, so no entity key is produced by two workers -- no
    lost updates between parallel writers.
  * Each feast feature view has its own online table, so loading one view never
    touches another view's rows.
  * The merge uses ``INSERT OR REPLACE`` keyed on ``(entity_key, feature_name)``,
    which upserts this view's own keys and leaves every other row untouched.
"""

import math
import shutil
import sqlite3
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pandas as pd

from feast.infra.key_encoding_utils import serialize_entity_key
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto

# Feast serializes int64 entity keys as 8 bytes at serialization version 2
# (matches entity_key_serialization_version: 2 in feature_store.yaml).
ENTITY_KEY_SERIALIZATION_VERSION = 2

# schema dtype -> single-char code used by the worker to build the right proto.
FEATURE_CODE = {"int64": "i", "float64": "d", "float32": "f", "string": "s"}
JOIN_KEY_CODE = {"int64": "i", "string": "s"}

_INSERT_BATCH = 50_000

# Full 6-column schema Feast's SqliteOnlineStore.update() creates. Shard tables
# use the identical DDL so the merge SELECT lines up column-for-column.
_DDL_TEMPLATE = (
    "CREATE TABLE IF NOT EXISTS {table} "
    "(entity_key BLOB, feature_name TEXT, value BLOB, vector_value BLOB, "
    "event_ts timestamp, created_ts timestamp, "
    "PRIMARY KEY(entity_key, feature_name))"
)
_INDEX_TEMPLATE = (
    "CREATE INDEX IF NOT EXISTS {table}_ek ON {table} (entity_key)"
)


def _connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(
        path,
        detect_types=sqlite3.PARSE_DECLTYPES | sqlite3.PARSE_COLNAMES,
        check_same_thread=False,
    )
    # Durability is not needed for a rebuildable bulk load; trade it for speed.
    conn.execute("PRAGMA journal_mode = OFF")
    conn.execute("PRAGMA synchronous = OFF")
    conn.execute("PRAGMA temp_store = MEMORY")
    conn.execute("PRAGMA cache_size = -200000")  # ~200 MB page cache
    return conn


def _value_proto(code: str, x) -> ValueProto:
    """Build the Feast Value proto for one feature cell (empty proto for nulls)."""
    if x is None or (code in ("d", "f") and isinstance(x, float) and x != x):
        return ValueProto()
    try:
        if not isinstance(x, str) and pd.isna(x):
            return ValueProto()
    except (TypeError, ValueError):
        pass
    if code == "i":
        return ValueProto(int64_val=int(x))
    if code == "d":
        return ValueProto(double_val=float(x))
    if code == "f":
        return ValueProto(float_val=float(x))
    return ValueProto(string_val=str(x))


def _write_shard(task: dict) -> Tuple[str, int]:
    """
    Worker entrypoint (must be top-level for multiprocessing pickling).

    Serializes one row-partition (read from its shard parquet) and writes it to
    a private SQLite shard database. Returns (shard_db_path, rows_written).
    """
    shard_parquet: str = task["shard_parquet"]
    shard_db: str = task["shard_db"]
    table: str = task["table"]
    join_keys: List[Tuple[str, str]] = task["join_keys"]      # [(name, code)]
    features: List[Tuple[str, str]] = task["features"]        # [(name, code)]
    event_ts: datetime = task["event_ts"]
    created_ts: datetime = task["created_ts"]

    df = pd.read_parquet(shard_parquet)
    n = len(df)

    # Pull each column out once as a plain Python list; per-cell attribute access
    # on a DataFrame is far slower than indexing a list.
    jk_names = [name for name, _ in join_keys]
    jk_cols = [(code, df[name].tolist()) for name, code in join_keys]
    feat_cols = [(name, code, df[name].tolist()) for name, code in features]

    rows = []
    append = rows.append
    for i in range(n):
        entity_values = [
            ValueProto(int64_val=int(col[i])) if code == "i"
            else ValueProto(string_val=str(col[i]))
            for code, col in jk_cols
        ]
        ek = EntityKeyProto(join_keys=jk_names, entity_values=entity_values)
        ek_bin = serialize_entity_key(
            ek, entity_key_serialization_version=ENTITY_KEY_SERIALIZATION_VERSION
        )
        for name, code, col in feat_cols:
            val_bin = _value_proto(code, col[i]).SerializeToString()
            append((ek_bin, name, val_bin, event_ts, created_ts))

    conn = _connect(shard_db)
    try:
        conn.execute(_DDL_TEMPLATE.format(table=table))
        conn.execute("BEGIN")
        insert = (
            f"INSERT OR REPLACE INTO {table} "
            "(entity_key, feature_name, value, event_ts, created_ts) "
            "VALUES (?, ?, ?, ?, ?)"
        )
        for start in range(0, len(rows), _INSERT_BATCH):
            conn.executemany(insert, rows[start:start + _INSERT_BATCH])
        conn.execute("COMMIT")
    finally:
        conn.close()
    return shard_db, n


def _to_naive_utc(value) -> datetime:
    ts = pd.Timestamp(value)
    if ts.tzinfo is not None:
        ts = ts.tz_convert("UTC").tz_localize(None)
    return ts.to_pydatetime()


def _ensure_table(online_db: Path, table: str) -> None:
    conn = _connect(str(online_db))
    try:
        conn.execute(_DDL_TEMPLATE.format(table=table))
        conn.execute(_INDEX_TEMPLATE.format(table=table))
        conn.commit()
    finally:
        conn.close()


def _merge_shards(online_db: Path, table: str, shard_dbs: List[str]) -> None:
    conn = _connect(str(online_db))
    try:
        for shard_db in shard_dbs:
            conn.execute("ATTACH DATABASE ? AS shard", (shard_db,))
            conn.execute("BEGIN")
            conn.execute(
                f"INSERT OR REPLACE INTO main.{table} "
                "(entity_key, feature_name, value, vector_value, event_ts, created_ts) "
                f"SELECT entity_key, feature_name, value, vector_value, event_ts, created_ts "
                f"FROM shard.{table}"
            )
            conn.execute("COMMIT")
            conn.execute("DETACH DATABASE shard")
    finally:
        conn.close()


def materialize_group_online(
    *,
    view_name: str,
    project: str,
    online_db: Path,
    parquet_path: Path,
    join_keys: List[Tuple[str, str]],
    features: List[Tuple[str, str]],
    event_timestamp_col: str,
    created_timestamp_col: str,
    workers: int,
    min_parallel_rows: int,
    shard_root: Path,
) -> int:
    """
    Load one feature view's parquet source into the online store in parallel.

    ``join_keys`` / ``features`` are ``(column_name, dtype_code)`` pairs where the
    code is one of ``i`` (int64), ``d`` (float64/double), ``f`` (float32) or
    ``s`` (string). Returns the number of entity rows written.
    """
    table = f"{project}_{view_name}"
    _ensure_table(online_db, table)

    df = pd.read_parquet(parquet_path)
    total = len(df)
    if total == 0:
        print(f"    [{view_name}] no rows to load")
        return 0

    event_ts = _to_naive_utc(df[event_timestamp_col].iloc[0])
    created_ts = _to_naive_utc(df[created_timestamp_col].iloc[0])

    # Keep only entity + feature columns in the shards (timestamps are constant
    # and passed as scalars, so they don't need to travel per-row).
    keep = [name for name, _ in join_keys] + [name for name, _ in features]
    df = df[keep]

    n_workers = 1 if total < min_parallel_rows else max(1, min(workers, total))
    chunk = math.ceil(total / n_workers)

    group_shard_dir = shard_root / view_name
    if group_shard_dir.exists():
        shutil.rmtree(group_shard_dir)
    group_shard_dir.mkdir(parents=True, exist_ok=True)

    tasks = []
    for idx in range(n_workers):
        part = df.iloc[idx * chunk:(idx + 1) * chunk]
        if part.empty:
            continue
        shard_parquet = group_shard_dir / f"part{idx}.parquet"
        shard_db = group_shard_dir / f"part{idx}.db"
        part.to_parquet(shard_parquet, index=False)
        tasks.append({
            "shard_parquet": str(shard_parquet),
            "shard_db": str(shard_db),
            "table": table,
            "join_keys": join_keys,
            "features": features,
            "event_ts": event_ts,
            "created_ts": created_ts,
        })
    del df

    print(f"    [{view_name}] {total} rows -> {len(tasks)} shard(s) x "
          f"{len(features)} feature(s)")

    shard_dbs: List[str] = []
    if len(tasks) == 1:
        shard_dbs.append(_write_shard(tasks[0])[0])
    else:
        with ProcessPoolExecutor(max_workers=n_workers) as pool:
            for shard_db, written in pool.map(_write_shard, tasks):
                shard_dbs.append(shard_db)

    # Merge is sequential but set-based; disjoint shards => no key collisions.
    _merge_shards(online_db, table, shard_dbs)
    shutil.rmtree(group_shard_dir, ignore_errors=True)
    print(f"    [{view_name}] merged into {table}")
    return total
