#!/usr/bin/env python3
"""
CSV -> Feast loader.

Reads the per-group CSV files under ``FEATURES_HOME`` (one sub-directory per
feature group, e.g. ``CustomerFeatures``), parses them according to the shared
:mod:`schema` definition, writes Feast-ready parquet sources, then applies the
feature definitions and materializes everything into the online store.

Usage:
    python loader.py                 # convert + apply + materialize
    python loader.py --skip-apply    # only (re)write the parquet sources
    python loader.py --verify        # after loading, read a sample row back

All file locations are configurable via environment variables (see config.py):
    FEATURES_HOME, FEAST_DATA_DIR, EVENT_TIMESTAMP
"""

import argparse
import glob
import subprocess
import sys
from datetime import timedelta
from pathlib import Path

import pandas as pd

# Make the feature repo importable (schema/config live alongside the Feast defs).
REPO_DIR = Path(__file__).resolve().parent / "feature_repo"
sys.path.insert(0, str(REPO_DIR))

import config  # noqa: E402
import schema  # noqa: E402

_PANDAS_DTYPES = {
    "int64": "Int64",       # nullable integer, tolerates blanks
    "float64": "float64",
    "float32": "float32",
    "string": "string",
}


def _read_group(group: schema.FeatureGroup) -> pd.DataFrame:
    """Read and parse every CSV for a group into a single normalized frame."""
    src_dir = config.features_home() / group.directory
    if not src_dir.is_dir():
        raise FileNotFoundError(f"Missing feature directory: {src_dir}")

    csv_files = sorted(glob.glob(str(src_dir / "*.csv")))
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {src_dir}")

    # Only keep the columns the schema knows about; parse each with its dtype.
    join_dtypes = {jk.csv_name: _PANDAS_DTYPES[jk.dtype] for jk in group.join_keys}
    feat_dtypes = {c.csv_name: _PANDAS_DTYPES[c.dtype] for c in group.features}
    keep_cols = list(join_dtypes) + list(feat_dtypes)

    frames = []
    for path in csv_files:
        df = pd.read_csv(path)
        missing = [c for c in keep_cols if c not in df.columns]
        if missing:
            raise ValueError(f"{path} is missing expected columns: {missing}")
        df = df[keep_cols].astype({**join_dtypes, **feat_dtypes})
        frames.append(df)
        print(f"    read {len(df):>7} rows from {Path(path).name}")

    df = pd.concat(frames, ignore_index=True)

    # Rename entity columns to their canonical Feast join keys.
    df = df.rename(columns={jk.csv_name: jk.join_key for jk in group.join_keys})

    # De-duplicate on the join keys, keeping the last occurrence.
    join_keys = [jk.join_key for jk in group.join_keys]
    before = len(df)
    df = df.drop_duplicates(subset=join_keys, keep="last").reset_index(drop=True)
    if len(df) != before:
        print(f"    dropped {before - len(df)} duplicate rows on {join_keys}")

    # Feast requires event + created timestamps on every source row.
    ts = config.event_timestamp()
    df[schema.EVENT_TIMESTAMP] = pd.Timestamp(ts)
    df[schema.CREATED_TIMESTAMP] = pd.Timestamp(ts)
    return df


def convert_all() -> None:
    """Convert every group's CSVs into a parquet source under FEAST_DATA_DIR."""
    data_dir = config.data_dir()
    data_dir.mkdir(parents=True, exist_ok=True)
    print(f"FEATURES_HOME = {config.features_home()}")
    print(f"FEAST_DATA_DIR = {data_dir}")

    for group in schema.FEATURE_GROUPS:
        print(f"[{group.name}] loading '{group.directory}/'")
        df = _read_group(group)
        out = config.parquet_path(group.parquet_name)
        df.to_parquet(out, index=False)
        print(f"    wrote {len(df):>7} rows -> {out.name}\n")


def apply_and_materialize() -> None:
    """Register feature views and load them into the online store."""
    print("Running `feast apply`...")
    subprocess.run(["feast", "apply"], cwd=str(REPO_DIR), check=True)

    if config.load_mode() == "feast":
        _materialize_with_feast()
    else:
        _materialize_parallel()


def _materialize_with_feast() -> None:
    """Original single-threaded path (fallback via FEAST_LOAD_MODE=feast)."""
    from feast import FeatureStore

    store = FeatureStore(repo_path=str(REPO_DIR))
    # event_timestamp is ~load time; widen the window so boundary rows are caught.
    end = config.event_timestamp() + timedelta(days=1)
    start = end - timedelta(days=3650)
    print(f"Materializing {start.date()} -> {end.date()} into online store...")
    store.materialize(start_date=start, end_date=end)
    print("Materialization complete.")


def _online_store_db() -> Path:
    """Resolve the sqlite online-store path exactly as `feast serve` sees it.

    feature_store.yaml declares it relative to the feature repo directory, so it
    is independent of FEAST_DATA_DIR (which only governs the parquet sources)."""
    import yaml

    cfg = yaml.safe_load((REPO_DIR / "feature_store.yaml").read_text())
    return (REPO_DIR / cfg["online_store"]["path"]).resolve()


def _materialize_parallel() -> None:
    """Fast path: parallel, sharded writers into the sqlite online store."""
    import yaml

    import parallel_writer

    cfg = yaml.safe_load((REPO_DIR / "feature_store.yaml").read_text())
    project = cfg["project"]
    online_db = _online_store_db()
    workers = config.load_workers()
    min_parallel = config.parallel_min_rows()
    shard_root = config.shard_dir()

    print(f"Parallel online load: project={project} online_store={online_db} "
          f"workers={workers} min_parallel_rows={min_parallel}")

    for group in schema.FEATURE_GROUPS:
        join_keys = [(jk.join_key, parallel_writer.JOIN_KEY_CODE[jk.dtype])
                     for jk in group.join_keys]
        features = [(c.csv_name, parallel_writer.FEATURE_CODE[c.dtype])
                    for c in group.features]
        parallel_writer.materialize_group_online(
            view_name=group.name,
            project=project,
            online_db=online_db,
            parquet_path=config.parquet_path(group.parquet_name),
            join_keys=join_keys,
            features=features,
            event_timestamp_col=schema.EVENT_TIMESTAMP,
            created_timestamp_col=schema.CREATED_TIMESTAMP,
            workers=workers,
            min_parallel_rows=min_parallel,
            shard_root=shard_root,
        )
    print("Parallel online load complete.")


def verify() -> None:
    """Read one sample row per feature view back out of the online store."""
    from feast import FeatureStore

    store = FeatureStore(repo_path=str(REPO_DIR))
    print("\n--- Online read-back check ---")
    for group in schema.FEATURE_GROUPS:
        df = pd.read_parquet(config.parquet_path(group.parquet_name))
        sample = df.iloc[0]
        entity_row = {jk.join_key: _py(sample[jk.join_key]) for jk in group.join_keys}
        refs = [f"{group.name}:{c.csv_name}" for c in group.features[:3]]
        result = store.get_online_features(features=refs, entity_rows=[entity_row]).to_dict()
        print(f"[{group.name}] {entity_row} -> "
              + ", ".join(f"{k}={v[0]}" for k, v in result.items() if k not in entity_row))


def _py(value):
    """Convert a pandas scalar to a plain Python int/str for entity rows."""
    if pd.api.types.is_integer(value):
        return int(value)
    return str(value)


def main() -> None:
    parser = argparse.ArgumentParser(description="Load CSV feature data into Feast.")
    parser.add_argument("--skip-apply", action="store_true",
                        help="Only convert CSVs to parquet; skip apply/materialize.")
    parser.add_argument("--verify", action="store_true",
                        help="Read a sample row per view back after loading.")
    args = parser.parse_args()

    convert_all()
    if not args.skip_apply:
        apply_and_materialize()
    if args.verify:
        verify()


if __name__ == "__main__":
    main()
