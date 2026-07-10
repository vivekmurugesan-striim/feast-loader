# Feast feature store (fraud)

Loads the CSV feature data described in [`../schema.txt`](../schema.txt) into
Feast and serves it online over HTTP for the Java `InferenceService`
(`FeastOnlineClient` → `POST /get-online-features`).

## Layout

```
feast/
  feature_repo/
    feature_store.yaml   # Feast config (sqlite online store, file offline store)
    schema.py            # single source of truth: CSV columns -> feast fields
    config.py            # configurable paths (env-driven)
    definitions.py       # entities + feature views (generated from schema.py)
  loader.py              # CSV -> parquet -> feast apply -> load online store
  parallel_writer.py     # parallel, sharded writer for the sqlite online store
  Dockerfile
  docker-compose.yml
  entrypoint.sh
  requirements.txt
```

## Feature groups

| CSV directory                      | Feature view                          | Entity keys              |
|------------------------------------|---------------------------------------|--------------------------|
| `CustomerFeatures`                 | `customer_features`                   | `customer_id`            |
| `MerchantFeatures`                 | `merchant_features`                   | `merchant_id`            |
| `MerchantCategoryFeatures`         | `merchant_category_features`          | `category`               |
| `CustomerMerchantFeatures`         | `customer_merchant_features`          | `customer_id, merchant_id` |
| `CustomerMerchantCategoryFeatures` | `customer_merchant_category_features` | `customer_id, category`  |

## Configuration (all optional)

| Env var          | Default                    | Meaning                                             |
|------------------|----------------------------|-----------------------------------------------------|
| `FEATURES_HOME`  | `feast/features`           | Root dir holding the per-group CSV sub-directories  |
| `FEAST_DATA_DIR` | `feature_repo/data`        | Parquet sources + sqlite online store + registry    |
| `EVENT_TIMESTAMP`| current UTC time           | ISO-8601 timestamp stamped on every loaded row      |
| `FEAST_SERVE_PORT` | `6566`                   | Port the online server listens on                   |
| `FEAST_LOAD_MODE` | `fast`                    | `fast` = parallel sharded writers; `feast` = single-threaded `store.materialize()` |
| `FEAST_LOAD_WORKERS` | CPU count               | Number of parallel writer processes                 |
| `FEAST_LOAD_MIN_PARALLEL_ROWS` | `200000`      | Views smaller than this load in a single process    |
| `FEAST_LOAD_SHARD_DIR` | `<FEAST_DATA_DIR>/_shards` | Scratch dir for per-worker shard databases    |

The `FEATURES_HOME` tree must look like:

```
<FEATURES_HOME>/
  CustomerFeatures/*.csv
  MerchantFeatures/*.csv
  MerchantCategoryFeatures/*.csv
  CustomerMerchantFeatures/*.csv
  CustomerMerchantCategoryFeatures/*.csv
```

## Run with Docker (recommended)

```bash
# Point FEATURES_HOME at the directory containing the CSV sub-directories.
FEATURES_HOME=/abs/path/to/Features docker compose -f feast/docker-compose.yml up --build
```

This loads + materializes the data, prints a read-back check, then serves on
`http://localhost:6566`. Verify a lookup:

```bash
curl -s http://localhost:6566/get-online-features \
  -H 'Content-Type: application/json' \
  -d '{
        "features": ["customer_features:CustomerAvgAmount",
                     "customer_features:ACCOUNT_AGE_DAYS"],
        "entities": {"customer_id": [1]}
      }' | jq
```

The Java service then points `FeastOnlineClient` at `http://localhost:6566`.

## Run locally (without Docker)

```bash
cd feast-loader
pip install -r requirements.txt
FEATURES_HOME=/abs/path/to/Features python loader.py --verify   # load + read-back
cd feature_repo && feast serve -h 0.0.0.0 -p 6566               # serve
```

Loader flags: `--skip-apply` (only rewrite parquet), `--verify` (read a sample
row per view back out of the online store after loading).

## Fast parallel online load

The default load path (`FEAST_LOAD_MODE=fast`) replaces Feast's single-threaded
`store.materialize()` — which writes the sqlite online store one
`UPDATE` + `INSERT OR IGNORE` per feature per row (≈50M statements for the 7.5M-row
`customer_merchant_features`, taking over an hour) — with a parallel loader
implemented in [`parallel_writer.py`](feature_repo/parallel_writer.py):

1. Each view's deduplicated rows are split into `FEAST_LOAD_WORKERS` **disjoint**
   partitions.
2. Worker processes run concurrently; each serializes its partition (entity keys
   via Feast's `serialize_entity_key`, values via the Feast `Value` proto) and
   writes it to its **own** sqlite shard file — so there is no writer-lock
   contention (sqlite allows only one writer per file).
3. The shards are merged into Feast's real online table with
   `ATTACH DATABASE` + `INSERT OR REPLACE … SELECT` (a set-based, C-level copy).

The rows produced are byte-for-byte what Feast's own writer would produce, so the
running `feast serve` server reads them transparently (verified by an online
read-back parity check against `store.materialize()`).

**Safety / no overwrites.** Partitions are disjoint, so no entity key is written
by two workers (no lost updates). Each feature view has its own online table, so
loading one view never touches another's rows. The merge upserts on the
`(entity_key, feature_name)` primary key, leaving all other rows intact.

Set `FEAST_LOAD_MODE=feast` to fall back to the original `store.materialize()`
path at any time.
