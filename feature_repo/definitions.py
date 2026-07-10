"""
Feast feature definitions, generated from the shared :mod:`schema` description
so they always match the CSV structure the loader writes.

Registered by ``feast apply``. Five feature views are exposed, keyed by the
customer / merchant / category entities:

    customer_features                     (customer_id)
    merchant_features                     (merchant_id)
    merchant_category_features            (category)
    customer_merchant_features            (customer_id, merchant_id)
    customer_merchant_category_features   (customer_id, category)
"""

from datetime import timedelta

from feast import Entity, FeatureView, Field, FileSource
from feast.types import Float32, Float64, Int64, String

import config
import schema

# Long-lived features: aggregates are refreshed by re-loading, so a wide TTL
# keeps materialized values servable between loads.
TTL = timedelta(days=3650)

_FEAST_TYPES = {
    "int64": Int64,
    "float64": Float64,
    "float32": Float32,
    "string": String,
}

# --- Entities ---------------------------------------------------------------
customer = Entity(name="customer", join_keys=[schema.CUSTOMER_ID])
merchant = Entity(name="merchant", join_keys=[schema.MERCHANT_ID])
category = Entity(name="category", join_keys=[schema.CATEGORY])

_ENTITIES = {"customer": customer, "merchant": merchant, "category": category}


def _file_source(group: schema.FeatureGroup) -> FileSource:
    return FileSource(
        name=f"{group.name}_source",
        path=str(config.parquet_path(group.parquet_name)),
        timestamp_field=schema.EVENT_TIMESTAMP,
        created_timestamp_column=schema.CREATED_TIMESTAMP,
    )


def _feature_view(group: schema.FeatureGroup) -> FeatureView:
    fields = [Field(name=c.csv_name, dtype=_FEAST_TYPES[c.dtype]) for c in group.features]
    return FeatureView(
        name=group.name,
        entities=[_ENTITIES[e] for e in group.entity_names()],
        ttl=TTL,
        schema=fields,
        source=_file_source(group),
        online=True,
    )


# Materialize one FeatureView per group into module globals so `feast apply`
# discovers them.
FEATURE_VIEWS = [_feature_view(g) for g in schema.FEATURE_GROUPS]
for _fv in FEATURE_VIEWS:
    globals()[_fv.name] = _fv
