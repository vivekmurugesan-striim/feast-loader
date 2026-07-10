"""
Central description of the Feast feature groups, derived directly from
``schema.txt``. Both the feature-repo definitions (``definitions.py``) and the
CSV loader (``loader.py``) read this single source of truth, so the parquet
sources, the registered feature views and the CSV parsing stay in lock-step.

Each :class:`FeatureGroup` maps one CSV directory (e.g. ``CustomerFeatures``)
to one Feast feature view. ``join_keys`` are the entity columns (renamed to the
canonical Feast join key); ``features`` are the served feature columns; ``drop``
lists redundant columns removed during load.
"""

from dataclasses import dataclass, field
from typing import List, Tuple

# Canonical entity join keys shared across feature views.
CUSTOMER_ID = "customer_id"
MERCHANT_ID = "merchant_id"
CATEGORY = "category"

# Timestamp columns Feast requires on every file source. Added by the loader.
EVENT_TIMESTAMP = "event_timestamp"
CREATED_TIMESTAMP = "created_timestamp"


@dataclass(frozen=True)
class JoinKey:
    csv_name: str      # column name in the source CSV
    join_key: str      # canonical Feast join key it maps to
    dtype: str         # int64 | string


@dataclass(frozen=True)
class Column:
    csv_name: str      # column name in the source CSV (also the feast feature name)
    dtype: str         # int64 | float64 | float32 | string


@dataclass(frozen=True)
class FeatureGroup:
    name: str                       # feast feature view name
    directory: str                  # sub-directory under FEATURES_HOME holding the CSVs
    join_keys: List[JoinKey]
    features: List[Column]
    drop: Tuple[str, ...] = field(default_factory=tuple)

    @property
    def parquet_name(self) -> str:
        return f"{self.name}.parquet"

    def entity_names(self) -> List[str]:
        """Feast entity names this view joins on (customer / merchant / category)."""
        mapping = {CUSTOMER_ID: "customer", MERCHANT_ID: "merchant", CATEGORY: "category"}
        return [mapping[jk.join_key] for jk in self.join_keys]


FEATURE_GROUPS: List[FeatureGroup] = [
    FeatureGroup(
        name="customer_features",
        directory="CustomerFeatures",
        join_keys=[JoinKey("ID", CUSTOMER_ID, "int64")],
        drop=("C_ID",),  # duplicate of ID
        features=[
            Column("ACCOUNT_AGE_DAYS", "int64"),
            Column("AGE", "int64"),
            Column("CITY", "string"),
            Column("CREDIT_SCORE", "int64"),
            Column("FIRST_NAME", "string"),
            Column("LAST_NAME", "string"),
            Column("CustomerTransactionCount", "int64"),
            Column("CustomerTotalAmount", "float64"),
            Column("CustomerAvgAmount", "float64"),
            Column("CustomerFraudCount", "int64"),
            Column("HighestTransactionValue", "float64"),
            Column("LowestTransactionValue", "float64"),
            Column("CustomerFraudRate", "float64"),
            Column("CustomerDeviceCount", "int64"),
            Column("TopSpentCategory", "string"),
        ],
    ),
    FeatureGroup(
        name="merchant_features",
        directory="MerchantFeatures",
        join_keys=[JoinKey("ID", MERCHANT_ID, "int64")],
        drop=("M_ID",),  # duplicate of ID
        features=[
            Column("CATEGORY", "string"),
            Column("CITY", "string"),
            Column("NAME", "string"),
            Column("MerchantTransactionCount", "int64"),
            Column("MerchantTotalAmount", "float64"),
            Column("MerchantAvgAmount", "float64"),
            Column("MerchantFraudCount", "int64"),
            Column("HighestTransactionValueForMerchant", "float64"),
            Column("LowestTransactionValueForMerchant", "float64"),
            Column("MerchantFraudRate", "float64"),
            Column("DailyTransValueAvgForMerchant", "float64"),
            Column("WeeklyTransValueAvgForMerchant", "float64"),
            Column("MonthlyTransValueAvgForMerchant", "float64"),
            Column("TopFreqMerchantday", "int64"),
            Column("LeastFreqMerchantday", "int64"),
            Column("TopFreqMerchanthour", "int64"),
            Column("LeastFreqMerchanthour", "int64"),
        ],
    ),
    FeatureGroup(
        name="merchant_category_features",
        directory="MerchantCategoryFeatures",
        join_keys=[JoinKey("MCF_CATEGORY", CATEGORY, "string")],
        features=[
            Column("CategoryTransactionCount", "int64"),
            Column("CategoryTotalAmount", "float64"),
            Column("CategoryAvgAmount", "float64"),
            Column("CategoryFraudCount", "int64"),
            Column("HighestTransactionValueForCategory", "float64"),
            Column("LowestTransactionValueForCategory", "float64"),
            Column("CategoryFraudRate", "float64"),
        ],
    ),
    FeatureGroup(
        name="customer_merchant_features",
        directory="CustomerMerchantFeatures",
        join_keys=[
            JoinKey("CM_CUSTOMER_ID", CUSTOMER_ID, "int64"),
            JoinKey("CM_MERCHANT_ID", MERCHANT_ID, "int64"),
        ],
        features=[
            Column("CustMerchTransactionCount", "int64"),
            Column("CustMerchTotalAmount", "float64"),
            Column("CustMerchAvgAmount", "float64"),
            Column("CustMerchFraudCount", "int64"),
            Column("HighestTransactionValueForMerchantByCustomer", "float64"),
            Column("CustMerchFraudRate", "float64"),
            Column("TimeSinceLastTx", "float64"),
        ],
    ),
    FeatureGroup(
        name="customer_merchant_category_features",
        directory="CustomerMerchantCategoryFeatures",
        join_keys=[
            JoinKey("CMC_CUSTOMER_ID", CUSTOMER_ID, "int64"),
            JoinKey("CMC_CATEGORY", CATEGORY, "string"),
        ],
        features=[
            Column("CustMerchCatTransactionCount", "int64"),
            Column("CustMerchCatTotalAmount", "float64"),
            Column("CustMerchCatAvgAmount", "float64"),
            Column("CustMerchCatFraudCount", "int64"),
            Column("CustMerchCatFraudRate", "float64"),
        ],
    ),
]


def group_by_name(name: str) -> FeatureGroup:
    for g in FEATURE_GROUPS:
        if g.name == name:
            return g
    raise KeyError(name)
