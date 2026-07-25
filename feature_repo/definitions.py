"""
Feast feature definitions for the transaction anomaly-detection
pipeline.

Registered with:
    feast apply
Populated into the online store with:
    feast materialize-incremental $(date -u +%Y-%m-%dT%H:%M:%S)

The FileSource here points at the Parquet output of
src/feature_engineering.py — the PySpark job and Feast share the exact
same feature definitions, which is the actual mechanism behind
"eliminating training-serving skew": the training pipeline calls
get_historical_features() and the serving path calls
get_online_features() against this one FeatureView, so there's no
second, hand-maintained copy of the feature logic that could drift out
of sync with the first.
"""
from datetime import timedelta
from pathlib import Path

from feast import Entity, FeatureService, FeatureView, Field, FileSource
from feast.types import Bool, Float64, Int32, Int64, String
from feast.value_type import ValueType

FEATURES_PATH = str(Path(__file__).resolve().parent.parent / "data" / "features.parquet")

user = Entity(
    name="user_id",
    join_keys=["user_id"],
    value_type=ValueType.INT64,
    description="A transacting customer.",
)

transaction_features_source = FileSource(
    name="transaction_features_source",
    path=FEATURES_PATH,
    timestamp_field="event_timestamp",
)

transaction_features_view = FeatureView(
    name="transaction_features",
    entities=[user],
    # 30 days: matches the longest rolling window computed upstream
    # (rolling_avg_amount_30d) — a point-in-time lookup for a training
    # row older than this wouldn't have fresh enough upstream data
    # anyway, so there's no benefit to a longer TTL here.
    ttl=timedelta(days=30),
    schema=[
        Field(name="rolling_avg_amount_7d", dtype=Float64),
        Field(name="rolling_std_amount_7d", dtype=Float64),
        Field(name="rolling_txn_count_7d", dtype=Float64),
        Field(name="rolling_avg_amount_30d", dtype=Float64),
        Field(name="amount_zscore_7d", dtype=Float64),
        Field(name="hours_since_last_txn", dtype=Float64),
        Field(name="has_prior_history", dtype=Bool),
        Field(name="is_new_merchant_category", dtype=Bool),
        Field(name="hour_of_day", dtype=Int32),
        Field(name="day_of_week", dtype=Int32),
    ],
    source=transaction_features_source,
    online=True,
    tags={"team": "fraud-detection"},
)

# Bundles exactly the features the anomaly-detection model consumes —
# src/train_anomaly_model.py and the online-serving demo both reference
# this service by name rather than re-listing feature names by hand in
# two places.
anomaly_detection_service = FeatureService(
    name="anomaly_detection_v1",
    features=[transaction_features_view],
)
