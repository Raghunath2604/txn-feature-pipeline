"""
Tests for src/feature_engineering.py.

The single most important property to guard here is point-in-time
correctness: a transaction's rolling features must be computed only
from that user's *earlier* transactions. Getting this wrong is the
classic silent training-serving-skew bug (the model looks great
offline because it accidentally saw the future, then falls apart in
production) — exactly what a feature store is meant to prevent, so
it's worth a real regression test rather than just eyeballing sample
rows once.
"""
import pandas as pd
import pytest
from pyspark.sql import SparkSession

from src.feature_engineering import build_features


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.appName("test-features")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture
def sample_csv(tmp_path):
    df = pd.DataFrame({
        "transaction_id": [1, 2, 3, 4],
        "user_id": [1, 1, 1, 2],
        "timestamp": [
            "2026-06-01 10:00:00",
            "2026-06-02 10:00:00",
            "2026-06-03 10:00:00",
            "2026-06-01 10:00:00",
        ],
        "amount": [100.0, 200.0, 300.0, 50.0],
        "merchant_category": ["grocery", "grocery", "electronics", "grocery"],
        "is_anomaly_ground_truth": [False, False, False, False],
    })
    path = tmp_path / "sample.csv"
    df.to_csv(path, index=False)
    return str(path)


def test_first_transaction_has_no_prior_history(spark, sample_csv):
    result = build_features(spark, sample_csv).toPandas()
    first_txn = result[result["transaction_id"] == 1].iloc[0]
    assert first_txn["has_prior_history"] == False  # noqa: E712
    assert first_txn["rolling_avg_amount_7d"] == 0.0
    assert first_txn["rolling_txn_count_7d"] == 0.0


def test_rolling_average_excludes_current_transaction(spark, sample_csv):
    """The core point-in-time check: transaction 2's rolling average
    must equal transaction 1's amount alone (100.0) — NOT the average
    of transactions 1 and 2 together, which would mean the feature
    leaked transaction 2's own amount into its own rolling stat."""
    result = build_features(spark, sample_csv).toPandas()
    txn2 = result[result["transaction_id"] == 2].iloc[0]
    assert txn2["rolling_avg_amount_7d"] == 100.0
    assert txn2["rolling_txn_count_7d"] == 1.0

    txn3 = result[result["transaction_id"] == 3].iloc[0]
    assert txn3["rolling_avg_amount_7d"] == 150.0  # avg(100, 200), excluding 300
    assert txn3["rolling_txn_count_7d"] == 2.0


def test_features_are_partitioned_per_user(spark, sample_csv):
    """User 2's single transaction must not see user 1's history —
    a partition-key bug here would silently leak one user's spending
    pattern into another's features."""
    result = build_features(spark, sample_csv).toPandas()
    user2_txn = result[result["transaction_id"] == 4].iloc[0]
    assert user2_txn["has_prior_history"] == False  # noqa: E712
    assert user2_txn["rolling_txn_count_7d"] == 0.0


def test_new_merchant_category_detection(spark, sample_csv):
    result = build_features(spark, sample_csv).toPandas()
    txn1 = result[result["transaction_id"] == 1].iloc[0]  # grocery, first ever
    txn2 = result[result["transaction_id"] == 2].iloc[0]  # grocery again
    txn3 = result[result["transaction_id"] == 3].iloc[0]  # electronics, first time
    assert txn1["is_new_merchant_category"] == True  # noqa: E712
    assert txn2["is_new_merchant_category"] == False  # noqa: E712
    assert txn3["is_new_merchant_category"] == True  # noqa: E712


def test_cold_start_hours_since_last_txn_uses_sentinel_not_zero(spark, sample_csv):
    """A user's first-ever transaction should NOT show hours_since_last_txn=0
    (which would misleadingly look like a rapid-repeat transaction) —
    it should be a large sentinel indicating no prior history."""
    result = build_features(spark, sample_csv).toPandas()
    first_txn = result[result["transaction_id"] == 1].iloc[0]
    assert first_txn["hours_since_last_txn"] > 1000  # sentinel, not 0

    second_txn = result[result["transaction_id"] == 2].iloc[0]
    assert second_txn["hours_since_last_txn"] == pytest.approx(24.0, abs=0.01)


def test_no_null_features_fed_to_model(spark, sample_csv):
    """scikit-learn's IsolationForest can't handle NaN — every numeric
    feature column must be fully populated, including cold-start rows."""
    result = build_features(spark, sample_csv).toPandas()
    numeric_cols = [
        "rolling_avg_amount_7d", "rolling_std_amount_7d", "rolling_txn_count_7d",
        "rolling_avg_amount_30d", "amount_zscore_7d", "hours_since_last_txn",
    ]
    for col in numeric_cols:
        assert result[col].isnull().sum() == 0, f"{col} has null values"
