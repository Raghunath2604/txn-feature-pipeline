"""
PySpark feature engineering for the anomaly-detection pipeline.

Computes, for each transaction, rolling statistics using ONLY that
user's transactions strictly *before* the current one (point-in-time
correctness — using future transactions to compute a "past 7-day
average" would leak information the model wouldn't actually have at
serving time, and would also break the point-in-time join semantics
Feast's offline store relies on).

Features computed per transaction:
  - rolling_avg_amount_7d / rolling_std_amount_7d: this user's spending
    stats over their own trailing 7-day window
  - rolling_txn_count_7d: how many transactions this user made in the
    trailing 7 days (a sudden burst is itself a signal)
  - amount_zscore_7d: how unusual is *this* amount relative to the
    user's own recent pattern — the single most direct anomaly signal
  - hours_since_last_txn: gap since the user's previous transaction
  - is_new_merchant_category: has this user never shopped this
    category before
  - hour_of_day, day_of_week: simple time features

Output: a Parquet feature table with (user_id, event_timestamp, ...
features ...) — the exact shape Feast expects from an offline
FeatureView source.

Usage:
    python -m src.feature_engineering --input data/transactions.csv \
                                        --output data/features.parquet
"""
import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def build_features(spark, input_path: str):
    df = spark.read.csv(input_path, header=True, inferSchema=True)
    df = df.withColumn("event_timestamp", F.to_timestamp("timestamp"))

    # Window: this user's own transactions, ordered by time, looking
    # only backward — rangeBetween in seconds (7 days = 604800s),
    # excluding the current row (-1 preceding boundary excludes "now").
    user_time_window_7d = (
        Window.partitionBy("user_id")
        .orderBy(F.col("event_timestamp").cast("long"))
        .rangeBetween(-7 * 86400, -1)
    )
    user_time_window_30d = (
        Window.partitionBy("user_id")
        .orderBy(F.col("event_timestamp").cast("long"))
        .rangeBetween(-30 * 86400, -1)
    )
    user_order_window = Window.partitionBy("user_id").orderBy("event_timestamp")

    df = df.withColumn(
        "rolling_avg_amount_7d", F.avg("amount").over(user_time_window_7d)
    ).withColumn(
        "rolling_std_amount_7d", F.stddev("amount").over(user_time_window_7d)
    ).withColumn(
        "rolling_txn_count_7d", F.count("amount").over(user_time_window_7d)
    ).withColumn(
        "rolling_avg_amount_30d", F.avg("amount").over(user_time_window_30d)
    )

    # z-score of this transaction's amount vs. the user's own recent
    # history. Guarded against div-by-zero/null for a user's first few
    # transactions (no history yet) — falls back to 0 (neither
    # anomalous-looking nor suppressed-to-null, which would break the
    # downstream model's expectation of a numeric feature).
    df = df.withColumn(
        "amount_zscore_7d",
        F.when(
            (F.col("rolling_std_amount_7d").isNotNull()) & (F.col("rolling_std_amount_7d") > 0),
            (F.col("amount") - F.col("rolling_avg_amount_7d")) / F.col("rolling_std_amount_7d"),
        ).otherwise(F.lit(0.0)),
    )

    # Time since this user's previous transaction, in hours. A cold-start
    # user (no prior transaction) gets a large sentinel value rather than
    # 0 — filling with 0 would wrongly read as "just transacted seconds
    # ago" (itself a suspicious rapid-repeat pattern) instead of "we have
    # no history for this person yet," which is a very different signal
    # to feed an anomaly detector. Caught by checking how many rows were
    # actually affected (200, one per user) before deciding this was
    # worth fixing rather than a rounding edge case.
    COLD_START_HOURS_SENTINEL = 8760.0  # one year — "effectively never"
    df = df.withColumn("prev_timestamp", F.lag("event_timestamp").over(user_order_window))
    df = df.withColumn("has_prior_history", F.col("prev_timestamp").isNotNull())
    df = df.withColumn(
        "hours_since_last_txn",
        F.when(
            F.col("prev_timestamp").isNotNull(),
            (F.col("event_timestamp").cast("long") - F.col("prev_timestamp").cast("long")) / 3600.0,
        ).otherwise(F.lit(COLD_START_HOURS_SENTINEL)),
    )

    # Has this user ever transacted in this merchant category before
    # (strictly before this transaction)? Implemented as: count of this
    # user+category pair's occurrences strictly before this row, using
    # an unbounded-preceding-to-current window then checking if the
    # count *excluding the current row* is zero.
    cat_window = (
        Window.partitionBy("user_id", "merchant_category")
        .orderBy("event_timestamp")
        .rowsBetween(Window.unboundedPreceding, -1)
    )
    df = df.withColumn("prior_category_count", F.count(F.lit(1)).over(cat_window))
    df = df.withColumn(
        "is_new_merchant_category",
        F.when(F.col("prior_category_count").isNull() | (F.col("prior_category_count") == 0), True).otherwise(False),
    )

    df = df.withColumn("hour_of_day", F.hour("event_timestamp"))
    df = df.withColumn("day_of_week", F.dayofweek("event_timestamp"))

    # Fill remaining nulls (a user's very first transaction has no
    # rolling history at all) with neutral defaults rather than nulls,
    # since scikit-learn's IsolationForest can't handle NaN input.
    feature_cols_fill_zero = [
        "rolling_avg_amount_7d", "rolling_std_amount_7d", "rolling_txn_count_7d",
        "rolling_avg_amount_30d",
    ]
    for c in feature_cols_fill_zero:
        df = df.withColumn(c, F.coalesce(F.col(c), F.lit(0.0)))

    output_cols = [
        "transaction_id", "user_id", "event_timestamp", "amount", "merchant_category",
        "rolling_avg_amount_7d", "rolling_std_amount_7d", "rolling_txn_count_7d",
        "rolling_avg_amount_30d", "amount_zscore_7d", "hours_since_last_txn",
        "has_prior_history", "is_new_merchant_category", "hour_of_day", "day_of_week",
        "is_anomaly_ground_truth",  # kept for offline evaluation only, not used as a feature
    ]
    return df.select(*output_cols)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="data/transactions.csv")
    parser.add_argument("--output", default="data/features.parquet")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("txn-feature-engineering")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")  # small dataset — no need for the 200-partition default
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        features_df = build_features(spark, args.input)
        row_count = features_df.count()
        features_df.write.mode("overwrite").parquet(args.output)
        print(f"Wrote {row_count} feature rows -> {args.output}")
        print("\nSchema:")
        features_df.printSchema()
        print("\nSample rows:")
        features_df.orderBy("user_id", "event_timestamp").show(5, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
