"""
Demonstrates the two feature-retrieval paths Feast provides against
the SAME FeatureView — this is the actual mechanism behind "eliminating
training-serving skew," not just a slogan:

  1. get_historical_features(): point-in-time-correct feature retrieval
     for training. Given a set of (user_id, event_timestamp) rows, Feast
     joins in whatever that entity's feature values were AS OF that
     timestamp — not the latest values, which would leak future data
     into training exactly like the point-in-time bug the PySpark
     pipeline itself was careful to avoid.

  2. get_online_features(): the low-latency path. Given just a
     user_id, returns that user's current feature values from the
     online store (SQLite here; Redis/DynamoDB in a cloud deployment)
     with no join logic and no dependency on the Parquet/Spark path at
     request time — this is what a real-time API would call per
     request.

Usage:
    python feature_repo/demo_retrieval.py
"""
import time
from pathlib import Path

import pandas as pd
from feast import FeatureStore

REPO_PATH = Path(__file__).resolve().parent


def demo_offline_retrieval(store: FeatureStore):
    print("=" * 70)
    print("OFFLINE RETRIEVAL (get_historical_features) — for training")
    print("=" * 70)

    # An entity dataframe: which users, at which points in time, do we
    # want features for? In a real training job this would be however
    # many rows are in the training set (typically one row per labeled
    # example) — a handful here just to demonstrate point-in-time joins.
    features_df = pd.read_parquet(Path(__file__).resolve().parent.parent / "data" / "features.parquet")
    sample = (
        features_df[features_df["user_id"].isin([1, 2, 3])]
        .sort_values("event_timestamp")
        .groupby("user_id")
        .nth(3)  # each user's 4th transaction — has some history, not the very first
    )
    entity_df = sample[["user_id", "event_timestamp"]].reset_index(drop=True)
    print(f"\nRequesting historical features for {len(entity_df)} (user_id, timestamp) rows:")
    print(entity_df)

    training_df = store.get_historical_features(
        entity_df=entity_df,
        features=[
            "transaction_features:rolling_avg_amount_7d",
            "transaction_features:rolling_txn_count_7d",
            "transaction_features:amount_zscore_7d",
            "transaction_features:has_prior_history",
        ],
    ).to_df()
    print("\nRetrieved training features (point-in-time correct):")
    print(training_df)

    # Sanity check: these retrieved values should exactly match what
    # the PySpark job itself computed for these exact rows — if Feast's
    # join logic disagreed with the original computation, that would
    # BE a training-serving-skew bug, so this is worth checking for
    # real rather than assuming the join "just works."
    merged = entity_df.merge(features_df, on=["user_id", "event_timestamp"])
    mismatches = 0
    for _, row in training_df.iterrows():
        original = merged[merged["user_id"] == row["user_id"]].iloc[0]
        if abs(row["rolling_avg_amount_7d"] - original["rolling_avg_amount_7d"]) > 1e-6:
            mismatches += 1
    print(f"\nConsistency check vs. original PySpark output: "
          f"{'PASS' if mismatches == 0 else f'FAIL ({mismatches} mismatches)'}")


def demo_online_retrieval(store: FeatureStore):
    print("\n" + "=" * 70)
    print("ONLINE RETRIEVAL (get_online_features) — for real-time serving")
    print("=" * 70)

    start = time.time()
    online_features = store.get_online_features(
        features=[
            "transaction_features:rolling_avg_amount_7d",
            "transaction_features:rolling_txn_count_7d",
            "transaction_features:amount_zscore_7d",
            "transaction_features:has_prior_history",
        ],
        entity_rows=[{"user_id": 1}, {"user_id": 2}, {"user_id": 999999}],  # last one doesn't exist
    ).to_dict()
    latency_ms = (time.time() - start) * 1000

    print(f"\nOnline lookup latency: {latency_ms:.2f} ms (SQLite-backed local online store)")
    for i, uid in enumerate(online_features["user_id"]):
        print(f"  user_id={uid}: "
              f"rolling_avg_amount_7d={online_features['rolling_avg_amount_7d'][i]}, "
              f"has_prior_history={online_features['has_prior_history'][i]}")


def main():
    store = FeatureStore(repo_path=str(REPO_PATH))
    demo_offline_retrieval(store)
    demo_online_retrieval(store)


if __name__ == "__main__":
    main()
