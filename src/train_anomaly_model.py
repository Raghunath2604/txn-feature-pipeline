"""
Trains an unsupervised Isolation Forest anomaly detector on features
served through Feast's offline path, then demonstrates real-time
scoring using Feast's online path — the same FeatureView, both times.

The model never sees `is_anomaly_ground_truth` during training (that
would defeat the point of unsupervised anomaly detection); it's kept
around purely to evaluate how well the unsupervised model's flags
line up with the injected anomalies, since we happen to know them here
because this is synthetic data.

Usage:
    python -m src.train_anomaly_model
"""
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from feast import FeatureStore
from sklearn.ensemble import IsolationForest
from sklearn.metrics import precision_score, recall_score, roc_auc_score

REPO_ROOT = Path(__file__).resolve().parent.parent
ARTIFACTS_DIR = REPO_ROOT / "artifacts"

FEATURE_COLS = [
    "rolling_avg_amount_7d", "rolling_std_amount_7d", "rolling_txn_count_7d",
    "rolling_avg_amount_30d", "amount_zscore_7d", "hours_since_last_txn",
    "hour_of_day", "is_new_merchant_category",
]
FEATURE_REFS = [f"transaction_features:{c}" for c in FEATURE_COLS] + [
    "transaction_features:has_prior_history"  # retrieved for filtering only, not fed to the model
]


def load_training_data(store: FeatureStore) -> pd.DataFrame:
    """Pulls every transaction's features through Feast's OFFLINE path
    (get_historical_features) rather than reading data/features.parquet
    directly — this is the point: the training job goes through the
    same feature-serving layer the online path will use later, instead
    of a hand-rolled "just read the parquet" shortcut that could
    silently drift out of sync with what serving actually returns."""
    raw = pd.read_parquet(REPO_ROOT / "data" / "features.parquet")
    entity_df = raw[["user_id", "event_timestamp", "transaction_id",
                      "is_anomaly_ground_truth"]].copy()

    result = store.get_historical_features(entity_df=entity_df, features=FEATURE_REFS).to_df()

    # Exclude cold-start rows (a user's first-ever transaction) from
    # both training and evaluation: "is this unusual compared to the
    # user's own history" is meaningless when there's no history yet.
    # Concretely, this model gave those rows a large sentinel
    # hours_since_last_txn (8760) so they wouldn't look like a
    # misleadingly recent repeat transaction — but that same extreme,
    # unscaled value turned out to dominate IsolationForest's random
    # splits: 185 of 204 flagged "anomalies" before this fix were just
    # cold-start rows, not genuine behavioral outliers, consuming
    # nearly the whole contamination budget. A real deployment would
    # route brand-new users to a separate rule-based or
    # population-baseline check instead of this per-user-history model.
    before = len(result)
    result = result[result["has_prior_history"]].reset_index(drop=True)
    print(f"Excluded {before - len(result)} cold-start (no-history) rows from "
          f"training/eval — {len(result)} rows remain.")
    return result


def train(df: pd.DataFrame) -> IsolationForest:
    X = df[FEATURE_COLS].values
    # contamination matches the ~2% anomaly rate the data generator
    # targets — in a real deployment this would come from a business
    # estimate of expected fraud rate, not from peeking at ground truth
    # (which we only have here because the data is synthetic).
    model = IsolationForest(
        n_estimators=200,
        contamination=0.02,
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X)
    return model


def evaluate(model: IsolationForest, df: pd.DataFrame) -> dict:
    X = df[FEATURE_COLS].values
    # IsolationForest.predict: -1 = anomaly, 1 = normal
    predictions = model.predict(X)
    predicted_anomaly = predictions == -1

    y_true = df["is_anomaly_ground_truth"].values
    precision = precision_score(y_true, predicted_anomaly, zero_division=0)
    recall = recall_score(y_true, predicted_anomaly, zero_division=0)

    # decision_function: higher = more normal, so negate for "higher =
    # more anomalous" before scoring against ground truth. This measures
    # the underlying RANKING quality independent of any fixed cutoff —
    # important because precision/recall at contamination=0.02 alone
    # can look weak even when the model separates classes well; a fixed
    # 2% cutoff is one specific, somewhat arbitrary operating point, not
    # the full picture of how good the score itself is.
    anomaly_scores = -model.decision_function(X)
    auc = roc_auc_score(y_true, anomaly_scores)

    n_flagged = predicted_anomaly.sum()
    n_true = y_true.sum()
    n_correctly_flagged = (predicted_anomaly & y_true).sum()

    return {
        "precision": precision, "recall": recall, "roc_auc": auc,
        "n_flagged": int(n_flagged), "n_true_anomalies": int(n_true),
        "n_correctly_flagged": int(n_correctly_flagged),
    }


def demo_online_scoring(store: FeatureStore, model: IsolationForest):
    """Scores a couple of live users using ONLY the online feature
    path — this is what a real-time fraud-check API endpoint would do
    per incoming transaction: no Parquet file, no Spark, no join logic
    at request time, just a keyed lookup against the online store."""
    print("\n=== Online scoring demo (features via get_online_features) ===")
    online = store.get_online_features(
        features=FEATURE_REFS,
        entity_rows=[{"user_id": 1}, {"user_id": 2}, {"user_id": 3}],
    ).to_df()

    X = online[FEATURE_COLS].values
    scores = model.decision_function(X)  # higher = more normal, lower = more anomalous
    predictions = model.predict(X)

    for i, row in online.iterrows():
        label = "ANOMALOUS" if predictions[i] == -1 else "normal"
        print(f"  user_id={int(row['user_id'])}: score={scores[i]:.4f} -> {label}")


def main():
    store = FeatureStore(repo_path=str(REPO_ROOT / "feature_repo"))

    print("Loading training data via Feast offline retrieval...")
    df = load_training_data(store)
    print(f"Loaded {len(df)} rows.")

    print("\nTraining IsolationForest...")
    model = train(df)

    metrics = evaluate(model, df)
    print(f"\n=== Evaluation vs. ground truth (for sanity-checking only — "
          f"never used during training) ===")
    print(f"ROC-AUC: {metrics['roc_auc']:.3f}  (0.5=random, 1.0=perfect ranking — "
          f"measures the anomaly SCORE's quality independent of any cutoff)")
    print(f"Precision: {metrics['precision']:.3f}  Recall: {metrics['recall']:.3f}  "
          f"(at the fixed 2% contamination cutoff used by .predict())")
    print(f"Flagged {metrics['n_flagged']} of {len(df)} transactions as anomalous; "
          f"{metrics['n_correctly_flagged']} of {metrics['n_true_anomalies']} "
          f"true anomalies were among them.")

    ARTIFACTS_DIR.mkdir(exist_ok=True)
    joblib.dump(model, ARTIFACTS_DIR / "isolation_forest.joblib")
    print(f"\nSaved model -> {ARTIFACTS_DIR / 'isolation_forest.joblib'}")

    demo_online_scoring(store, model)


if __name__ == "__main__":
    main()
