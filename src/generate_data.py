"""
Generates synthetic high-frequency transactional data (credit-card-style
purchases) for the anomaly-detection feature pipeline.

Each simulated user has a stable "normal" spending pattern (typical
amount, preferred merchant categories, typical time-of-day). A small
fraction of transactions are injected anomalies — amount spikes,
off-hours activity, or unusual merchant categories for that user —
which is what the downstream Isolation Forest model is meant to catch.

Why synthetic? Same reasoning as the other two projects in this
portfolio: zero external downloads, runnable anywhere, and here it
additionally lets us know the ground-truth anomaly labels (useful for
sanity-checking the unsupervised model's output even though it never
sees the labels during training).

Run:
    python src/generate_data.py --n-users 200 --days 30
Produces:
    data/transactions.csv         (raw, would be the DVC-tracked artifact)
    data/transactions_v2.csv      (a later "day 31-37" batch, for the
                                    DVC versioning / pipeline-reproducibility demo)
"""
import argparse
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

DATA_DIR = Path(__file__).resolve().parent.parent / "data"

MERCHANT_CATEGORIES = [
    "grocery", "restaurant", "gas_station", "electronics", "clothing",
    "pharmacy", "entertainment", "travel", "utilities", "online_retail",
]


def _make_user_profiles(n_users: int, seed: int) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    profiles = []
    for uid in range(1, n_users + 1):
        home_categories = rng.choice(MERCHANT_CATEGORIES, size=rng.integers(2, 5), replace=False)
        profiles.append({
            "user_id": uid,
            "typical_amount_mean": rng.uniform(15, 120),
            "typical_amount_std": rng.uniform(5, 25),
            "typical_hour_mean": rng.uniform(9, 20),   # most activity in daytime/evening
            "daily_txn_rate": rng.uniform(0.3, 3.5),   # avg transactions per day
            "home_categories": list(home_categories),
        })
    return pd.DataFrame(profiles)


def _simulate_user_transactions(profile: pd.Series, start: datetime, days: int,
                                  anomaly_rate: float, rng: np.random.Generator) -> list:
    txns = []
    n_expected = int(profile["daily_txn_rate"] * days)
    n_expected = max(1, n_expected)

    for _ in range(n_expected):
        day_offset = rng.uniform(0, days)
        ts = start + timedelta(days=day_offset)

        is_anomaly = rng.random() < anomaly_rate
        if is_anomaly:
            anomaly_type = rng.choice(["amount_spike", "off_hours", "unusual_merchant"])
            if anomaly_type == "amount_spike":
                amount = profile["typical_amount_mean"] * rng.uniform(5, 15)
                hour = int(np.clip(rng.normal(profile["typical_hour_mean"], 2), 0, 23))
                category = rng.choice(profile["home_categories"])
            elif anomaly_type == "off_hours":
                amount = max(1.0, rng.normal(profile["typical_amount_mean"], profile["typical_amount_std"]))
                hour = int(rng.choice([0, 1, 2, 3, 4]))  # unusual overnight hour
                category = rng.choice(profile["home_categories"])
            else:  # unusual_merchant
                amount = max(1.0, rng.normal(profile["typical_amount_mean"], profile["typical_amount_std"]))
                hour = int(np.clip(rng.normal(profile["typical_hour_mean"], 2), 0, 23))
                other_categories = [c for c in MERCHANT_CATEGORIES if c not in profile["home_categories"]]
                category = rng.choice(other_categories)
        else:
            amount = max(1.0, rng.normal(profile["typical_amount_mean"], profile["typical_amount_std"]))
            hour = int(np.clip(rng.normal(profile["typical_hour_mean"], 2), 0, 23))
            category = rng.choice(profile["home_categories"])

        ts = ts.replace(hour=hour, minute=rng.integers(0, 60), second=rng.integers(0, 60))
        txns.append({
            "user_id": int(profile["user_id"]),
            "timestamp": ts,
            "amount": round(float(amount), 2),
            "merchant_category": category,
            "is_anomaly_ground_truth": bool(is_anomaly),  # for sanity-checking only —
                                                            # NOT fed to the unsupervised model
        })
    return txns


def generate(n_users: int, days: int, anomaly_rate: float, seed: int,
             start: datetime) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    profiles = _make_user_profiles(n_users, seed)

    all_txns = []
    for _, profile in profiles.iterrows():
        all_txns.extend(_simulate_user_transactions(profile, start, days, anomaly_rate, rng))

    df = pd.DataFrame(all_txns)
    df = df.sort_values(["user_id", "timestamp"]).reset_index(drop=True)
    df["transaction_id"] = range(1, len(df) + 1)
    df = df[["transaction_id", "user_id", "timestamp", "amount",
              "merchant_category", "is_anomaly_ground_truth"]]
    return df


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--n-users", type=int, default=200)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--anomaly-rate", type=float, default=0.02)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    DATA_DIR.mkdir(exist_ok=True)

    # v1: "days 0-30" — the initial dataset that gets DVC-tracked.
    v1_start = datetime(2026, 6, 1)  # noqa: DTZ001 — intentionally naive:
    # every downstream consumer (PostgreSQL's TIMESTAMP columns, PySpark,
    # Feast's event_timestamp) consistently uses naive timestamps in this
    # project. Making just this one point tz-aware would introduce a
    # naive-vs-aware mismatch — exactly the bug already found and fixed
    # in tests/test_feast_integration.py, where Feast's tz-aware output
    # had to be reconciled against this pipeline's naive convention.
    df_v1 = generate(args.n_users, args.days, args.anomaly_rate, args.seed, v1_start)
    df_v1.to_csv(DATA_DIR / "transactions.csv", index=False)
    print(f"v1: {len(df_v1)} transactions across {args.n_users} users "
          f"({df_v1['is_anomaly_ground_truth'].sum()} true anomalies) -> data/transactions.csv")

    # v2: v1 plus a further week of data (days 30-37), simulating "a
    # week later" for the DVC versioning / reproducibility demo — a
    # slightly higher anomaly rate simulates a real-world drift event.
    v2_start = v1_start + timedelta(days=args.days)
    df_v2_new = generate(args.n_users, 7, args.anomaly_rate * 1.5, args.seed + 1, v2_start)
    df_v2_new["transaction_id"] = range(len(df_v1) + 1, len(df_v1) + len(df_v2_new) + 1)
    df_v2 = pd.concat([df_v1, df_v2_new], ignore_index=True)
    df_v2.to_csv(DATA_DIR / "transactions_v2.csv", index=False)
    print(f"v2: {len(df_v2)} transactions ({len(df_v2_new)} new) -> data/transactions_v2.csv")


if __name__ == "__main__":
    main()
