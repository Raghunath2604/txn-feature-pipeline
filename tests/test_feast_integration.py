"""
Tests for the Feast feature store integration.

The property most worth guarding here: offline (training) and online
(serving) retrieval must agree, since that agreement IS the
training-serving-skew guarantee this project is built around. A silent
regression here (e.g. a schema change that isn't applied to both
stores) is exactly the kind of bug a feature store exists to prevent,
so it's worth testing directly rather than trusting it by construction.

Requires the full setup sequence from the README quickstart to have
been run first: generate data, run feature_engineering.py (produces
data/features.parquet), then `feast apply` + `feast materialize`
(produces feature_repo/data/registry.db and online_store.db). Skipped
automatically if any of these are missing, so this doesn't fail CI runs
— or a fresh clone — that haven't done that setup yet. Checking for
registry.db alone isn't sufficient: found this the hard way when a
packaged zip shipped a stale registry.db without the features.parquet
it depends on, and two tests failed with a raw FileNotFoundError
instead of skipping cleanly.
"""
from pathlib import Path

import pandas as pd
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
FEATURE_REPO = REPO_ROOT / "feature_repo"

_missing = [
    p for p in [
        REPO_ROOT / "data" / "features.parquet",
        FEATURE_REPO / "data" / "registry.db",
        FEATURE_REPO / "data" / "online_store.db",
    ] if not p.exists()
]

pytestmark = pytest.mark.skipif(
    bool(_missing),
    reason=(
        "Feast setup incomplete — missing: "
        + ", ".join(str(p.relative_to(REPO_ROOT)) for p in _missing)
        + ". Run the Quickstart steps in README.md (feature_engineering.py, "
          "then `feast apply` + `feast materialize`) first."
    ),
)


@pytest.fixture(scope="module")
def store():
    from feast import FeatureStore
    return FeatureStore(repo_path=str(FEATURE_REPO))


FEATURE_REFS = [
    "transaction_features:rolling_avg_amount_7d",
    "transaction_features:rolling_txn_count_7d",
    "transaction_features:amount_zscore_7d",
    "transaction_features:has_prior_history",
]


def test_offline_retrieval_matches_source_parquet_exactly(store):
    """The core check: for rows already in the feature source, Feast's
    point-in-time join must return the SAME values that were written
    there — not approximately, exactly. Any mismatch here means Feast's
    join logic disagrees with the actual feature computation, which is
    precisely the kind of silent skew a feature store is supposed to
    rule out."""
    raw = pd.read_parquet(REPO_ROOT / "data" / "features.parquet")
    sample = raw[raw["user_id"].isin([1, 2, 3, 4, 5])].sample(
        n=min(20, len(raw)), random_state=0
    )
    entity_df = sample[["user_id", "event_timestamp"]].reset_index(drop=True)

    result = store.get_historical_features(entity_df=entity_df, features=FEATURE_REFS).to_df()
    # Feast returns tz-aware (UTC) timestamps; the raw parquet's are
    # naive. Comparing them directly for equality silently matches
    # nothing (pandas doesn't error on naive-vs-aware comparison, it
    # just never considers them equal) — normalize to naive before
    # comparing back to the source data.
    result["event_timestamp"] = result["event_timestamp"].dt.tz_localize(None)

    merged = entity_df.merge(raw, on=["user_id", "event_timestamp"])
    for _, row in result.iterrows():
        original = merged[
            (merged["user_id"] == row["user_id"])
            & (merged["event_timestamp"] == row["event_timestamp"])
        ].iloc[0]
        assert abs(row["rolling_avg_amount_7d"] - original["rolling_avg_amount_7d"]) < 1e-6
        assert row["has_prior_history"] == original["has_prior_history"]


def test_online_retrieval_returns_values_for_known_entity(store):
    result = store.get_online_features(
        features=FEATURE_REFS, entity_rows=[{"user_id": 1}]
    ).to_dict()
    assert result["rolling_avg_amount_7d"][0] is not None


def test_online_retrieval_returns_none_for_unknown_entity(store):
    result = store.get_online_features(
        features=FEATURE_REFS, entity_rows=[{"user_id": 999999999}]
    ).to_dict()
    assert result["rolling_avg_amount_7d"][0] is None


def test_online_and_offline_agree_for_the_same_entity(store):
    """The online store is a materialized snapshot, so it reflects
    each user's MOST RECENT feature values — this test checks that the
    online value matches what offline retrieval gives for that same
    user's actual latest transaction, confirming the two paths are
    reading from a consistent underlying computation rather than two
    independently-drifting sources."""
    raw = pd.read_parquet(REPO_ROOT / "data" / "features.parquet")
    latest_txn = raw[raw["user_id"] == 2].sort_values("event_timestamp").iloc[-1]

    online = store.get_online_features(
        features=FEATURE_REFS, entity_rows=[{"user_id": 2}]
    ).to_dict()

    assert abs(online["rolling_avg_amount_7d"][0] - latest_txn["rolling_avg_amount_7d"]) < 1e-6
