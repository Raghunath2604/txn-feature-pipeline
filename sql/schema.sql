-- Schema for the raw transactional data store.
--
-- Index design is driven by the actual query patterns downstream
-- (PySpark feature engineering and Feast's offline retrieval both hit
-- this table): per-user time-range scans, and per-merchant-category
-- aggregation. See sql/benchmark_indices.py for real EXPLAIN ANALYZE
-- before/after numbers proving these indices matter, not just
-- "indices are generally good practice."

DROP TABLE IF EXISTS transactions;

CREATE TABLE transactions (
    transaction_id      BIGINT PRIMARY KEY,
    user_id              INTEGER NOT NULL,
    event_timestamp      TIMESTAMP NOT NULL,
    amount                NUMERIC(10, 2) NOT NULL,
    merchant_category     VARCHAR(32) NOT NULL,
    is_anomaly_ground_truth BOOLEAN NOT NULL
);

-- Query pattern #1: "give me user X's transactions in time order" —
-- this is exactly what Feast's get_historical_features point-in-time
-- join does per entity, and what the PySpark rolling-window feature
-- engineering does per user. A composite index on (user_id, timestamp)
-- lets Postgres satisfy both the filter and the ORDER BY from the
-- index alone.
CREATE INDEX idx_transactions_user_time
    ON transactions (user_id, event_timestamp);

-- Query pattern #2: merchant-category aggregation (e.g. "average spend
-- per category this week", used in a feature and in monitoring).
CREATE INDEX idx_transactions_category
    ON transactions (merchant_category);

-- Query pattern #3: recent-activity scans across all users (e.g. "all
-- transactions in the last 24h" for a monitoring dashboard).
CREATE INDEX idx_transactions_timestamp
    ON transactions (event_timestamp);
