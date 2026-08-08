"""
Loads data/transactions.csv into PostgreSQL, then proves the indices
in sql/schema.sql actually matter by running the same queries with
indices enabled vs. force-disabled and comparing real EXPLAIN ANALYZE
output — not just asserting "indices are good practice."

Usage:
    python sql/load_and_benchmark.py
"""
import os
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

DB_CONFIG = {
    "host": os.environ.get("PGHOST", "localhost"),
    "port": os.environ.get("PGPORT", "5432"),
    "dbname": os.environ.get("PGDATABASE", "txn_pipeline"),
    "user": os.environ.get("PGUSER", "mlops"),
    "password": os.environ.get("PGPASSWORD", "mlops_dev_pw"),
}

DATA_PATH = Path(__file__).resolve().parent.parent / "data" / "transactions.csv"

BENCHMARK_QUERIES = {
    "user_time_range_scan": """
        SELECT transaction_id, amount, merchant_category
        FROM transactions
        WHERE user_id = 42 AND event_timestamp >= '2026-06-10'
        ORDER BY event_timestamp
    """,
    "category_aggregation": """
        SELECT merchant_category, COUNT(*), AVG(amount)
        FROM transactions
        WHERE merchant_category = 'electronics'
        GROUP BY merchant_category
    """,
    "recent_activity_scan": """
        SELECT COUNT(*)
        FROM transactions
        WHERE event_timestamp >= '2026-06-25'
    """,
}


def load_data(conn):
    df = pd.read_csv(DATA_PATH, parse_dates=["timestamp"])
    with conn.cursor() as cur:
        cur.execute("TRUNCATE transactions")
        rows = [
            (int(r.transaction_id), int(r.user_id), r.timestamp, float(r.amount),
             r.merchant_category, bool(r.is_anomaly_ground_truth))
            for r in df.itertuples()
        ]
        execute_values(
            cur,
            "INSERT INTO transactions (transaction_id, user_id, event_timestamp, "
            "amount, merchant_category, is_anomaly_ground_truth) VALUES %s",
            rows,
        )
    conn.commit()
    print(f"Loaded {len(df)} rows into transactions table.")


def _explain_analyze(conn, query: str) -> tuple:
    with conn.cursor() as cur:
        cur.execute(f"EXPLAIN (ANALYZE, FORMAT TEXT) {query}")
        plan_lines = [row[0] for row in cur.fetchall()]
    plan_text = "\n".join(plan_lines)
    uses_seq_scan = "Seq Scan" in plan_text
    exec_time_line = next((line for line in plan_lines if line.strip().startswith("Execution Time")), None)
    exec_ms = float(exec_time_line.split(":")[1].strip().replace(" ms", "")) if exec_time_line else None
    return plan_text, uses_seq_scan, exec_ms


# Index each benchmark query actually depends on, so we can drop/
# recreate the *specific* index each query needs rather than a single
# global "no indices" state.
QUERY_INDEX_DEPENDENCY = {
    "user_time_range_scan": ("idx_transactions_user_time",
                              "ON transactions (user_id, event_timestamp)"),
    "category_aggregation": ("idx_transactions_category",
                              "ON transactions (merchant_category)"),
    "recent_activity_scan": ("idx_transactions_timestamp",
                              "ON transactions (event_timestamp)"),
}


def benchmark(conn):
    # JIT compilation cost is a genuine but separate concern from
    # indexing — left enabled, it can dominate wall-clock time on
    # cost-inflated plans and swamp the actual index-vs-scan signal
    # we're trying to measure (confirmed by inspecting a raw EXPLAIN
    # plan during development: ~45ms was JIT inlining, not scanning).
    # Disabling it here isolates the index's effect specifically.
    with conn.cursor() as cur:
        cur.execute("SET jit = off")

    results = []
    for name, query in BENCHMARK_QUERIES.items():
        index_name, index_def = QUERY_INDEX_DEPENDENCY[name]
        print(f"\n=== {name} ===")

        # WITH the index (normal state)
        _plan_indexed, seq_indexed, time_indexed = _explain_analyze(conn, query)
        print(f"WITH index      -> uses Seq Scan: {seq_indexed}, time: {time_indexed} ms")

        # Genuinely remove the option by dropping the actual index —
        # no GUC trickery, no artificial cost inflation, so the
        # planner's choice and timing are both real.
        with conn.cursor() as cur:
            cur.execute(f"DROP INDEX {index_name}")
        _plan_dropped, seq_dropped, time_dropped = _explain_analyze(conn, query)
        print(f"index DROPPED   -> uses Seq Scan: {seq_dropped}, time: {time_dropped} ms")

        # Recreate it before the next query needs the table in its
        # normal indexed state (and so a rerun of this script is
        # idempotent).
        with conn.cursor() as cur:
            cur.execute(f"CREATE INDEX {index_name} {index_def}")
        conn.commit()

        if time_indexed and time_dropped and time_indexed > 0:
            speedup = time_dropped / time_indexed
            print(f"speedup: {speedup:.1f}x")
        results.append({
            "query": name, "time_with_index_ms": time_indexed,
            "time_without_index_ms": time_dropped,
        })

    with conn.cursor() as cur:
        cur.execute("RESET jit")
    return results


def main():
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        load_data(conn)
        results = benchmark(conn)
        print("\n=== Summary ===")
        for r in results:
            print(r)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
