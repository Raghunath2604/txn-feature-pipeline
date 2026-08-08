"""
Tests for the PostgreSQL schema — confirms the indices in sql/schema.sql
actually exist and that the planner uses them for the query patterns
they were designed for. Skipped automatically if no PostgreSQL server
is reachable (e.g. in a CI runner without a postgres service
container), rather than failing the whole suite over an environment
gap unrelated to the code itself.
"""
import os

import psycopg2
import pytest

DB_CONFIG = {
    "host": os.environ.get("PGHOST", "localhost"),
    "port": os.environ.get("PGPORT", "5432"),
    "dbname": os.environ.get("PGDATABASE", "txn_pipeline"),
    "user": os.environ.get("PGUSER", "mlops"),
    "password": os.environ.get("PGPASSWORD", "mlops_dev_pw"),
}


def _db_available() -> bool:
    try:
        conn = psycopg2.connect(**DB_CONFIG, connect_timeout=2)
        conn.close()
        return True
    except psycopg2.OperationalError:
        return False


pytestmark = pytest.mark.skipif(
    not _db_available(),
    reason="PostgreSQL not reachable — start it and run sql/schema.sql + "
           "sql/load_and_benchmark.py first (see README)",
)


@pytest.fixture
def conn():
    c = psycopg2.connect(**DB_CONFIG)
    yield c
    c.close()


def test_expected_indices_exist(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT indexname FROM pg_indexes WHERE tablename = 'transactions'")
        index_names = {row[0] for row in cur.fetchall()}
    assert "idx_transactions_user_time" in index_names
    assert "idx_transactions_category" in index_names
    assert "idx_transactions_timestamp" in index_names


def test_user_time_range_query_uses_index_not_seq_scan(conn):
    with conn.cursor() as cur:
        cur.execute("SET jit = off")
        cur.execute(
            "EXPLAIN (FORMAT TEXT) SELECT * FROM transactions "
            "WHERE user_id = 1 AND event_timestamp >= '2026-06-01' ORDER BY event_timestamp"
        )
        plan = "\n".join(row[0] for row in cur.fetchall())
    assert "Seq Scan" not in plan, f"expected an index scan, got:\n{plan}"


def test_table_has_expected_row_count(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM transactions")
        count = cur.fetchone()[0]
    assert count > 0
