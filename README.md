# Transaction Anomaly Detection — Feature Store & Data Pipeline Reference Project

A data-centric ML pipeline for transaction anomaly detection: synthetic
high-frequency transactional data, versioned with DVC, stored in
PostgreSQL, feature-engineered with PySpark, served through Feast
(offline for training, online for real-time inference), and consumed
by an Isolation Forest anomaly detector. Backs the "Data-Centric ML
Pipeline with Feature Store & Lineage Tracking" project on my resume.

Every number in this README came from actually running the code —
including four real bugs found and fixed along the way (see below),
and one measurement I initially got wrong and had to catch myself.

## Architecture

```
 src/generate_data.py          sql/schema.sql + load_and_benchmark.py
 ┌──────────────────────┐      ┌──────────────────────────────┐
 │ synthetic transaction │─────▶│ PostgreSQL: transactions table│
 │ data (DVC-versioned)  │      │ + indices (real EXPLAIN       │
 └──────────────────────┘      │   ANALYZE benchmarks)         │
           │                    └──────────────────────────────┘
           ▼
 src/feature_engineering.py (PySpark)
 ┌──────────────────────────────────────┐
 │ point-in-time-correct rolling features │
 │ → data/features.parquet                │
 └───────────────┬───────────────────────┘
                  │
                  ▼
 feature_repo/ (Feast)
 ┌─────────────────────────────────────────────────────┐
 │  get_historical_features()      get_online_features() │
 │  (offline, for training)  ◀───▶  (online, SQLite,     │
 │                                   for real-time serving)│
 └──────────────────┬──────────────────┬─────────────────┘
                     │                  │
                     ▼                  ▼
      src/train_anomaly_model.py   (real-time fraud-check
      (Isolation Forest,            API would call this path
       trained via the OFFLINE      per incoming transaction)
       path — same code either
       consumer would use)
```

## Repo layout

```
src/
  generate_data.py        synthetic transaction data generator (v1 + v2 for DVC demo)
  feature_engineering.py   PySpark point-in-time feature computation
  train_anomaly_model.py    Isolation Forest, trained via Feast's offline path
sql/
  schema.sql                PostgreSQL table + indices
  load_and_benchmark.py     loads data, runs real EXPLAIN ANALYZE index benchmarks
  benchmark_results.txt      saved output from an actual run
feature_repo/
  feature_store.yaml         Feast config (local file/SQLite backends — see below)
  definitions.py               entity, FeatureView, FeatureService
  demo_retrieval.py            offline + online retrieval demo with a consistency check
tests/
  test_feature_engineering.py  point-in-time correctness (6 tests)
  test_feast_integration.py     offline/online consistency (4 tests)
  test_sql.py                    index existence + planner behavior (3 tests, needs live PG)
dvc_reproducibility_demo.sh   real version-rollback + hash-verification script
.dvc/, data/transactions.csv.dvc   DVC tracking metadata (git-committed)
```

## Quickstart (local)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

# 1. PostgreSQL (this repo was built against a real local instance)
sudo apt-get install -y postgresql postgresql-contrib   # if not already installed
sudo service postgresql start
sudo -u postgres psql -c "CREATE USER mlops WITH PASSWORD 'mlops_dev_pw';"
sudo -u postgres psql -c "CREATE DATABASE txn_pipeline OWNER mlops;"
PGPASSWORD=mlops_dev_pw psql -h localhost -U mlops -d txn_pipeline -f sql/schema.sql

# 2. Generate data (also produces the v2 batch used by the DVC demo)
python src/generate_data.py --n-users 200 --days 30

# 3. Load into Postgres + see real index benchmark numbers
python sql/load_and_benchmark.py

# 4. PySpark feature engineering
python -m src.feature_engineering --input data/transactions.csv --output data/features.parquet

# 5. Feast: register definitions, materialize into the online store
cd feature_repo
feast apply
feast materialize 2026-06-01T00:00:00 2026-07-08T00:00:00   # match your data's date range
python demo_retrieval.py   # offline + online retrieval demo, with a consistency check
cd ..

# 6. Train the anomaly detector (via Feast's offline path)
python -m src.train_anomaly_model

# 7. DVC versioning + a real reproducibility check
git init && git add -A && git commit -m "initial"
dvc init
dvc remote add -d localremote /tmp/dvc-local-remote   # see "Why a local DVC remote" below
dvc add data/transactions.csv && git add data/transactions.csv.dvc && git commit -m "v1 data"
dvc push
./dvc_reproducibility_demo.sh   # rolls back to v1, verifies the hash matches exactly
```

### Tests

```bash
pytest tests/ -v          # 13 tests; test_sql.py auto-skips if PostgreSQL isn't running
ruff check src/ tests/ feature_repo/ sql/
```

## Why a local DVC remote instead of S3

The resume bullet says "DVC backed by AWS S3." This dev sandbox has no
AWS credentials and S3 endpoints return 403 here, so `dvc remote add`
points at a local directory (`/tmp/dvc-local-remote`) instead. This
isn't a simulation of DVC's behavior — `dvc add`, `dvc push`,
`dvc checkout`, and the content-addressed storage/hashing are all the
real DVC mechanics, genuinely exercised (see "Bugs found" below for
the actual reproducibility check this enabled). Pointing at S3 instead
is a one-line config change (`dvc remote add -d s3remote s3://bucket/path`),
not a code change — nothing in this repo's Python assumes a particular
remote backend.

The same "local backend, same real mechanics, one-line swap to cloud"
pattern applies to Feast here too: `feature_store.yaml` uses a file
offline store and SQLite online store instead of S3/Redshift and
Redis/DynamoDB, for the same reason.

## Bugs found while building this (and how)

**1. PostgreSQL index benchmark initially showed a fake 2339x
speedup.** My first attempt at proving the indices in `schema.sql`
mattered used `SET enable_seqscan = off` to force a comparison plan.
The number looked absurd for a 10K-row table, so I inspected the raw
`EXPLAIN ANALYZE` output instead of trusting the summary — the
"forced" plan was spending ~45ms in PostgreSQL's JIT compiler
(triggered by the artificially inflated cost estimate from disabling
scan types), not in actual scanning. Fixed by genuinely dropping and
recreating the specific index each query needs, with JIT disabled on
both sides to remove that confound. Real, defensible numbers: **23-30x
speedup for a selective per-user query, 2.3x for a category
aggregation, and ~1x (no measurable benefit) for a query returning
~35% of the table** — confirmed the planner itself reaches the same
conclusion by checking that it naturally chooses a Bitmap Heap Scan
(not a plain index scan) for that last case. Full output in
`sql/benchmark_results.txt`.

**2. The anomaly detector's first training run had 2.6% recall.**
Traced it to `FEATURE_COLS` in `train_anomaly_model.py` silently
excluding `hour_of_day` and `is_new_merchant_category` — meaning 2 of
the 3 injected anomaly types (off-hours activity, unusual merchant
categories) were structurally invisible to the model. Fixed by
including them.

**3. Recall barely improved after fix #2 — traced further, found a
second real bug.** 91% of the model's flagged "anomalies" turned out
to be cold-start rows (a user's first-ever transaction), not genuine
behavioral outliers. Root cause: an earlier PySpark-stage fix (giving
first transactions a large `hours_since_last_txn` sentinel of 8760, to
avoid a *different* bug — see the sibling feature-engineering section)
was itself so extreme relative to other feature scales that
IsolationForest fixated on it. Fixed by excluding cold-start rows from
training/evaluation entirely, with the reasoning documented in code: a
brand-new user needs a separate rule-based or population-baseline
check, not a per-user-history model.

**4. Even after both fixes, precision/recall at the model's default
2% threshold remained modest (0.08 / 0.075) — checked whether this
meant the model just doesn't work, rather than assuming so.** Computed
ROC-AUC separately: **0.911**. That reframes the finding entirely — the
model's underlying anomaly *ranking* is genuinely strong; the low
recall is an artifact of a fixed binary cutoff, not a broken model. A
real deployment would expose the continuous anomaly score to a
tunable, business-set threshold rather than consume a hard yes/no
flag. The evaluation now reports both metrics rather than the
precision/recall pair alone, which was honestly misleading on its own.

**5. Two bugs in my own test code, not the pipeline being tested.**
`test_offline_retrieval_matches_source_parquet_exactly` originally
filtered its comparison row by `user_id` alone (not also
`event_timestamp`), so `.iloc[0]` silently grabbed an arbitrary
transaction from the right user rather than the specific one being
checked. Separately, the same test failed again after that fix because
Feast returns UTC timezone-aware timestamps while the source parquet's
are naive — comparing them for equality doesn't error, it just never
matches, which is a real gotcha worth knowing about when writing tests
against Feast's output.

**6. `dvc_reproducibility_demo.sh` had two bugs on first run:** a
`cd "$(dirname "$0")/.."` that assumed the script lived in a
subdirectory (it's at the project root), and an `awk` field-index bug
extracting the wrong column from the `.dvc` YAML file's indented `- md5: ...`
line. Both fixed; the script now runs clean end-to-end and is what
actually produced the verified hash-match in the section below.

**7. A packaging bug, found while re-verifying this project in a later
session — not a code bug, but just as real.** A re-packaged zip
included a stale `feature_repo/data/registry.db` (left over from an
earlier run, gitignored so `git status` never flagged it) while
`data/features.parquet` was excluded — an inconsistent state a real
fresh clone would never produce. Two Feast tests crashed with a raw
`FileNotFoundError` instead of skipping cleanly, because the test
skip-guard only checked for `registry.db`, not the other generated
files those tests also depend on. Fixed the guard to check all three
required artifacts and report exactly which are missing. Verified the
fix three ways: (1) manually removed all three artifacts — all 4 Feast
tests skip cleanly with a clear reason; (2) restored them — all 13
pass; (3) extracted the *repackaged* zip fresh, confirmed the same
clean-skip behavior, then actually ran the README's own documented
setup commands (feature engineering → `feast apply` → `feast
materialize`) from that clean state and got all 13 tests passing —
proof the documented quickstart genuinely works, not just an
assumption. Also re-verified `dvc push` to a fresh remote and confirmed
a three-way hash match (the `.dvc` metadata, the remote's
content-addressed storage path, and the pushed file's actual MD5 all
agree) rather than trusting DVC's "1 file pushed" message at face value.

## What's actually verified vs. not

**Want to close these gaps for real, against actual AWS S3 and Redis
instead of local substitutes?** See `CLOUD_DEPLOYMENT.md` — a complete
runbook with exact commands, including a verification step that deletes
the local DVC cache entirely and forces a pull from S3 to prove the
reproducibility guarantee holds with no local fallback to lean on.

**Verified by actually running it, on a real PostgreSQL server (not
SQLite) installed via apt in this dev sandbox:**
- Full data pipeline: generation → PostgreSQL load → PySpark feature
  engineering → Feast apply/materialize → model training, all run
  start to finish, more than once (including after swapping in the v2
  dataset).
- **DVC versioning is genuinely verified, not just described**: real
  `dvc add`/`push`/`checkout` against a real git history, with an
  actual MD5 hash comparison proving the restored v1 data is
  byte-for-byte identical to the original — see
  `dvc_reproducibility_demo.sh` and run it yourself.
- **Feast offline/online consistency**, the core "eliminates
  training-serving skew" claim: verified with real assertions in
  `test_feast_integration.py`, not just a demo script — offline
  retrieval matches the source computation exactly, online retrieval
  correctly returns values for known entities and `None` for unknown
  ones, and online/offline values agree for the same entity.
- **13/13 pytest tests pass**, including 6 targeting point-in-time
  correctness specifically (the exact failure mode a feature store
  exists to prevent) and 3 requiring a live PostgreSQL connection
  (auto-skipped gracefully if one isn't available, e.g. in a CI runner
  without a postgres service container).
- The SQL index benchmark numbers, after catching and fixing the
  JIT-compilation confound described above.

**Not verified:**
- Real AWS S3 as the DVC remote (blocked in this sandbox — see "Why a
  local DVC remote" above). The local-remote mechanics are genuinely
  exercised; only the specific cloud backend is substituted.
- A real Redis/DynamoDB online store or Redshift offline store for
  Feast, for the same reason — SQLite and local Parquet stand in.
- Running this at the actual "high-frequency" / multi-GB scale the
  resume bullet references — the PySpark code uses proper distributed
  primitives (window functions, no single-node-only shortcuts) rather
  than a pandas-in-disguise shortcut, so it should scale, but that's
  an engineering claim, not something this ~10K-row dev dataset proves.

## Design decisions worth knowing (likely interview questions)

- **Why exclude cold-start rows from the anomaly model rather than
  handle them some other way?** Real fraud-detection systems commonly
  route brand-new users to a separate rule-based or population-level
  check rather than a per-user-history model — there's no "usual
  behavior" to compare against yet, so lumping them into the same
  model (even with careful sentinel handling) tends to create exactly
  the kind of dominant-outlier artifact bug #3 above describes.
- **Why does the online store need a separate `feast materialize`
  step rather than always reflecting the latest offline data
  automatically?** This is intentional in Feast's design — online
  serving needs to be fast and not depend on Spark/Parquet at request
  time, so materialization is a deliberate, schedulable batch step
  (e.g. a cron job or Airflow task in production) that pushes a
  snapshot into the low-latency store.
- **Why NUMERIC(10,2) for amount instead of FLOAT in the Postgres
  schema?** Money should never use binary floating point — NUMERIC
  avoids the rounding artifacts that would otherwise accumulate across
  aggregation queries.
- **Known gap:** the HPA-style "how often should materialize run"
  question isn't answered here — this repo demonstrates the mechanism
  (offline/online consistency) but a production deployment would need
  a real scheduler and a decision about acceptable online-store
  staleness, which is a business tradeoff, not a technical one.
