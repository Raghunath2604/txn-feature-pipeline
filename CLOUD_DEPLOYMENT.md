# Closing the Gap: Running txn-feature-pipeline Against Real Cloud Infrastructure

This project's README documents three honest gaps — DVC's remote is a
local directory standing in for S3, Feast's online store is local
SQLite standing in for Redis, and everything's tested at ~13K rows, not
production scale. This guide closes the first two for real (they're a
config change, not a code change — that was always the point) and gives
you a concrete, honest path for the third.

Unlike the other two projects, this one isn't a web service — there's
no public URL at the end of this. What you get instead is proof that
the pipeline's claims hold against the actual managed services the
resume describes, not local stand-ins.

**Rough cost**: S3 storage for a small dataset is pennies. A small
Redis instance (ElastiCache `cache.t3.micro`) runs ~$12-15/month if left
running. Section 9 covers shutting it down.

---

## 0. What you'll end up with

- DVC actually pushing/pulling the tracked dataset to a real S3 bucket
- Feast's online store actually backed by a real Redis instance, not SQLite
- A documented, honest answer for the production-scale question — with
  a real 10x-larger run you can point to as evidence
- The exact same code, same tests, same reproducibility guarantees —
  proving the "local backend, one-line swap to cloud" claim in the
  README was true, not just asserted

---

## 1. Unzip and verify locally first

```bash
unzip txn-feature-pipeline.zip
cd txn-feature-pipeline
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
```

Confirm the baseline still works before changing any infrastructure —
same PostgreSQL setup as before (see README's Quickstart), then:

```bash
pytest tests/ -v   # should show a mix of passed/skipped depending on setup state
```

---

## 2. Set up AWS credentials

If you don't already have an IAM user with programmatic access:

1. AWS Console → IAM → **Users** → **Create user**
2. Name: `txn-pipeline-dvc`
3. Attach policy: **AmazonS3FullAccess** (for a personal project; scope
   this down to a specific bucket ARN if you want tighter security —
   see Section 6)
4. **Security credentials** tab → **Create access key** → choose
   "Command Line Interface (CLI)" → download or copy the Access Key ID
   and Secret Access Key

On your machine:
```bash
pip install awscli
aws configure
# AWS Access Key ID: <paste>
# AWS Secret Access Key: <paste>
# Default region: us-east-1   (or your preferred region)
# Default output format: json
```

Verify it works:
```bash
aws sts get-caller-identity
```
You should see your account ID and the `txn-pipeline-dvc` user ARN.

---

## 3. Create an S3 bucket and point DVC at it for real

```bash
aws s3 mb s3://txn-pipeline-dvc-<your-unique-suffix>
# bucket names are globally unique across ALL AWS accounts — add
# something like your name or a random string
```

Reconfigure the existing DVC remote (this repo already has DVC
initialized with real commit history — you're changing where it points,
not starting over):

```bash
dvc remote add -d s3remote s3://txn-pipeline-dvc-<your-unique-suffix>/dvc-store
dvc remote list   # confirm s3remote is now the default
```

Push the actual tracked dataset for real:

```bash
dvc push -r s3remote
```

Verify it landed in S3, independently of DVC's own success message —
same discipline as the local-remote verification already in this repo:

```bash
aws s3 ls s3://txn-pipeline-dvc-<your-unique-suffix>/dvc-store/files/md5/ --recursive
```

You should see a file whose path matches the hash in
`data/transactions.csv.dvc` (`cat data/transactions.csv.dvc` to check).

### Prove the reproducibility guarantee against S3, not local cache

This is the part worth actually doing, not skipping — it's the exact
claim the resume makes:

```bash
# Force DVC to ignore its local cache and pull from S3 for real
rm -rf .dvc/cache
git log --oneline -- data/transactions.csv.dvc   # find the v1 commit hash
git checkout <v1-commit-hash> -- data/transactions.csv.dvc
dvc pull -r s3remote
md5sum data/transactions.csv
# compare against the md5 in the .dvc file you just checked out — should match exactly
```

If that matches, you've proven round-trip reproducibility through real
S3, with no local cache to fall back on.

Restore to the latest version afterward:
```bash
git checkout HEAD -- data/transactions.csv.dvc
dvc pull -r s3remote
```

---

## 4. Set up a real Redis instance

### Option A: AWS ElastiCache (managed, simplest to reason about)

1. AWS Console → ElastiCache → **Redis clusters** → **Create Redis cluster**
2. Choose **Design your own cluster**, disable Multi-AZ (unnecessary
   for a demo), node type `cache.t3.micro`
3. **Important**: ElastiCache nodes don't get a public IP by default —
   for a project you'll only run scripts against from your own machine,
   put it in a VPC/subnet you can reach (e.g. via an EC2 bastion in the
   same VPC), or for simplicity, run Redis on a small EC2 instance
   instead (Option B) so you get a normal public IP without VPC
   networking complexity.

### Option B: Redis on a small EC2 instance (simpler networking)

```bash
# Launch a t3.micro Ubuntu 24.04 instance, open port 6379 to your IP only
# (never open Redis to 0.0.0.0/0 — it has no auth by default)
ssh -i your-key.pem ubuntu@<REDIS_SERVER_IP>
sudo apt-get update && sudo apt-get install -y docker.io
sudo usermod -aG docker $USER
newgrp docker
docker run -d --name feast-redis -p 6379:6379 --restart unless-stopped redis:7-alpine
exit
```

Verify it's reachable from your machine:
```bash
redis-cli -h <REDIS_SERVER_IP> ping
# should return: PONG
```

---

## 5. Point Feast at Redis instead of SQLite

Edit `feature_repo/feature_store.yaml`:

```yaml
project: txn_anomaly_detection
registry: data/registry.db
provider: local

online_store:
  type: redis
  connection_string: "<REDIS_SERVER_IP>:6379"

offline_store:
  type: file

entity_key_serialization_version: 3
```

Install the Redis extra for Feast and re-apply:

```bash
pip install 'feast[redis]'
cd feature_repo
feast apply
```

Re-materialize — this now writes into real Redis, not a local file:

```bash
feast materialize 2026-06-01T00:00:00 2026-07-08T00:00:00
```

Verify data actually landed in Redis, independent of Feast's own logs:

```bash
redis-cli -h <REDIS_SERVER_IP> --scan --pattern "*" | head -5
redis-cli -h <REDIS_SERVER_IP> dbsize
```

You should see keys and a non-zero count.

### Re-run the exact test that proves the core claim, now against Redis

```bash
cd ..
pytest tests/test_feast_integration.py -v
```

`test_online_retrieval_returns_values_for_known_entity` and
`test_online_and_offline_agree_for_the_same_entity` are the two that
matter here — they're the same tests that passed against SQLite,
unmodified, now passing against real Redis. That's the "one-line
config change, not a code change" claim, proven rather than asserted.

---

## 6. Tighten the IAM policy (optional but worth doing)

`AmazonS3FullAccess` from Section 2 is broad. Once everything works,
scope it down: IAM → the `txn-pipeline-dvc` user → replace the policy
with a custom one limited to your specific bucket:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["s3:GetObject", "s3:PutObject", "s3:ListBucket", "s3:DeleteObject"],
    "Resource": [
      "arn:aws:s3:::txn-pipeline-dvc-<your-unique-suffix>",
      "arn:aws:s3:::txn-pipeline-dvc-<your-unique-suffix>/*"
    ]
  }]
}
```

Re-run `dvc push`/`dvc pull` afterward to confirm the narrower policy
still works.

---

## 7. The honest path on production-scale data

Full production-scale (millions of rows) isn't something to casually
spin up in a demo — it's genuinely costly and slow. What you *can* do
cheaply is prove the pipeline holds up an order of magnitude past what
this repo shipped with, which is real, checkable evidence rather than
an assumption either way:

```bash
python src/generate_data.py --n-users 2000 --days 90
# ~10x more users, 3x more days ≈ roughly 30x more rows than the shipped dataset
wc -l data/transactions.csv
```

Re-run the full pipeline against this larger dataset (PostgreSQL load,
PySpark feature engineering, Feast materialize, model training) and
time each step:

```bash
time python sql/load_and_benchmark.py
time python -m src.feature_engineering --input data/transactions.csv --output data/features.parquet
time python -m src.train_anomaly_model
```

If PySpark's local-mode job starts taking uncomfortably long at this
size, that's your real signal to move it to actual cluster mode (EMR,
or Spark-on-Kubernetes) — the window-function code itself doesn't
change, only the `.master("local[*]")` line in
`feature_engineering.py` and the deployment target. Document your
actual timing numbers here — "tested at Nx the original scale, took Y
minutes" is a genuinely stronger claim than either "tested at small
scale" or an unverified "this scales to production."

---

## 8. Security notes

- **Never open Redis (port 6379) to 0.0.0.0/0** — it has no
  authentication by default in this setup. Keep it restricted to your
  own IP, or add `requirepass` in a real deployment.
- **Rotate the IAM access keys** if you ever paste them somewhere
  public by accident (a committed `.env` file, a public gist, etc.) —
  AWS IAM → Users → Security credentials → deactivate/delete the old key.
- **S3 bucket should not be public** — `aws s3 mb` creates private
  buckets by default; don't add a public-read bucket policy for this
  use case.

---

## 9. Tearing down (stop billing)

```bash
# Redis (EC2 option)
ssh -i your-key.pem ubuntu@<REDIS_SERVER_IP> "docker stop feast-redis"
# then terminate that EC2 instance from the AWS Console

# S3 — only delete if you're fully done; this deletes your DVC history's data
aws s3 rb s3://txn-pipeline-dvc-<your-unique-suffix> --force

# IAM user, if you want to fully clean up
aws iam delete-access-key --user-name txn-pipeline-dvc --access-key-id <key-id>
aws iam delete-user --user-name txn-pipeline-dvc
```

If you just want to stop the Redis cost but keep S3 (S3 storage for a
dataset this size costs cents/month, reasonable to leave running
indefinitely), only do the Redis teardown step and switch
`feature_store.yaml`'s `online_store` back to `sqlite` locally when
you're not actively demoing the Redis-backed setup.

---

## Quick reference: what to put in your resume / portfolio

Once done, you can honestly upgrade the claim from "local substitute,
documented as such" to:
- "DVC-versioned dataset backed by real AWS S3, with reproducibility
  verified end-to-end including a cache-bypassed pull from S3"
- "Feast online store backed by real Redis, verified with the same
  offline/online consistency tests that passed against the local
  development setup — zero code changes required"
- A specific, real number for how the pipeline performs at N times the
  original scale, from Section 7 — much stronger than an unverified
  scaling claim either direction.
