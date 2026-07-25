#!/usr/bin/env bash
# Demonstrates DVC's data-versioning workflow end-to-end, including a
# real byte-for-byte reproducibility check — not just a walkthrough of
# commands, but an actual assertion that fails loudly if DVC didn't
# restore the exact original file.
#
# Requires: git history with the commits this project's README
# describes (the two `dvc add` + git commit steps for v1 and v2 of
# data/transactions.csv). If you're replaying this on a fresh clone,
# the commit hashes will differ from what's printed here — use
# `git log --oneline -- data/transactions.csv.dvc` to find yours.
set -euo pipefail
cd "$(dirname "$0")"

echo "=== DVC remote config (local directory — see README for why S3 isn't used here) ==="
cat .dvc/config
echo ""

echo "=== Git history for the tracked dataset ==="
git log --oneline -- data/transactions.csv.dvc
echo ""

V1_COMMIT=$(git log --oneline -- data/transactions.csv.dvc | tail -1 | cut -d' ' -f1)
LATEST_COMMIT=$(git log --oneline -- data/transactions.csv.dvc | head -1 | cut -d' ' -f1)

echo "=== Current (latest) dataset state ==="
CURRENT_HASH=$(md5sum data/transactions.csv | cut -d' ' -f1)
CURRENT_ROWS=$(wc -l < data/transactions.csv)
echo "hash: $CURRENT_HASH, rows: $CURRENT_ROWS"
echo ""

echo "=== Rolling back to the original (v1) commit: $V1_COMMIT ==="
git checkout "$V1_COMMIT" -- data/transactions.csv.dvc
dvc checkout data/transactions.csv.dvc
V1_RESTORED_HASH=$(md5sum data/transactions.csv | cut -d' ' -f1)
V1_RESTORED_ROWS=$(wc -l < data/transactions.csv)
echo "restored hash: $V1_RESTORED_HASH, rows: $V1_RESTORED_ROWS"
V1_EXPECTED_HASH=$(grep "md5:" data/transactions.csv.dvc | awk '{print $3}')

echo ""
if [ "$V1_RESTORED_HASH" = "$V1_EXPECTED_HASH" ]; then
    echo "REPRODUCIBILITY CHECK: PASS"
    echo "  Restored file's MD5 ($V1_RESTORED_HASH) exactly matches"
    echo "  the hash DVC recorded at commit time ($V1_EXPECTED_HASH)."
else
    echo "REPRODUCIBILITY CHECK: FAIL"
    echo "  Expected $V1_EXPECTED_HASH, got $V1_RESTORED_HASH"
    exit 1
fi

echo ""
echo "=== Restoring latest ($LATEST_COMMIT) so the working tree is left current ==="
git checkout "$LATEST_COMMIT" -- data/transactions.csv.dvc
dvc checkout data/transactions.csv.dvc
echo "restored hash: $(md5sum data/transactions.csv | cut -d' ' -f1)"
