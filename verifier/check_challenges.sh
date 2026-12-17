#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CHALLENGES=(
    "challenge_01_fencing_token_ack"
    "challenge_02_idempotency_dlq_recovery"
)

for ch in "${CHALLENGES[@]}"; do
    echo "=== Verifying $ch ==="
    CH_DIR="$REPO_ROOT/challenges/$ch"
    TMP_DIR="$(mktemp -d)"
    trap 'rm -rf "$TMP_DIR"' EXIT

    cp -r "$REPO_ROOT/." "$TMP_DIR/work"
    rm -rf "$TMP_DIR/work/target"
    cd "$TMP_DIR/work"

    git apply "$CH_DIR/buggy.patch"
    git apply "$CH_DIR/tests.patch"

    if cargo test --offline --locked >/dev/null 2>&1; then
        echo "[FAIL] $ch: expected buggy.patch + tests.patch to FAIL, but it passed!"
        exit 1
    fi
    echo "  [OK] buggy + tests failed as expected"

    git apply "$CH_DIR/solution.patch"
    cargo test --offline --locked
    cargo test --offline --locked
    echo "  [OK] solution.patch passed deterministically across repeated offline runs"

    rm -rf "$TMP_DIR"
    trap - EXIT
done

echo "[PASS] All leasequeue challenges verified."
