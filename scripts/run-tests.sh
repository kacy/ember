#!/usr/bin/env bash
# Run every Ember unit and integration test module under PITH_QUARANTINE=1.
set -euo pipefail

PITH_BIN="${PITH_BIN:-$(command -v pith || echo "$HOME/.pith/bin/pith")}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC_DIR="${REPO_ROOT}/src"

passed=0
failed=0
modules=0

for f in "$SRC_DIR"/*.pith; do
    if ! grep -q '^test "' "$f"; then
        continue
    fi
    modules=$((modules + 1))
    out="$(PITH_QUARANTINE=1 "$PITH_BIN" test --json "$f" 2>&1)" || {
        echo "FAIL $(basename "$f")"
        echo "$out"
        failed=$((failed + 1))
        continue
    }
    summary="$(printf '%s\n' "$out" | grep '"type":"summary"' | tail -n 1)"
    p_cnt="$(printf '%s' "$summary" | sed -n 's/.*"passed":\([0-9]*\).*/\1/p')"
    f_cnt="$(printf '%s' "$summary" | sed -n 's/.*"failed":\([0-9]*\).*/\1/p')"
    passed=$((passed + ${p_cnt:-0}))
    failed=$((failed + ${f_cnt:-0}))
    echo "OK   $(basename "$f"): ${p_cnt:-0} passed"
done

echo ""
echo "Total: $passed passed, $failed failed across $modules test modules (PITH_QUARANTINE=1)"
[ "$failed" -eq 0 ]
