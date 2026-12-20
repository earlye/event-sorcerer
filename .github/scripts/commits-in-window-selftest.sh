#!/usr/bin/env bash
# Self-test for commits-in-window.sh, against a fixed clock. The workflow
# jepsen.yml depends on this arithmetic to decide whether to skip a scheduled run.
set -euo pipefail
export LC_ALL=C

script="$(cd "$(dirname "$0")" && pwd)/commits-in-window.sh"
failures=0

# expect_out DESCRIPTION EXPECTED ARGS...
expect_out() {
    local desc="$1" expected="$2" actual
    shift 2
    actual="$("$script" "$@")"
    if [[ "$actual" != "$expected" ]]; then
        echo "FAIL: $desc: expected '$expected', got '$actual'" >&2
        failures=$((failures + 1))
    fi
}

# expect_usage_error DESCRIPTION ARGS...: the exit status must be 2.
expect_usage_error() {
    local desc="$1" status=0
    shift
    "$script" "$@" >/dev/null 2>&1 || status=$?
    if [[ "$status" -ne 2 ]]; then
        echo "FAIL: $desc: expected exit 2, got $status" >&2
        failures=$((failures + 1))
    fi
}

# 1766188800 is 2025-12-20T00:00:00Z.
expect_out "48 h window, 60 min tolerance" "2025-12-17T23:00:00Z" 48 60 1766188800
expect_out "no tolerance" "2025-12-18T00:00:00Z" 48 0 1766188800
# 1767225600 is 2026-01-01T00:00:00Z, and 1764547200 is 2025-12-01T00:00:00Z.
expect_out "crosses a year boundary" "2025-12-31T23:00:00Z" 1 0 1767225600
expect_out "crosses a month boundary" "2025-11-29T23:30:00Z" 24 30 1764547200
expect_usage_error "missing argument" 48
expect_usage_error "non-numeric window" abc 60
expect_usage_error "negative tolerance" 48 -5
expect_usage_error "too many arguments" 48 60 1766188800 extra

if [[ "$failures" -ne 0 ]]; then
    echo "commits-in-window-selftest: $failures failure(s)" >&2
    exit 1
fi
echo "commits-in-window-selftest: ok"
