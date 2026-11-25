#!/usr/bin/env bash
# Runs the turso-conformance suite in CI and reports its two tiers separately.
# See docs/adr/0003-turso-conformance-crate.md.
#
#   conformance.sh smoke   Run `--test smoke`. Exits non-zero if smoke fails or
#                          if no tests ran: that is rot in the suite, and the
#                          check must go red.
#   conformance.sh claims  Run every tests/claim_*.rs target. Each failing claim
#                          gets a ::warning:: annotation and a summary line. Exits
#                          non-zero if any claim failed; the workflow step uses
#                          continue-on-error so that the check stays green.
#
# CARGO overrides the cargo command, so that the parsing can be exercised with
# canned output. GITHUB_STEP_SUMMARY defaults to stderr outside of Actions.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
manifest="$repo_root/turso-conformance/Cargo.toml"
cargo_cmd="${CARGO:-cargo}"
summary="${GITHUB_STEP_SUMMARY:-/dev/stderr}"
log_dir="$(mktemp -d)"
trap 'rm -rf "$log_dir"' EXIT

# Runs one test target, echoing its output. Prints "<status> <passed>" on the
# last line of stdout, where status is the cargo exit code.
run_target() {
    local target="$1"
    local log="$log_dir/$target.log"
    local status=0
    "$cargo_cmd" test --manifest-path "$manifest" --test "$target" 2>&1 | tee "$log" >&2 || status=$?
    # Sum "N passed" over every `test result:` line that cargo printed.
    local passed
    passed="$({ grep -oE 'test result: [A-Za-z]+\. [0-9]+ passed' "$log" || true; } \
        | awk '{ sum += $4 } END { print sum + 0 }')"
    echo "$status $passed"
}

smoke() {
    local status passed
    read -r status passed < <(run_target smoke)

    {
        echo "## turso-conformance"
        echo
        echo "| Tier | Target | Result |"
        echo "| --- | --- | --- |"
    } >>"$summary"

    if [[ "$status" -ne 0 ]]; then
        echo "| smoke | \`smoke\` | :x: failed |" >>"$summary"
        echo "::error::turso-conformance smoke failed. The suite itself is broken, so no claim result means anything until smoke is fixed."
        return 1
    fi
    if [[ "$passed" -eq 0 ]]; then
        echo "| smoke | \`smoke\` | :x: zero tests ran |" >>"$summary"
        echo "::error::turso-conformance smoke reported zero passing tests. The suite itself is broken, so no claim result means anything until smoke is fixed."
        return 1
    fi
    echo "| smoke | \`smoke\` | :white_check_mark: $passed passed |" >>"$summary"
}

claims() {
    local failed=()
    local file target status passed
    shopt -s nullglob
    for file in "$repo_root"/turso-conformance/tests/claim_*.rs; do
        target="$(basename "$file" .rs)"
        read -r status passed < <(run_target "$target")
        if [[ "$status" -ne 0 ]]; then
            echo "| claim | \`$target\` | :warning: failed |" >>"$summary"
            failed+=("$target")
        elif [[ "$passed" -eq 0 ]]; then
            echo "| claim | \`$target\` | :warning: zero tests ran |" >>"$summary"
            failed+=("$target")
        else
            echo "| claim | \`$target\` | :white_check_mark: $passed passed |" >>"$summary"
        fi
    done

    if [[ ${#failed[@]} -eq 0 ]]; then
        return 0
    fi
    {
        echo
        echo "Failing claims are known gaps in earlye-forks/turso (NQAF asks), not a broken suite:"
        echo
    } >>"$summary"
    for target in "${failed[@]}"; do
        echo "- \`$target\`" >>"$summary"
        echo "::warning title=turso-conformance claim failed::$target does not hold against the pinned turso revision. This is an NQAF ask, not a broken suite."
    done
    return 1
}

case "${1:-}" in
    smoke) smoke ;;
    claims) claims ;;
    *)
        echo "usage: $0 smoke|claims" >&2
        exit 2
        ;;
esac
