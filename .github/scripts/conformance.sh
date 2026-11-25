#!/usr/bin/env bash
# Runs the turso-conformance suite in CI and reports its two tiers separately.
# See docs/adr/0003-turso-conformance-crate.md.
#
#   conformance.sh smoke   Run `--test smoke`. Exits 1 if smoke fails or if zero
#                          tests passed: that is rot in the suite, and the check
#                          must go red.
#   conformance.sh claims  Run every tests/claim_*.rs target. Each failing claim
#                          gets a ::warning:: annotation and a summary line. Exits
#                          1 if any claim failed or none was found; the workflow
#                          step uses continue-on-error so that the check stays
#                          green.
#
# A failing command in the script itself gets an ::error:: annotation, so that
# it is not mistaken for a red claim behind continue-on-error. The annotation
# goes to stderr, so that a command substitution cannot capture it.
#
# To try the parsing by hand, set CARGO to a stub that prints canned
# `cargo test` output. GITHUB_STEP_SUMMARY defaults to stderr outside of Actions.
set -Eeuo pipefail
trap 'echo "::error title=conformance.sh::the script failed unexpectedly running: $BASH_COMMAND" >&2' ERR

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
manifest="$repo_root/turso-conformance/Cargo.toml"
cargo_cmd="${CARGO:-cargo}"
summary="${GITHUB_STEP_SUMMARY:-/dev/stderr}"
log_dir="$(mktemp -d)"
trap 'rm -rf "$log_dir"' EXIT

# Runs one test target, copying cargo's output to stderr. Sets status, in the
# caller's scope, to cargo's exit code and passed to the number of passing tests.
run_target() {
    local target="$1"
    local log="$log_dir/$target.log"
    status=0
    "$cargo_cmd" test --manifest-path "$manifest" --test "$target" 2>&1 | tee "$log" >&2 || status=$?
    # Sum "N passed" over every `test result:` line that cargo printed.
    passed="$({ grep -oE 'test result: [A-Za-z]+\. [0-9]+ passed' "$log" || true; } \
        | awk '{ sum += $4 } END { print sum + 0 }')"
}

# Sets result, in the caller's scope, to the result text for one target.
# Returns non-zero unless it passed. Call it directly: inside $(...) the
# assignment to result would be lost.
verdict() {
    local status="$1" passed="$2"
    if [[ "$status" -ne 0 ]]; then
        result="failed"
        return 1
    fi
    if [[ "$passed" -eq 0 ]]; then
        result="zero tests passed"
        return 1
    fi
    result="$passed passed"
}

# Each step gets its own GITHUB_STEP_SUMMARY file, so each step writes its own
# table header.
table_header() {
    {
        echo "### turso-conformance $1"
        echo
        echo "| Target | Result |"
        echo "| --- | --- |"
    } >>"$summary"
}

smoke() {
    local status passed result
    run_target smoke
    table_header smoke
    if ! verdict "$status" "$passed"; then
        echo "| \`smoke\` | :x: $result |" >>"$summary"
        echo "::error title=turso-conformance smoke ${result}::No claim result means anything until smoke passes. Check the step log: a fetch or build failure also lands here."
        exit 1
    fi
    echo "| \`smoke\` | :white_check_mark: $result |" >>"$summary"
}

claims() {
    local failed=()
    local file target status passed result
    shopt -s nullglob
    local files=("$repo_root"/turso-conformance/tests/claim_*.rs)
    table_header claims
    if [[ ${#files[@]} -eq 0 ]]; then
        echo "| (none) | :warning: no tests/claim_*.rs targets found |" >>"$summary"
        echo "::warning title=turso-conformance::no tests/claim_*.rs targets found under turso-conformance."
        exit 1
    fi
    for file in "${files[@]}"; do
        target="$(basename "$file" .rs)"
        run_target "$target"
        if verdict "$status" "$passed"; then
            echo "| \`$target\` | :white_check_mark: $result |" >>"$summary"
        else
            echo "| \`$target\` | :warning: $result |" >>"$summary"
            failed+=("$target")
        fi
    done

    if [[ ${#failed[@]} -eq 0 ]]; then
        return 0
    fi
    {
        echo
        echo "Failing claims are usually known gaps in earlye-forks/turso (NQAF asks). Check the step log first: a fetch or build failure also lands here."
        echo
    } >>"$summary"
    for target in "${failed[@]}"; do
        echo "- \`$target\`" >>"$summary"
        echo "::warning title=turso-conformance claim failed::$target did not pass against the pinned turso revision. Usually an NQAF ask; check the step log for a fetch or build failure."
    done
    exit 1
}

case "${1:-}" in
    smoke) smoke ;;
    claims) claims ;;
    *)
        echo "usage: $0 smoke|claims" >&2
        exit 2
        ;;
esac
