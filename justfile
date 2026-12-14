run:
    cd dev-cluster && tmprocs

run-single:
    cd dev-single && tmprocs

test:
    cargo test --workspace

# Baseline throughput of projection writes on an in-process three-member
# cluster, under `consensus: required` and `consensus: bypass`. Prints writes
# per second and p50/p99 latency per mode. The test is #[ignore]d, so `test`
# does not run it. ES_BENCH_WRITERS (default 16) sets the number of concurrent
# writers, and ES_BENCH_DURATION (an ISO 8601 duration, default PT10S) sets how long each mode runs.
bench:
    cargo test --release -p event-sorcerer-sdk --test projection_write_bench -- --ignored --nocapture

# Turso conformance claims. Deliberately NOT part of `test` — this suite is
# expected to be red whenever a pinned engine behaviour does not hold, and that
# red must not block the ordinary gate. See
# docs/adr/0003-turso-conformance-crate.md.
#
# Reading the result: `smoke` must always pass. Smoke green with a claim red is a
# healthy known issue and an NQAF ask. Smoke red, or zero tests reported at all,
# is rot in the suite itself — fix that before trusting any claim result.
#
# CI runs the `smoke` and `claim_*` targets as the non-blocking `conformance`
# job, through .github/scripts/conformance.sh. standards.md describes how that
# check reports each tier.
conformance:
    cargo test --manifest-path turso-conformance/Cargo.toml

# The turso_core revision in turso-conformance/Cargo.lock must equal the one in
# the workspace Cargo.lock, or the conformance suite attests a revision that the
# product does not use. This reads both lockfiles and compiles nothing. The
# `smoke` test makes the same check when you run `just conformance`.
check-turso-pin:
    #!/usr/bin/env bash
    set -euo pipefail
    rev() {
        awk '
            $0 == "[[package]]" { in_turso = 0 }
            $0 == "name = \"turso_core\"" { in_turso = 1 }
            in_turso && /^source = "git\+.*#/ { gsub(/"/, ""); sub(/.*#/, ""); print; exit }
        ' "$1"
    }
    workspace="$(rev Cargo.lock)"
    conformance="$(rev turso-conformance/Cargo.lock)"
    if [[ -z "$workspace" || -z "$conformance" ]]; then
        echo "check-turso-pin: no turso_core git revision found (workspace: '${workspace}', turso-conformance: '${conformance}')" >&2
        exit 1
    fi
    if [[ "$workspace" != "$conformance" ]]; then
        echo "check-turso-pin: turso revision drift." >&2
        echo "  Cargo.lock:                   $workspace" >&2
        echo "  turso-conformance/Cargo.lock: $conformance" >&2
        echo "Re-resolve turso-conformance/Cargo.lock so that it matches the workspace, e.g." >&2
        echo "  cargo update --manifest-path turso-conformance/Cargo.toml -p turso_core --precise $workspace" >&2
        exit 1
    fi
    echo "check-turso-pin: turso_core is at $workspace in both lockfiles."

# Cross-document citations must use anchors or sha-pinned line numbers, as
# standards.md's "Cross-document citations" section describes. This reads the
# markdown and Rust comments and compiles nothing. It checks that each cited sha
# exists, so it needs the full git history, not a shallow clone.
check-citations:
    .github/scripts/check-citations.sh

# Runs check-citations against fixtures in a temporary git repository and
# compares its output with an exact expected list. It shows that each rule
# still fails when it should, on this machine's awk.
check-citations-selftest:
    .github/scripts/check-citations-selftest.sh
