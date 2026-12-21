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

# Tests the date arithmetic that decides whether a scheduled Jepsen run is
# skipped, against a fixed clock. See .github/workflows/jepsen.yml.
commits-in-window-selftest:
    .github/scripts/commits-in-window-selftest.sh

# Jepsen safety test: builds the images (including the Linux `api` binary), brings up
# a three- or five-node Docker Compose cluster (`node_count`), runs the test, and prints PASS or
# FAIL. `time_limit` is the number of seconds of load and faults; `faults` is a comma-separated
# list (see jepsen/README.md). The first run compiles the whole Rust workspace
# inside Docker and takes a while. Results land in jepsen/store/latest. The cluster is left
# running for inspection and for a quicker next run; `just jepsen-down` removes it. Needs Docker
# with Compose. See jepsen/README.md.
#
# `membership` is `on` or `off` (the default). `on` also changes the cluster membership while
# the faults run and checks the metrics; it needs `node_count` 5, where n1 to n3 are voters and
# n4 and n5 are spares that join through add-learner. Example: `just jepsen 300 5 partition,kill,pause on`.
#
# `scenario` is the fifth argument: safety (the default), checkpoint-lag, checkpoint-wipe or
# chain-purge. The checkpoint scenarios need a `time_limit` of at least 60, ignore `faults`, and
# cannot be combined with `membership` on. chain-purge (purges with events.evict_immediately under
# faults) needs a `time_limit` of at least 120, uses only the kill, pause and partition faults,
# and cannot be combined with `membership` on either.
# Example: `just jepsen 120 3 partition off checkpoint-wipe`.
jepsen time_limit="120" node_count="3" faults="partition,kill,pause,clock" membership="off" scenario="safety":
    #!/usr/bin/env bash
    set -uo pipefail
    compose="docker compose -f jepsen/docker-compose.yml"
    membership_flag=""
    case {{membership}} in
        on) membership_flag="--membership"
            if [ {{scenario}} != safety ]; then
                echo "jepsen: membership on cannot be combined with scenario {{scenario}}" >&2; exit 3
            fi
            if [ {{node_count}} != 5 ]; then
                echo "jepsen: membership on needs node_count 5 (three voters and two spares)" >&2; exit 3
            fi ;;
        off) ;;
        *) echo "jepsen: membership must be on or off" >&2; exit 3 ;;
    esac
    case {{node_count}} in
        3) nodes="n1 n2 n3" ;;
        5) nodes="n1 n2 n3 n4 n5"; compose="$compose --profile five" ;;
        *) echo "jepsen: node_count must be 3 or 5" >&2; exit 3 ;;
    esac
    mkdir -p jepsen/store
    $compose up -d --build --wait || { echo "jepsen: could not start the cluster" >&2; exit 3; }
    # Jepsen's SSH library tries an ssh-agent before a password, and that needs a JNA native
    # library that does not exist for aarch64. A private key skips the agent, so give the control
    # container a key and authorize it on the nodes.
    pub=$($compose exec -T control sh -c \
        'test -f /root/.ssh/id_ed25519 || ssh-keygen -q -t ed25519 -N "" -f /root/.ssh/id_ed25519; cat /root/.ssh/id_ed25519.pub') \
        || { echo "jepsen: could not create the ssh key" >&2; exit 3; }
    for n in $nodes; do
        $compose exec -T "$n" sh -c "mkdir -p /root/.ssh && touch /root/.ssh/authorized_keys && (grep -qF '$pub' /root/.ssh/authorized_keys || echo '$pub' >> /root/.ssh/authorized_keys)" \
            || { echo "jepsen: could not authorize the ssh key on $n" >&2; exit 3; }
    done
    marker=$(mktemp)
    $compose exec -T control lein run test \
        --ssh-private-key /root/.ssh/id_ed25519 \
        --node-count {{node_count}} \
        --faults {{faults}} \
        $membership_flag \
        --username root --password root \
        --concurrency $(({{node_count}} * 2)) \
        --time-limit {{time_limit}} \
        --scenario {{scenario}}
    status=$?
    # lein also exits 1 for a load error before the test starts, so look for fresh results.
    if [ $status -eq 1 ] && ! [ jepsen/store/latest/results.edn -nt "$marker" ]; then
        status=255
    fi
    rm -f "$marker"
    case $status in
        0) echo "jepsen: PASS. Results: jepsen/store/latest" ;;
        1) echo "jepsen: FAIL. A check found a violation. Results: jepsen/store/latest" ;;
        2) echo "jepsen: UNKNOWN. A check could not decide: a node had no final read, no write was acknowledged, too many writes failed or were indeterminate (see --max-unacknowledged-share), no partition heal could be assessed for progress, or a membership check had nothing to examine (see :membership in results.edn). Results: jepsen/store/latest" ;;
        *) echo "jepsen: the test crashed (exit $status). Look at its output above and at jepsen/store/latest" ;;
    esac
    exit $status

# Stops and removes the Jepsen cluster that `just jepsen` leaves running. Keeps jepsen/store.
jepsen-down:
    docker compose -f jepsen/docker-compose.yml --profile five down --volumes
