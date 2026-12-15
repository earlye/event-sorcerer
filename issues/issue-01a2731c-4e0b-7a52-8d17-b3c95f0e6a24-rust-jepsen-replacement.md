# Spin off a Rust replacement for Jepsen

## Context

Status: not started. Blocked on the Jepsen issue
(`resolved-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation`)
producing a working baseline.

The Jepsen issue adopts real Jepsen first, accepting a JVM and a
container-runtime dependency. This issue tracks replacing it later with
a Rust-native harness, so that safety checks run without Clojure.

The harness would consist of:

- real `api` processes, driven by concurrent clients;
- a fault injector: the existing fault-injecting TCP proxy plus process
  kill and restart;
- a history recorder;
- checkers for durability of acknowledged publishes, per-topic order,
  and `es-id` idempotency;
- optionally Elle, through its standalone CLI.

Alternatives considered:

- turmoil and madsim: both need the node to run on a simulated runtime,
  which the real `api` binary does not.
- stateright: it checks a hand-written model, not the real code.

## Relevant files

- `issues/resolved/resolved-01a19a28-8f31-752a-b834-54b3bf0f98a7-jepsen-safety-validation.md`
  — the Jepsen issue whose baseline this one depends on.
- `api/tests/cluster.rs` and `event-sorcerer-sdk/src/network.rs` — the
  existing fault-injecting TCP proxy.
- `api/src/routes/events.rs` — the publish API.
