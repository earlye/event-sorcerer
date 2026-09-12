run:
    cd dev-cluster && tmprocs

run-single:
    cd dev-single && tmprocs

test:
    cargo test --workspace

# Turso conformance claims. Deliberately NOT part of `test` — this suite is
# expected to be red whenever a pinned engine behaviour does not hold, and that
# red must not block the ordinary gate. See
# docs/adr/0003-turso-conformance-crate.md.
#
# Reading the result: `smoke` must always pass. Smoke green with a claim red is a
# healthy known issue and an NQAF ask. Smoke red, or zero tests reported at all,
# is rot in the suite itself — fix that before trusting any claim result.
conformance:
    cargo test --manifest-path turso-conformance/Cargo.toml
