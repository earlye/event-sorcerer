# Jepsen safety test

This directory holds a [Jepsen](https://github.com/jepsen-io/jepsen) test for
Event Sorcerer. It runs a real three-node cluster in Docker, injects faults
while clients publish events, and then checks what the nodes stored.

The test is a first version. It runs on a laptop, and on demand in CI (see below).
Its design and the decisions behind it are in the Grill Log of the issue
`jepsen-safety-validation` under `issues/`.

## What it tests

The cluster has three nodes, `n1` to `n3`, and one group. Each node runs the
Linux `api` binary, started with the flags that `dev-cluster/tmprocs.yml` uses,
adapted to container hostnames. `n1` also has `--bootstrap-group`, so it
creates the group from `resources/bootstrap.bundle` once its peers answer.

**Workload.** Concurrent clients append events to three topics with
`POST /events/v1/:group`. Each client starts at the node that Jepsen assigns
it, and moves to another node when a node answers 503 (not the leader) or
fails. If an attempt times out,
the client sends the event again with the same `es-id`.

**Faults.** The nemesis alternates faults with heal periods:

- kill a random node, then restart it;
- kill the leader, then restart it;
- partition the leader from the other two nodes, then heal the partition;
- pause a random node or the leader with SIGSTOP, then resume it.

**Reads during faults.** About a quarter as often as writes, a client reads
every topic from its own node, with one attempt and a short timeout.

**Checks.** After the last fault is healed and the cluster has had time to
settle, every client reads every topic from its own node. The checker then
requires, for each topic:

1. Every acknowledged publish appears on every node.
2. The topic reads as the same sequence of ids on every node.
3. No id appears twice, so an event that a client retried left exactly one
   entry.

An id that a node returns but that no client tried to publish is also a
failure. The read API shows no log indexes, so "gap-free" means that no node
lacks an entry that the others hold or that a client was told was committed.

## Claims it checks

These come from `vision.md`:

- An acknowledged publish survives a leader crash or partition, as long as only
  a minority of nodes fail.
- Per-topic order is the RAFT log order: it is gap-free and identical across
  nodes.
- Publishing with the same `es-id` again is idempotent.

It makes no claim about writes that bypass consensus, membership changes or
clock behaviour. See the follow-up issues below.

## What it claims about reads during faults

The test reads every topic during the run, including while a node is killed,
paused or partitioned, and records which node served each read. These are
*local reads* (ADR 0030): a node answers from its own applied state, so a read
may be stale. The test checks only these two promises, for writes through
consensus:

1. **No read shows data that is later lost.** Every id that a read returned
   was attempted by some write, and appears in the converged state of the final
   reads. A write that no client saw acknowledged may be observed, provided it
   survives.
2. **No client sees data go backward.** For one client process reading one
   topic from one node, a later read contains every id that an earlier read
   showed. The check is per (process, node, topic). It does not compare reads
   that different nodes served, because a lagging node may legitimately show
   an older state than the node that a client used before.

A read that fails is ignored. If no read during the run succeeds, the result is
unknown, not a pass, because the two checks above then examined nothing.

It does **not** check linearizability, and uses neither Elle nor Knossos. No
read path promises it (a local read can miss an acknowledged write), so a check
for it would assert a claim that the product does not make. A check that
asserts more than the two promises and fails is a test bug. A failure of
either promise is a product bug. Stronger reads are planned as the
`es-read-mode` header, and a later issue will check the `linear-*` modes.

## How to run it

Prerequisite: Docker with the Compose plugin. Podman is untested.

```sh
just jepsen          # 120 seconds of load and faults
just jepsen 30       # a shorter run
just jepsen-down     # remove the containers when you are finished
```

`just jepsen` builds three images from `Dockerfile`: a builder that compiles
the Linux `api` binary, a node image, and a control image that holds
OpenJDK, Leiningen, this project and the binary. It then starts the cluster,
runs the test in the control container, and prints `PASS`, `FAIL` or `UNKNOWN`.
The first run compiles the entire Rust workspace inside Docker, which takes a
long time. Later runs reuse Docker's build cache.

The cluster stays up after a run, so that you can inspect it and run again
quickly. The node containers are privileged and use the root password `root`.
They publish no ports, but run `just jepsen-down` when you are finished.

The test accepts more options. To change them, run the test directly:

```sh
docker compose -f jepsen/docker-compose.yml exec control lein run test --help
```

The options that this project adds are `--nemesis-interval`, `--rate` and
`--settle-time`.

## Running it from CI

The workflow `.github/workflows/jepsen.yml` runs the same recipe on demand and on pull requests. It
is not part of `ci.yml` and is not a required check. Its inputs are
`time_limit` (seconds, default 600), `runner_group` (empty means GitHub-hosted
runners) and `runner_labels` (a JSON array, default `["ubuntu-latest"]`; the expression
language cannot split a comma-separated string). It uploads `jepsen/store` as the `jepsen-store` artifact for
14 days and writes the verdict to the job summary.

```sh
gh workflow run jepsen.yml -f time_limit=600
gh workflow run jepsen.yml -f runner_group=my-group -f 'runner_labels=["self-hosted","x64"]'
```

The workflow also runs on every push to a pull request, with the default
600 second limit. A newer push to the same PR cancels the run in progress.
It is still not a required check.

Anonymous Docker Hub pulls from a shared GitHub runner can fail with HTTP 429.
When the repo secrets `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` are set, the
workflow logs in before it builds. Use a token with read-only access to public
repositories. Without the secrets, such as on a fork PR, it pulls anonymously.

Any nonzero exit code of `just jepsen` fails the job, including `UNKNOWN`.

The first run on an x86_64 runner is untested, because every local run so far
was on aarch64.

## How to read the results

Each run writes a directory under `jepsen/store/`, and `jepsen/store/latest`
points to the newest one. In it:

- `jepsen.log` is the full log of the run.
- `results.edn` holds the checker's verdict. The `:event-sorcerer` entry
  reports, for each topic, the number of entries each node stores, the number
  of acknowledged writes, and the ids that were lost, duplicated, unexpected,
  or in a different place on a node. A topic's `:valid?` is false if any of
  those lists is not empty. `:reads-during-run` counts the ok and failed reads
  during the run. `:reads-not-lost` lists the ids that a read showed and the
  final state lacks (`:lost`) or that no write attempted (`:unexpected`).
  `:monotonic-reads` lists each `:violations` entry with its process, node,
  topic and read number.
- `history.edn` is every operation, including the nemesis operations, in
  order. Writes that ended with `:type :info` timed out with their outcome
  unknown; the test allows such an event to be present or absent.
- `n1/api.log`, `n2/api.log` and `n3/api.log` are each node's server log.
- `latency-raw.png`, `rate.png` and the other plots show the faults as shaded
  bands.

A verdict of `UNKNOWN` means that some node never answered its final read, or
that no write was acknowledged, or that no read during the run succeeded, so
the checker had nothing to compare. Write
each failure up as its own issue, with the store directory for that run.

## Known risks

The test has run end to end in Docker on Apple silicon (aarch64). A 30 second
run and a 120 second run each reported PASS, with partitions, kills and pauses
applied. Those runs verified the nemesis options (`:partition`, `:kill` and
`:pause` with `:targets`, including `:primaries`), the `:plot` entry, the
`start-daemon!` option keys, and Debian's `leiningen` and OpenSSH 9.2 sshd with
Jepsen's SSH library. In the 120 second run, retried writes after a 503 or a
connection failure were all accounted for, with none lost or duplicated.

Things that the runs found and that you may meet again:

- Jepsen 0.3.5 needs Java 21, because `core.rrb-vector` uses
  `java.util.SequencedCollection`. The control image is Debian trixie with
  OpenJDK 21.
- Jepsen tries an ssh-agent before a password. That needs a JNA native library
  that does not exist for aarch64, so `just jepsen` creates a key in the control
  container, authorizes it on the nodes and passes `--ssh-private-key`.
- `nemesis-package` always composes the file-corruption nemesis, which downloads
  an x86_64 `bitflip` binary with `wget`. The test composes the partition and db
  packages itself instead.
- A `:primaries` target does nothing when no node reports itself leader, for
  example right after a leader kill. Partitions also target `:one` and
  `:majority` for that reason.
- A PASS is only meaningful if writes were acknowledged. Check
  `writes-acknowledged` in `results.edn` and the nemesis lines in `history.txt`.
  An earlier run passed with 39 of 481 writes acknowledged because of a client
  bug.

Still unverified:

- Only runs of 30 and 120 seconds have been done, so rare interleavings are
  untested. Try a longer run, such as `just jepsen 600`, before relying on the
  verdict.
- An exit code of 1 from `lein run` can also mean a load error before the test
  starts. `just jepsen` only reports `FAIL` when a fresh `results.edn` exists.
  Neither the FAIL path nor the UNKNOWN path has been seen.
- Runs on x86_64 hosts and in CI.

The pinned Jepsen version is in `project.clj`.

## Follow-up work

These are tracked as issues under `issues/`:

- `jepsen-clock-skew-nemesis`
- `jepsen-membership-changes`
- `jepsen-large-payloads`
- `jepsen-checkpoint-catch-up`
- `jepsen-bypass-optional-consensus-writes`
- `jepsen-five-node-cluster`
- `jepsen-ci-workflow`
- `rust-jepsen-replacement`
