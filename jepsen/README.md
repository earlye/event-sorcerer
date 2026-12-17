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
- pause a random node or the leader with SIGSTOP, then resume it;
- skew the wall clock of one node, a majority or all nodes, then reset it.
  Each operation picks one kind of skew for all of its target nodes: a jump
  forward or backward (5 seconds to 1 day) or a drift (a clock running at 0.5,
  2 or 10 times real speed). Each target node draws its own size or rate.

**Clock fault.** `jepsen.nemesis.time` sets a node's clock with
`clock_settime`. That does not work here, because the node containers share the
host kernel's wall clock: setting it in one container would skew every node and
the control container at once. Linux time namespaces only offset the monotonic
and boot clocks. So the node image installs Debian's `faketime`, and the `api`
process starts with `LD_PRELOAD` set to libfaketime. The environment also has
`FAKETIME_TIMESTAMP_FILE=/opt/es/faketime.rc`, which libfaketime re-reads on
every call because of `FAKETIME_NO_CACHE=1`. The nemesis changes the clock by
rewriting that file (`+3600`, `-60`, `+0 x2`, and `+0 x1` to reset), so the
process does not restart. `FAKETIME_DONT_FAKE_MONOTONIC=1` leaves the monotonic
clock real: election timeouts keep working, and the fault is that nodes
disagree about the time of day. The final heal resets every clock before the
settle period and the final reads.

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

These claims are checked while clocks jump and drift too: wall-clock skew must
not lose an acknowledged write or change the order on any node. The cluster must
also elect a leader and answer every final read after the skew stops. A node
that cannot answer makes the verdict `UNKNOWN`.

It makes no claim about reads during faults, writes that bypass consensus or
membership changes. The workload sets no TTLs and no ISO-8601 durations, so the
claims that TTL expiry is identical on every node under skew, and that durations
are parsed the same way on every node, are not checked. They remain open.
See the follow-up issues below.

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

The workflow has run on GitHub-hosted x86_64 runners. Its runs with a
deliberate bug (below) each completed the whole recipe there.

## How to read the results

Each run writes a directory under `jepsen/store/`, and `jepsen/store/latest`
points to the newest one. In it:

- `jepsen.log` is the full log of the run.
- `results.edn` holds the checker's verdict. The `:event-sorcerer` entry
  reports, for each topic, the number of entries each node stores, the number
  of acknowledged writes, and the ids that were lost, duplicated, unexpected,
  or in a different place on a node. A topic's `:valid?` is false if any of
  those lists is not empty.
- `history.edn` is every operation, including the nemesis operations, in
  order. Writes that ended with `:type :info` timed out with their outcome
  unknown; the test allows such an event to be present or absent.
- `n1/api.log`, `n2/api.log` and `n3/api.log` are each node's server log.
- `latency-raw.png`, `rate.png` and the other plots show the faults as shaded
  bands.

A verdict of `UNKNOWN` means one of three things: some node never answered its
final read, no write was acknowledged, or too many writes failed or were
indeterminate. In the last case the checks covered only a small share of the
writes.

The limit is `--max-unacknowledged-share` (default 0.75). It is compared with
the share of completed writes that ended as `:fail` or `:info`, and a value of 1
turns the check off. `results.edn` reports `:writes-acknowledged`,
`:writes-failed`, `:writes-indeterminate`, `:unacknowledged-share` and
`:too-many-unacknowledged-writes?`. The 0.75 default has not been compared with
real runs, so it may need adjusting.

Write each failure up as its own issue, with the store directory for that run.

## Validation of the checks

Each check has been shown to report a verdict on a deliberate bug. The four
read-path bugs each ran on a scratch branch with one small bug, dispatched with
`time_limit=300` on GitHub-hosted `ubuntu-latest` runners, and the scratch
branches were deleted afterwards. The lost-write bug came from the push-triggered
run on PR #79's branch, with a 600 second limit and the same kind of runner. That
push trigger is gone, so repeating that run means dispatching a branch that
carries the bug, or opening a pull request that carries it.

| Class | Injected bug | Verdict | Run |
| --- | --- | --- | --- |
| Lost acknowledged writes | Every 20th publish was acknowledged as applied without being proposed (`node.rs`, PR #79). | FAIL, exit 1 | https://github.com/earlye/event-sorcerer/actions/runs/49722332700 |
| Duplicate id | `GET /topics/v1/:group/:topic` listed the first entry twice, on every node (`api/src/routes/topics.rs`). | FAIL, exit 1 | https://github.com/earlye/event-sorcerer/actions/runs/49891594618 |
| Order divergence | Node `n2` served each topic in reverse order. | FAIL, exit 1 | https://github.com/earlye/event-sorcerer/actions/runs/49891601426 |
| Unexpected entry | Node `n3` appended a copy of its last entry, with its id replaced by one that no client published. | FAIL, exit 1 | https://github.com/earlye/event-sorcerer/actions/runs/49891608115 |
| Node without a final read | Node `n3` answered every topic read with a 500. | UNKNOWN, exit 2 | https://github.com/earlye/event-sorcerer/actions/runs/49891614279 |

Which checks caught each bug, from `results.edn`:

- **Lost acknowledged writes.** `:lost` was non-empty on all three topics.
  Top-level `:valid?` was false.
- **Duplicate id.** `:duplicated` named one id per topic on all three nodes.
  `:lost`, `:unexpected` and `:differs-from-first-node` were empty, because
  every node repeated the same id. Each topic and the top-level `:valid?` were
  false.
- **Order divergence.** `:differs-from-first-node` named `n2` at index 0 on all
  three topics. The other lists were empty, and each topic had the same number
  of entries on every node. Top-level `:valid?` was false.
- **Unexpected entry.** `:unexpected` named the fabricated id on `n3` for all
  three topics. `:differs-from-first-node` also named `n3`, at the index past
  the end of the other nodes' topics. Top-level `:valid?` was false.
- **Node without a final read.** `:nodes-without-final-read` was `["n3"]` and
  every topic was valid on `n1` and `n2`, so top-level `:valid?` was
  `:unknown`. The recipe printed `UNKNOWN` and exited with 2.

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

- Local runs lasted 30 and 120 seconds (aarch64), and the CI validation runs
  lasted 300 seconds. Rare interleavings in longer runs are untested. Try a
  longer run, such as `just jepsen 600`, before relying on the verdict.
- An exit code of 1 from `lein run` can also mean a load error before the test
  starts. `just jepsen` only reports `FAIL` when a fresh `results.edn` exists.
  The FAIL and UNKNOWN paths have been seen only with the deliberate bugs listed
  in "Validation of the checks", not from a bug the project introduced itself.
- Four of the five deliberate bugs are in the topic read path, and the
  lost-write bug is in the publish path. All five test the checker, not the
  cluster's handling of retries. The duplicate id bug is injected at the read
  path because the primary key on `es_events.id` makes a stored duplicate
  impossible. The runs prove that the checker reports a repeated id. They do
  not prove that the cluster ignores a retried es-id.
- The clock fault has not been run. Unchecked: that the libfaketime path link
  resolves on both architectures, and that the `api` binary's clock reads reach
  libfaketime. Look for `clock` bands in the plots and for skewed timestamps in
  `n*/api.log`.
- TTL expiry and ISO-8601 durations under skew (see above).

The pinned Jepsen version is in `project.clj`.

## Follow-up work

These are tracked as issues under `issues/`:

- `jepsen-membership-changes`
- `jepsen-large-payloads`
- `jepsen-checkpoint-catch-up`
- `jepsen-bypass-optional-consensus-writes`
- `jepsen-read-linearizability-during-faults`
- `jepsen-five-node-cluster`
- `jepsen-ci-workflow`
- `rust-jepsen-replacement`
