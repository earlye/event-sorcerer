# Jepsen safety test

This directory holds a [Jepsen](https://github.com/jepsen-io/jepsen) test for
Event Sorcerer. It runs a real three- or five-node cluster in Docker, injects faults
while clients publish events, and then checks what the nodes stored.

The test is a first version. It runs on a laptop, and on demand in CI (see below).
Its design and the decisions behind it are in the Grill Log of the issue
`jepsen-safety-validation` under `issues/`.

## What it tests

The cluster has three nodes, `n1` to `n3`, or five with `n1` to `n5` (see "Five nodes"), and one group. Each node runs the
Linux `api` binary, started with the flags that `dev-cluster/tmprocs.yml` uses,
adapted to container hostnames. `n1` also has `--bootstrap-group`, so it
creates the group from `resources/bootstrap.bundle` once its peers answer.

**Workload.** Concurrent clients append events to three topics with
`POST /events/v1/:group`. Each client starts at the node that Jepsen assigns
it, and moves to another node when a node answers 503 (not the leader) or
fails. If an attempt times out,
the client sends the event again with the same `es-id`. Some clients instead
upsert rows into a projection type, half with `es-consensus: required` and
half with `es-consensus: bypass` (see "Claims it checks").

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

Five more partition shapes are available. They are meant for the five-node
cluster, where they separate quorums in ways that three nodes cannot. They are
off by default; turn them on with `--faults` (see "Five nodes" below):

- `two-three`: a random split into two nodes and three;
- `ring`: a majority ring, in which every node sees a different majority;
- `isolate-leader`: the current leader alone against the other nodes;
- `isolate-leader-follower`: the leader and one follower against the rest;
- `bridge`: two halves that cannot reach each other, joined by one node that
  reaches both.

The leader shapes use the leader that `/cluster/:group/metrics` reports, and
pick a random node when none reports itself leader.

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

A separate `:progress` check requires that after every partition heal, some
write is acknowledged within 60 seconds. A heal that comes less than 60 seconds
before the last write attempt is not assessed. The check is `:unknown` when
partitions healed but none could be assessed, so use a time limit longer than
60 seconds with partitions. A heal at which a majority of the nodes are still
paused or killed is not assessed either, because no write can be acknowledged
until enough of them come back. A minority of paused or killed nodes can still
delay progress and fail this check; read `history.txt` before treating a
failure as a bug.

The check detects a cluster that never recovers, not one that is slow to
recover. The nemesis starts a new fault about every 8 seconds, and the check
accepts any write acknowledged in the 60 seconds after a heal, including one
acknowledged during a later partition.

## Claims it checks

These come from `vision.md`:

- An acknowledged publish survives a leader crash or partition, as long as only
  a minority of nodes fail.
- Per-topic order is the RAFT log order: it is gap-free and identical across
  nodes.
- Publishing with the same `es-id` again is idempotent.

It also upserts rows into a projection type with `consensus: optional`
(`jepsen_rows`), half with `es-consensus: required` and half with
`es-consensus: bypass`. The `:mixed-consensus` check fails on a lost required
row, a duplicate, an id that no client wrote, or required rows that differ
between nodes when each is read in `es-id` order. This detects a missing
required row and says nothing about log order, which the read API does not
expose. It reports a lost bypassed row under `:lost-bypassed`
but does not fail on it, because a bypassed write is acknowledged after the
leader's local commit and can be lost on a leader change. The check covers
whatever nodes the run has, so it applies to three or five. Run its unit
tests with `lein test` in `jepsen/`.

These claims are checked while clocks jump and drift too: wall-clock skew must
not lose an acknowledged write or change the order on any node. The cluster must
also elect a leader and answer every final read after the skew stops. A node
that cannot answer makes the verdict `UNKNOWN`.

Without `--membership` the harness records no term and no leader history: it
samples the metrics only to find a leader or to wait for one, and the read API
shows no log indexes. So "at most one leader commits per term" is not checked in
that mode. With `--membership` it is: see "Membership mode" below.

Membership changes are covered only in membership mode. The workload sets no
TTLs and no ISO-8601 durations, so the claims that TTL expiry is identical on
every node under skew, and that durations are parsed the same way on every
node, are not checked. They remain open. See the follow-up issues below.

### Membership mode

`--membership` (`just jepsen 300 5 partition,kill,pause on`) changes the
cluster membership while the faults run. It needs five nodes: `n1` to `n3` are
the voters, and `n4` and `n5` are spares. A spare is in no other node's
`--group` list and has no `--bootstrap-group`. It lists the three voters as its
peers, and joins only through `add-learner`. The flags of each node live in an
atom in the test (`:node-flags`), which the membership nemesis updates before it
restarts a node: it drops `--bootstrap-group` from a wiped `n1`, and it keeps the
peer lists equal to the current voters. While the nemesis holds a node down
on purpose, the kill fault's restart leaves that node down.

The membership nemesis runs the `/init` scenario (the last one below) once,
first. After that it picks one of the other scenarios about every two nemesis
intervals, while partitions, kills and pauses run:

- Add a spare as a learner, promote it, then remove a follower, and wipe the
  removed node so that it becomes a spare.
- The same, removing the current leader, which removes itself. The client then
  asks a remaining member for `current_leader`.
- The same as the first, with every request sent twice at once and once more
  afterwards, to cover concurrent and repeated requests.
- Wipe a follower and rejoin it by the operator procedure of ADR 0007: keep it
  stopped, `remove-voters` its old id on the leader, restart it without
  `--bootstrap-group`, read its new id from its own metrics, `add-learner`,
  `promote-learners`, and wait for it to report the new membership. The check
  that a wiped node that was not removed first is refused is not part of this
  test, and the scenario does not force the checkpoint path.
- Call `/cluster/{group}/init` on a node that already holds the group.

A background poller records the `/cluster/{group}/metrics` of every reachable
node about once a second as `:metrics` operations. After the last fault heals, a
phase of its own runs the learner probe: it waits for a leader, adds both
spares as learners, and partitions the leader and the learners from the other
nodes. The leader's side then holds one of the three voters, and the other two
voters are on the other side. It tries to publish through the leader and each
learner. The probe controls the partition itself, so it does not run under the
random faults. Afterwards it promotes one learner, removes it and wipes it; the
other stays a learner.

The membership client reports each request like a write: `:ok` on 200, `:fail`
on 400, 409 and 502, and `:info` on a timeout, a 504, or no answer after the
request was sent. A 400, 409 or 502 that follows an earlier 500 is `:info`,
because the request that got the 500 may have been applied. A connection that
was refused or timed out before it was made means that nothing was sent: the
client tries the next node, and if none connects before the deadline the result
is `:fail` with `:error :unreachable`. It follows a 307, retries 503 and 500,
and asks a remaining member for the leader after a leader removes itself.

The `:membership` checker adds these claims, each reported under its name in
`results.edn`:

- `:leaders`: no two nodes report Leader in the same term.
- `:learners`: a learner that was added and not yet promoted is in no voter
  set that any node reports.
- `:metrics`: every membership that a node reports is one that the test
  committed or may have committed, and after each acknowledged change some node
  reports exactly that voter set. A request that ended `:info` accepts the old
  or the new voter set, and both stay accepted for the rest of the run, even
  after a later poll shows which one took effect. A report that matches neither
  is a failure. The result is `:unknown` when no acknowledged change had a
  convergence window that contained a poll.
- `:init`: `/init` on an initialized node answers `initialized: false`. The
  test checks only that answer. It does not compare the membership before and
  after the call.
- `:probe`: no write on the side of the leader and the learners is
  acknowledged. The result is `:unknown` unless some write was refused (a
  rejection, a 500, a 503 or a 504) or got no answer, and unless a control
  write through the leader, sent before the partition, was acknowledged. Any
  other status, such as a 404, counts as a harness error and shows nothing.
- `:nemesis`: no membership operation threw. One that did makes the run
  `:unknown`, because some scenarios may not have run.
- `:final`: after the last operation, the voters report the last committed
  membership, and a node that was wiped and rejoined reports it under its new
  id.

The existing checks apply as before: no acknowledged write is lost and every
voter reads the same sequence. In membership mode they are required only of the
voters that the last leader report shows, because a removed or never-joined
node holds no promise about the writes. The probe's writes count as attempted
writes, so one that is stored without an acknowledgment is not reported as
unexpected.

A check with nothing to examine is `:unknown`, not valid. A short run may not
reach every scenario, so use at least 300 seconds.

With two learners, the leader's side holds three of five members if learners
count toward the quorum, and one of three if they do not, so the probe can
tell those cases apart. If only one spare answers, the side holds two of four
members, which is not a majority either way, and the probe then catches only
a larger error, such as a leader that acknowledges without a quorum.

In membership mode the check that no client sees data go backward is skipped (its result is
`:unknown`), because a node that the test wipes and rejoins legitimately starts again from an empty
state. The check that no read shows data that is later lost still applies.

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
either promise is a product bug. A read can ask for more with the
`es-read-mode` header (ADR 0033), which the test does not send. A later issue
adds a linearizability check for the modes other than `local`.

## How to run it

Prerequisite: Docker with the Compose plugin. Podman is untested.

```sh
just jepsen          # 120 seconds of load and faults
just jepsen 90       # a shorter run; 60 seconds or less ends UNKNOWN
just jepsen-down     # remove the containers when you are finished
```

### Five nodes

The second argument of `just jepsen` is the node count, 3 (the default) or 5.
The third is a comma-separated list of faults; the default is
`partition,kill,pause,clock`. The fault names are `partition`, `kill`, `pause`,
`clock`, `two-three`, `ring`, `isolate-leader`, `isolate-leader-follower` and `bridge`.

```sh
just jepsen 300 5                                  # five nodes, the default faults
just jepsen 300 5 two-three,ring,isolate-leader,isolate-leader-follower,bridge
just jepsen 300 5 bridge,kill,pause                # a shape composed with kills and pauses
```

With a count of 5, Compose starts `n4` and `n5` through the profile `five`,
and `--node-count 5` makes every node list the other four as peers. The
`--node` options of the test are ignored: the nodes are always `n1` to `nN`.
Run `just jepsen-down` between runs of different sizes to stop all five nodes.

Five nodes and the control container need more CPU and memory than three. The
control JVM, five `api` processes and the shared Docker build cache run on one
host. A GitHub-hosted `ubuntu-latest` runner is probably enough but is untested.
Its size depends on the repository: public repositories get 4 vCPUs and 16 GB,
and private ones get less (2 vCPUs and 7 GB, unconfirmed). If runs time out or nodes stall for reasons
that the nemesis does not explain, use a larger runner through the `runner_group`
and `runner_labels` inputs of the workflow. This is the open question in the
`jepsen-ci-workflow` issue.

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

The options that this project adds are `--node-count`, `--membership`, `--faults`,
`--nemesis-interval`, `--rate`, `--settle-time`, `--large-payloads` and the scenario options in the
next section.

### Large payloads

`--large-payloads` is off by default. With it, about 5% of the writes carry a
large body, mixed in with the normal small writes and running under the same
faults. Every node is started with `--max-bundle-bytes 2097152` (2 MiB), with or
without the flag, so that the test knows the limit. The server's own default is
64 MiB, which is too large to send within a Jepsen timeout. A large write picks
one of these body sizes:

- 2 MiB minus 4 KiB: within the limit. The limit applies to the bundle, which is
  the body plus the envelope headers, and a body at the limit is refused with a
  400, so the test keeps 4 KiB of headroom.
- 600 KiB: above 512 KiB.
- 2 MiB plus 1 byte, and 2 MiB plus 64 KiB: over the limit. The server answers
  413 before it proposes anything, and the client records the write as a `:fail`
  with the error `:too-large`.

A body is the id, a colon, and `x` repeated up to the chosen length, so the
checker can verify a read-back body from the id alone. For large writes the
client adds 5 ms per KiB of body to the usual attempt timeout, and 15 ms per
KiB to the write deadline.

On every run, with or without the flag, the checker requires that:

- an over-limit write is never acknowledged and never appears on any node
  (without large writes there is nothing to check);
- every entry that a node returns has the body length that the client sent,
  with only filler after the id, so an acknowledged large write reads back
  byte for byte. This also covers small bodies.

Only with the flag, the checker also requires that an over-limit write ends as
a `:fail` with `:too-large` or `:no-leader` (the server proposes nothing in
either case; `:no-leader` means the deadline expired with no leader), and that
an indeterminate one makes the result `:unknown`. It also requires that an
in-limit large write is never refused with `:too-large` or `:client-error`, and
that at least one in-limit large write is acknowledged (otherwise the result is
`:unknown`).

The checks on order, loss and duplicates are the same as without the flag.

With the flag, the test may fail until the issue
`append-entries-timeout-ignores-payload-size` is fixed. openraft times each
append-entries call out after one heartbeat (100 ms), and a large entry can take
longer than that to send and decode, so a follower can stay behind and
acknowledged writes may stall or time out. A failure with large payloads and a
healthy run without them points at that issue.

Without the flag, the default run sends the same writes as before. Only the node
limit (`--max-bundle-bytes`) and the final-read timeout changed.

## Checkpoint catch-up scenarios

The default scenario, `safety`, is the run described above. Two more scenarios
test a member that has to catch up from a checkpoint instead of from the log.
They need a longer run, so give them at least 60 seconds. The scenario is the
fifth argument of `just jepsen`, after the node count, the faults and the
membership switch (`on` or `off`). The checkpoint scenarios ignore the faults,
because the nemesis supplies its own. They also cannot be combined with
membership mode: `just jepsen` exits 3 with `membership on` and a checkpoint
scenario, and `--membership` with `--scenario checkpoint-lag` or
`checkpoint-wipe` throws an error when the test starts. The wipe in
`checkpoint-wipe` is a single scripted rejoin, not the randomized membership
changes of membership mode.

```sh
just jepsen 90 3 partition,kill,pause off checkpoint-lag    # a follower falls behind, then the transfer is interrupted
just jepsen 90 3 partition,kill,pause off checkpoint-wipe   # a node is wiped and rejoins as a new member
```

On the command line of the test, the two choices are independent options:
`--membership` and `--scenario NAME` (`safety` by default).

Both start the servers with `--checkpoint-every-entries 50` and
`--checkpoint-keep-entries 0` (the `api` flags; their defaults are 5000 and
1000). At the default 20 writes per second, the default policy would not
compact the log in a run shorter than about four minutes (5000 writes at 20 per
second), and a follower would catch up from the log.

**checkpoint-lag.** The nemesis picks a follower and pauses it with SIGSTOP (or
partitions it, with `--lag-fault partition`). It keeps writing for about twice
as long as it takes to write `every + keep` entries at the `--rate` of
operations per second (about 5 in 7 of them add an entry or an ack when peeks
are on), so that the leader compacts its log past the follower, and then brings the follower back. It then polls the
follower's `/cluster/{group}/eviction-cleanup` for a staged checkpoint, which
means that a transfer is under way, and interrupts the transfer by killing the
leader (the default) or by partitioning the follower from the leader
(`--interrupt partition`; `--interrupt none` skips it). If no transfer shows up
within 15 seconds, it interrupts about 16 seconds after the follower resumed
(the 15-second wait plus 1 second). The
polling interval is 25 ms and a small checkpoint may finish between two polls,
so the history records `:transfer-seen?` for the interruption. A run in which
that is false waited for the fallback delay instead. That includes a poll that
got no answer from the endpoint. With `--interrupt partition`, the partition was
then applied at the fallback delay.

**checkpoint-wipe.** After the leader has compacted its log, the nemesis wipes
a follower's data. The sequence is in `catch_up.clj`, function `wipe-and-rejoin!`,
and follows `dev-cluster/tmprocs.yml`: stop the node and delete `/opt/es/data`,
`remove-voters` with its old id, start it (n1 without `--bootstrap-group`), read
its new id, `add-learner`, `promote-learners`. It never calls `init`. It uses the
same helpers as the membership mode wipe-and-rejoin scenario in `membership.clj`
(`stop-and-wipe!`, `restart-fresh!` and `call!`), so a request follows redirects
and retries in the same way.

**Reads during the transfer.** In both scenarios, one client operation in seven
is a `:peek`: one quick read of every topic from the node that is catching up.
A peek counts only from the moment that the node starts catching up: when the
lagging follower resumes (or the partition heals), or when the wiped node's old
process has been killed. Before that, peeks go to the client's own node. They
still get the duplicate and unknown-id checks, but they do not satisfy the
requirement that a peek was taken from the catching-up node.
The checker looks at the peeks that succeeded, and fails the run if a topic lists
an id twice or lists an id that no client tried to publish. It does not compare
a peek with the final state, because a read in the middle of a transfer may
legitimately lag.

**Acks and consumer positions.** In both scenarios, one client operation in seven
is an `:ack`: the client picks a random acknowledged topic write (one without a
TTL and not a large payload) and publishes an `ack` of it to `es.acks` for the
consumer of that write's topic. There are three fixed consumers, one per topic (`config/consumer-ids`).
Another operation in seven is a `:positions`, a quick read of `es.consumers` from
the catching-up node. After the final reads, every node also answers a final
`:positions`: its whole `es.acks` topic and every consumer's row. The checker
(`check-acks` in `checker.clj`) requires:

- every acknowledged ack is in `es.acks` on every node, exactly once, and the
  sequence is the same on every node (an ack that the cluster applied twice would
  appear twice);
- every consumer with an acknowledged ack has a row on every node, every node
  holds the same position, and no row names a consumer that never sent an ack;
- a node's position never goes back and its row never disappears, comparing two
  reads of one node only when the first finished before the second started. Only
  the final reads and the quick reads taken after the nemesis named the node as
  catching up are used, because a wiped node's earlier reads describe a store
  that no longer exists.

The result is `UNKNOWN` unless every node has a final read, some ack was
acknowledged, and some acknowledged ack was written during the transfer: between
the start of the resume or wipe and 15 seconds after the last catch-up operation.
It is also `UNKNOWN` when no quick read of `es.consumers` from the catching-up
node succeeded, because the regression check would then compare nothing.
The read API does not show log positions, so the checker cannot compute the
position that an ack should have produced. It shows that the members agree and
that a position that was held is kept. `results.edn` has the details under `:acks`.

**TTL.** `--ttl-fraction F` gives that fraction of writes an `es-ttl` of
`--ttl-seconds` (default 20, kept above the client's 15 second write deadline).
The servers then run their TTL pass every second. The checkpoint scenarios
default to a fraction of 0.1; `safety` defaults to 0. The checker lets an
expired id be missing, but requires every node to agree: an id with a TTL must
be present on all nodes or on none. Ids with a TTL are left out when the
sequences of ids are compared between nodes.

**The checkpoint precondition.** After the final reads, each node reports
`snapshot` and `purged` from `/cluster/{group}/metrics`. A run that passes the
other checks is `UNKNOWN` unless, for every node that fell behind or was wiped, the leader's `purged`
index at the time of the resume was past the index that the node had applied,
and the node ends with a non-null `snapshot` and a `purged` past that index.
`results.edn` lists each target under `:checkpoint`. The metrics cannot tell a
checkpoint that arrived from the leader from one that the node took itself, so
the condition that the leader had compacted past the node is what rules out
catching up from the log.

Options: `--scenario`, `--lag-fault`, `--interrupt`,
`--checkpoint-every-entries`, `--checkpoint-keep-entries`, `--ttl-fraction`,
`--ttl-seconds`. Run `lein run test --help` for the details.

## Chain-purge scenario

`--scenario chain-purge` tests `events.evict_immediately`, the chain purge of
`docs/adr/0008-chain-purge.md`. Like the checkpoint scenarios, it is the fifth
argument of `just jepsen`. It cannot be combined with `--membership`: `just jepsen`
exits 3 before the test starts, and `lein run test` called directly throws. It also throws when `--faults` has none of `kill`,
`pause` and `partition`, because no fault would run. Give it at least 120
seconds, because each cycle below waits for its purge to complete.

```sh
just jepsen 180 3 partition,kill,pause off chain-purge
```

A client can publish the request. `POST /events/v1/:group` accepts
`events.evict_immediately` for `es.evict` as it accepts any kind, because the `api`
binary's default `--allowed-event-kinds` is `*` and the test passes no such flag. A
deployment that narrows the list would refuse the request with a 400. The cycle
records a failed request, and the verdict is `:unknown`.

**The workload.** The usual writes (topic events and projection rows) keep
running. On top of them, the nemesis runs purge cycles, one after another until
the time limit. Each cycle:

1. writes a chain to the topic `jepsen-chain`: a root, and 12 members
   (`--chain-length`), each linking under the key `logical` to a root or member
   whose write was **acknowledged**. The server records a link only if its
   target is already stored, so a link to an unacknowledged event could silently
   leave a member out of the chain. The links form a mix of deep and wide trees;
2. writes three decoys that a purge must not touch: an event with no links, an
   event that links to the root under another key (`audit`), and an event that
   links to the first decoy under `logical`;
3. publishes `events.evict_immediately` for the root, following `logical`;
4. puts a fault in place, holds it for 6 seconds, heals it, and waits up to 60
   seconds for an `events.evict_completed` for the request in `es.evict`.

The servers run with `--evict-interval PT0.5S` and `--evict-chunk-events 4`, so a
purge takes three or more chunks and has a leader change or fault in the way.
Both are also test options. In this scenario they default to `PT0.5S` and 4. In the
other scenarios the server's own defaults apply (PT1S and the TTL chunk size). The checkpoint policy keeps the server's defaults, so the log compaction
that the test observes is the one that a purge asks for, not the policy's.

**The faults.** One cycle for each fault, in this order, taken from `--faults`
(`clock` and the partition shapes do not apply here):

| Cycle | Needs | What it does |
| --- | --- | --- |
| `none` | always | No fault. A control. |
| `kill-leader` | `kill` | SIGKILL the leader right after the request, restart it after the hold. A new leader resumes the purge from the replicated table. |
| `pause-leader` | `pause` | SIGSTOP the leader for the hold. |
| `partition-leader` | `partition` | Cut the leader off from the others for the hold. |
| `lag-follower` | `pause` | SIGSTOP a follower before the chain is written and resume it after the others completed the purge. It cannot replay the compacted log, so it catches up from a checkpoint. |
| `restart-all` | `kill` | After the purge completed, SIGKILL every node and start them again. |

A cycle records what it wrote, what the cluster acknowledged, and whether a
completion appeared (`:chain`, `:request`, `:completion` on the `:purge-cycle`
operation). A failure part-way is recorded as `:error` in the cycle, so an
acknowledged purge is never lost from the history.

**The checks** (`purge_checker.clj`, under `:chain-purge` in `results.edn`). The
ordinary writes, and so "no acknowledged non-purged write is lost", are covered by
`:event-sorcerer` as before. These are new:

- *Purged data is gone on every node.* After the last heal and the settle time,
  no acknowledged chain member of an acknowledged request is in the chain topic on
  any node, including a node that caught up from a checkpoint or restarted.
- *The purge completed everywhere.* Every node lists an `events.evict_completed`
  for each acknowledged request, with the same `deleted` total on every node and
  no smaller than the number of acknowledged members (all of them were stored
  before the request and reachable from the root).
- *Nothing else was purged.* Every acknowledged decoy is on every node.
- *No divergence.* The chain topic has no repeated id, no id that no cycle wrote,
  and the same sequence on every node.
- *Residual copies are cleaned up.* Each node, polled for up to a minute after the
  final reads, reports from `GET /cluster/:group/eviction-cleanup`
  `cleanup_enabled: true`, no `staged_checkpoint`, `staging_stale: false`, and a
  `purged_through` at or past the highest `compact_through` that any node
  reports. That is the log index of the latest purge completion. ADR 0008 names the
  leader's `compact_through`, read once the completion appears in `es.evict`, as the
  target, and the checker uses the highest value across nodes as a stand-in for it.
  The poll uses the same target. This shows that each log is compacted past
  the purge. It cannot show that no copy remains, and it says nothing about free
  pages in the database file, which ADR 0008 lists as an open limit.

What the checker asks of a member or request that is uncertain: a member whose
write was not acknowledged may be present or absent, and a request that was
indeterminate (the client timed out) is checked only if a node lists a completion
for it, in which case its acknowledged members must be gone.

The result is `UNKNOWN`, not valid, when no purge request was acknowledged, when a
node has no final read or no cleanup state, when no node reports a
`compact_through`, when a cycle recorded an `:error` or a `:heal-error`, or when a fault of the run
never took effect in a cycle with an acknowledged request. A `lag-follower` cycle
took effect only if the other nodes completed the purge while the follower was
away, and a `restart-all` cycle only if it restarted the nodes.

Unit tests: `purge_checker_test.clj` and `purge_test.clj`.

## Running it from CI

The workflow `.github/workflows/jepsen.yml` runs the same recipe on demand, on pull requests and on a schedule. It
is not part of `ci.yml` and is not a required check. Its inputs are
`time_limit` (seconds, default 600), `node_count` (3 or 5; empty means 5 with
membership mode and 3 without), `membership` (`true` by default for a manual
run, which then uses five nodes; `false` runs the plain test),
`runner_group` (empty means GitHub-hosted runners) and `runner_labels` (a JSON
array, default `["ubuntu-latest"]`; the expression language cannot split a
comma-separated string). It uploads `jepsen/store` as the `jepsen-store`
artifact for 14 days and writes the verdict to the job summary.

```sh
gh workflow run jepsen.yml -f time_limit=600
gh workflow run jepsen.yml -f membership=false     # the plain three-node test
gh workflow run jepsen.yml -f runner_group=my-group -f 'runner_labels=["self-hosted","x64"]'
```

The workflow also runs on every push to a pull request, with a 180 second
limit, three nodes and no membership mode, because membership mode needs at least
300 s to reach every scenario. A newer push to the same PR cancels the run in
progress. It is still not a required check.

The time limit resolves to the `time_limit` input if given, else 1800 for a
scheduled run, else 180 for a pull request. The progress check requires a write
acknowledgement within `progress-window-ns` (60 s) after each heal, and assesses
a heal only if the whole window fits before the last write. A limit of 60 s
therefore assesses no heal: the progress verdict is `:unknown` and the job exits
2. A limit below 90 s makes the workflow emit a warning annotation and a summary
line, and the run continues.

A scheduled run starts at 05:17 UTC on every second day of the month, with a
1800 second limit and membership mode on (five nodes), and checks out the default branch. GitHub cron cannot express
an exact 48 hour period, so the gap at a month end is shorter, and one commit
can be covered by two runs. The first job, `changes`, asks the GitHub API whether
the default branch has a commit newer than 48 hours plus 60 minutes of tolerance
(the tolerance absorbs clock skew, runner start delay and cron jitter). If it has
none, the Jepsen job is skipped, and the `changes` job summary says so. The two
numbers are `SCHEDULE_WINDOW_HOURS` and `SCHEDULE_TOLERANCE_MINUTES` at the top
of the workflow. `just commits-in-window-selftest` tests the date arithmetic in
`.github/scripts/commits-in-window.sh`.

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

A verdict of `UNKNOWN` means one of four things: some node never answered its
final read, no write was acknowledged, no read during the run succeeded, or too
many writes failed or were indeterminate. In the last case the checks covered
only a small share of the writes. With `--large-payloads`, `UNKNOWN` also
results when an over-limit write was indeterminate or no in-limit large write
was acknowledged.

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

- The checkpoint scenarios have never been run. These assumptions are unchecked: the
  JSON shape of `snapshot` and `purged` in `/cluster/{group}/metrics`, the response
  body of `remove-voters`, whether a TTL-expired event disappears from topic reads,
  and the `jepsen.net` calls for partitions.
- The chain-purge scenario has not been run against a cluster. Unchecked: that `GET /topics/v1/:group/es.evict` can be read and lists
  each part's `es-event-kind` and JSON body in the way that `parse-completions`
  expects, that a completion's `deleted` counts the root, which is what the
  `:completion-undercounts` check assumes, that a node that caught up from a
  checkpoint reports a `purged_through` at or past the target, and that 60 seconds is
  enough for every node to settle. The scenario is not in the CI workflow, which
  only runs `safety`.
- The timeouts in `membership.clj` and the convergence window in
  `membership_checker.clj` have not been tuned against a real run. Whether a
  spare that starts with `--group` and the voters as peers answers its metrics
  before it joins is untested.

- The five-node cluster, the new partition shapes and the `:progress` check
  have not been run. They were written against the Jepsen 0.3.5 API without a
  Clojure toolchain, so expect to fix a load error or two on the first run.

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

- `jepsen-checkpoint-catch-up` (reuses the wipe and rejoin scenario)
- `tombstone-lost-node-data` (a Jepsen scenario for it follows once it lands)
- `setup-group-local-config` (would remove the need for the `:node-flags` atom)
- `jepsen-five-node-cluster`
- `jepsen-ci-workflow`
- `rust-jepsen-replacement`
