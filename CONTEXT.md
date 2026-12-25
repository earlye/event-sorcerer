# Event Sorcerer

A windowed-event-sourcing service: publish events, subscribe to them, project
derived state, and read that state back — replicated via RAFT, deployable
from a single laptop up to a multi-region enterprise fleet.

## Language

**Instance**:
An installation of event-sorcerer — a specific `event-sorcerer-sdk` layer bound to
a specific persistent storage location, executing somewhere, that joins zero,
one, or many groups. An instance has no single identity of its own: it holds one
**Member identity** per group it joins.
_Avoid_: deployment, node (when what's meant is the whole installation, not
a group member); instance id (there is no such thing — identity is per-group)

<a name="member-identity"></a>
**Member identity**:
The UUID by which one instance is known inside one group — openraft's NodeId
for that group. It is *supplied to* the SDK by the hosting application, never
minted by event-sorcerer, in the same way an event's `es-id` is supplied. It is
bound to that group's storage: the SDK refuses to start when the identity it is
given contradicts the one that storage records, and accepts a new one only when
that storage is fresh.

Identity is therefore a function of storage durability, which is why it is
per-group rather than per-instance — storage is per-group. An instance in
groups A and B that loses A's storage and keeps B's becomes a new member of A
and remains the same member of B, with no special case. Losing a group's
storage means losing that identity, which is the intended RAFT semantics: the
old member is simply gone, and is removed by an ordinary membership change.
_Avoid_: instance id, node id, `--instance` — each implies one identity per
installation, which is not the model

**Group**:
A RAFT consensus unit — the thing with exactly one authoritative writer,
owning a named collection of topics and their projections. An instance
declares which groups it joins at startup (`rafts=`, spelled `--group` in
the reference server) and can be a voting
member of several unrelated groups at once.
_Avoid_: cluster, region (when used in this sense — see Flagged
ambiguities)
_Acceptable synonym_: **sorcerer group** — and actively preferable
wherever bare "group" would be ambiguous. The clearest case: a
collection of **Event apprentices** is naturally called "a group of
apprentices," but that is a plain-English collection, not a consensus
unit. The `sorcerer` prefix disambiguates the consensus unit without
introducing a second concept.

**Topic**:
The stream an event publishes into, named by its `es-topic` header —
always required, never absent. A topic exists in two distinct senses,
and they bootstrap differently. **As a stream** it is just the string
Gate 2 writes into the event store's `topic` column: any non-empty
string works, except a name under `es.` that is not one of the core's
own topics (see **Namespace**). Nothing checks it against a registry,
so a topic comes into existence by being published to. **As registry
metadata** it is a row in the **topic registry**, the reserved
`es.topics` projection that `topic.created` and `topic.changed`
maintain. The row carries the topic's name, whether it is a projection
type, its `ttl` and `tombstoneTtl` (ISO 8601 durations, ADR 0026), and
for a projection type whether its writes bypass consensus. Both TTLs
are required on every topic: a `topic.created` without either is
Rejected, and `topic.changed` cannot leave `ttl` out. Never is an
explicit `null`: `ttl: null` means that the topic itself does not
expire its events or rows (an event's `es-ttl` or the governing TTL can
still expire it). A topic that a publish auto-creates gets `ttl = null`
and `tombstoneTtl = PT0S` (ADR 0023).
The first sense needs no bootstrap. The second does: only the group's
first application entry, normally its bootstrap bundle, can declare
the registry, and a group whose first entry does not declare it never
has registry rows (ADR 0013).
A `topic.created` for a topic that already has a row is Applied as a
no-op when its `asProjection`, `ttl`, `tombstoneTtl` and
`consensus` match the row exactly. Nothing is stored and the row does
not change. One whose attributes differ is Rejected; `topic.changed` is
how a topic's TTLs change. So a writer can declare its topic each time
it starts. The exception is `es.topics`, which only the group's first
entry can declare (ADR 0013).
A topic's name carries its **namespace** (below): `metrics.health` is
a topic in namespace `metrics`, and its full name, dot included, is
what every header, row and route carries.
A third case is a control submission that
names a real topic but is never stored in it. TTL chunks and **TTL
recalculation** chunks are today's instances: their `es-topic` is the
group-topic, a real stream, but each chunk is applied and discarded
before it reaches the event store.
Using the group-topic rather than a fixed string (the retired
`"es.ttl"`) means that retaining chunks later as eviction records
needs no migration.
_Avoid_: treating the absence of a registry row as meaning the topic
does not exist — events in it are still stored and addressable.
_Avoid_: `"es.ttl"` — the fixed-string label TTL chunks used to carry,
retired in favour of the group-topic.

**Entry**:
One item in a topic: an event in an event topic, or a row in a projection
type. The query language's root field is `entries` because one language
filters and selects both.
_Avoid_: using bare "entry" for a RAFT log entry — that keeps its
qualifier, **RAFT log entry**.

**Namespace**:
The part of a topic's name before its first dot: `{namespace}.{name}`
(ADR 0021). It keeps topics that different crates ship from colliding,
such as the metrics crate's `metrics.health` and an application's own
`health`. A name without a dot is in the user's **default
namespace**. `es` is the core's namespace: the topic registry
(`es.topics`) and the evict topic (`es.evict`) are in it, and no other
topic may be. The namespace is not a separate field, header or route
segment; everything that names a topic still carries one string. A
projection type's name has at most one dot, and its table keeps the
dot (`"metrics.health_projections"`, a quoted identifier). A crate
claims its namespace by its name, by convention; nothing enforces it
(ADR 0022).
_Avoid_: `es_` as a namespace — `es_` is the prefix of the core's
tables, such as `es_events`, and is reserved, but the core's topics
are in `es.`.

**Group-topic**:
The one topic that trivially exists the moment its group does, because
its name is the group's own id rather than a well-known string. This
is where control-plane events publish — `group.created`,
`group.configured`, `topic.created` and `topic.renamed` — which is
what closes the chicken-and-egg problem of creating a group's very
first topic. A projection type has no control-plane events of its own:
it is a topic, registered by `topic.created` with `asProjection: true`.
Being derivable from the group id is the whole reason it gets this
status: a topic named by a fixed string would itself need a
`topic.created` to be discoverable.
_Avoid_: "group-config topic" — group configuration is carried by
`group.configured` events *in* the group-topic and read back from the
group-configuration projection; it is not a separate topic, and adding
one would create a second always-exists exception where the model
allows only the group-topic and the global per-group event stream.

**Region** (geographic sense):
A physical location where hardware is running a specific software stack
(e.g. "US-East," a specific datacenter). Distinct from, and may host,
multiple instances and multiple groups.
_Avoid_: nothing — this is the correct, retained sense of the word.

**Projection**:
The derived, current state of an entity, computed by a projector from
events and readable back. A projection type is a **Topic** registered
with `asProjection: true`, so writing and reading a projection are the
same concept addressed two ways: a projector writes it by publishing a
`projection-entry.upserted` or `projection-entry.deleted` event into
that topic, like any other event, and a client reads it — or subscribes
to it — as that topic's entries. A write replaces the entity's current
state rather than adding to a history. It goes through consensus unless
its projection type opts out (`consensus: bypass`), or lets each write
choose (`consensus: optional`) and the write opts out.
_Avoid_: snapshot (retired — see Flagged ambiguities); "projection
type" as something separate from a topic

**Bypassed write**:
A write that the leader stores without proposing it: a write to a
projection type registered with `consensus: bypass`, or a write to a
type registered with `consensus: optional` that carries the request
header `es-consensus: bypass`. On an `optional` type, a write with
`es-consensus: required`, or with no header, goes through consensus.
The publish path refuses the header on a write to a type that is not
`optional` in the registry that the leader has applied. A type
declared in the same bundle is not applied yet, so a write to it is
refused too. A bundle whose parts take different paths is refused. An `optional` type promises readers only what a `bypass`
type promises: members may hold different rows
(`docs/adr/0024-optional-consensus-lets-each-write-choose.md`). A
bypassed write skips the RAFT log but not the leader: the leader
stamps it, stores it through the ordering guard, and pushes the stored
row to each follower outside the log, on a best-effort basis. A
follower that misses a push gets the row back at its next checkpoint
install, which happens only when the leader has already discarded log
entries that the follower still needs; until then it lacks the row. An install also removes rows that were pushed
after the leader built that checkpoint. A leader change can lose rows
that were not yet pushed. The server marks each row that a bypassed
write stores with the header `es-consensus: bypass`, and never stores
the header that a client sent, so the marker always means that the row
was bypassed. A write in the same bundle as the `topic.created` that
declares its type goes through the log, and so does TTL expiry of a
bypassed row; neither is a bypassed write.
_Avoid_: "unreplicated write" (it is replicated, just not through the log)

**Left-view**:
What a subscriber to a projection type is told when an entity it was
watching stops matching that subscription's filter: the entity still
exists, but it is no longer in the subscriber's view. It is delivered
to that one subscriber only, and is never an event in the log. A
subscriber is not told when an entity starts matching; it simply
receives the entity's current state as an upsert.
_Avoid_: "deleted" (the entity was not deleted); "hidden" (reads as
redaction or an authorization denial — a filter is never a security
boundary)

**Current rows**:
The live rows of a projection type, read page by page and sent to a
`/ws/v1` projection subscription after a `current-rows` document.
Together with the writes sent among them, up to the next `caught-up`,
they replace the subscriber's copy: a row the subscriber holds that is
neither sent nor written again before `caught-up` is gone. A second
`current-rows` before `caught-up` starts the current rows over, and only
what is sent after the last `current-rows` counts. Tombstones are never
part of the current rows. A subscription is sent the current
rows when it starts, and again whenever it falls behind the live feed
or its member installs a checkpoint.
_Avoid_: snapshot (retired — see Flagged ambiguities); "resync"

**Expiry notice**:
What a subscriber to events is told, if it asked, when an event of its
topic or group expires: the event's id, topic and position. Each
member sends it to its own subscribers when it applies the
`events.ttl_chunk`. It is best-effort, is never an event in the log,
and is not replayed to a subscriber that was away (ADR 0034).
_Avoid_: "expiry event" (it is not an event); "deleted" (that is the
announcement of a projection row's removal)

**Tombstone**:
What is left of a projection row that has been deleted or has expired,
or of an event that has expired, until its topic's
`tombstoneTtl` runs out (never, when it is `null`). Readers never see a
tombstone; checkpoints carry it. A topic whose
`tombstoneTtl` is `PT0S` keeps none: the row or event is removed
outright.
For a projection row, a `projection-entry.deleted` leaves the delete's
`es-source-index` and `es-deleted-by`, with no body and no headers,
except `es-consensus: bypass` when the delete was a **Bypassed
write**. A row that passes its type's `ttl` becomes one too,
keeping the row's own `es-source-index`, with `ES_TTL_TIME_CHECK` as
its `es-deleted-by` (ADR 0018). The tombstone lets the ordering guard
refuse a stale upsert that arrives after the delete or the expiry.
For an event, an `events.ttl_chunk` turns an expired event into a
tombstone: it keeps the event's id, position, topic, kind and ingestion
stamp, with `ES_TTL_TIME_CHECK` as its `deleted_by`; its bytes are
shredded, its headers cleared and its link edges deleted. The
tombstone keeps dedup refusing the event's id, so the dedup window is
the event's retention plus its topic's `tombstoneTtl`
(ADR 0023). An event that a chain purge evicts leaves no tombstone, so
its id is free to arrive again at once.

**Checkpoint**:
RAFT's own internal log-compaction artifact — used to truncate a group's
log and bring a new or lagging member up to date without replaying from
genesis. Purely an implementation detail of consensus; never exposed
through any API.
_Avoid_: snapshot (retired — see Flagged ambiguities)

**`es-meta-` headers**:
A reserved header prefix for store bookkeeping that travels beside an
event, such as its log index or deletion time in a checkpoint stream
(`docs/adr/0011-checkpoints-stream-as-mime-documents.md`). No published
part may carry a header with this prefix.

The prefix also covers three response headers that say where a group's
leader is, so that a client can send writes to it, or try another voter
when the leader dies. Each is a scalar, and a URL is a member's advertised
`base_url`, reduced to its origin (scheme, host and port, no path), which is
what the 307 `Location` resolves to. The `base_url` itself is the raft RPC base
and carries `/raft/<group>`:

- `es-meta-group`: the group that the response concerns.
- `es-meta-leader`: the leader's origin. A leader names itself. Omitted while
  no leader, or no address for it, is known (an election).
- `es-meta-voters`: the origins of every **Voting member**, the leader
  included, separated by `, `. Learners are left out, and so is a voter
  whose address is unknown. During a joint-consensus change it lists the
  voters of both configs.

Every HTTP response of a route that names a group carries them
(`/events/v1/{group}`, `/topics/v1/{group}/...`, `/cluster/{group}/...`, the
group's RAFT routes), errors included. A group that this instance does not run, or refuses, gets
`es-meta-group` alone. On `/ws/v1`, the `published` message and the `error`
that answers a publish carry them; the 101 response and delivered events do
not.

**Member**:
Umbrella term for any instance participating in a group's replication —
covers both **Voting member** and **Learner**. Use the specific term
whenever the distinction actually matters (anything touching quorum,
elections, or the joint-consensus membership-change protocol); "member"
alone is fine for statements true of both (e.g. serving a read, receiving
log replication).

**Voting member**:
A member that counts toward a group's quorum and can participate in
leader election. What `rafts=` (`--group`) joins an instance to today. Adding or
removing one goes through RAFT's joint-consensus membership-change
protocol, since it's safety-critical to quorum math. The admin routes
change voting membership by delta: `remove-voters` drops ids, and
`promote-learners` turns learners into voting members.
_Also_: voter (the term that openraft's API and the admin route names
use; same meaning)

**Learner**:
A member that replicates a group's log and checkpoints but does not vote
and is not counted toward quorum — intended to be fully supported (e.g.
for read-scaling or staged catch-up before promotion to voter), but not
yet designed: `rafts=` (`--group`) has no syntax today for joining as a learner
rather than a voting member, and it's not yet decided whether
adding/removing a learner needs the same joint-consensus protocol voting
membership changes require (most RAFT-with-learners systems don't require
it, since learners don't affect quorum).
_Avoid_: read replica (acceptable as a plain-English gloss, not as the
canonical term)

<a name="local-read"></a>
**Local read**:
A read that the serving member answers from its own applied state,
without asking the leader or the other members. It may be stale: a
follower can lag the leader, and a deposed leader that does not know
it yet can lag the group. A read is a local read unless the request
asks for another **Read mode**. Two
promises hold for data written through consensus: a local read never
shows data that is later lost (a member applies an entry only after it
commits), and successive local reads of a topic from the same member
never lose an entry that an earlier one showed. A bypassed write is
outside both promises. A local read does not promise linearizability
(`docs/adr/0030-reads-are-local-reads-and-promise-no-linearizability.md`).
_Avoid_: "eventually consistent read" (it names no promise), "dirty
read" (by the apply rule, a local read does not show uncommitted consensus
data; ADR 0030 lists the audit that is still open)

<a name="read-mode"></a>
**Read mode**:
How consistent a topic read or a subscription has to be, chosen by the
`es-read-mode` request header
(`docs/adr/0033-es-read-mode-covers-subscriptions-and-keeps-confirming.md`).
`local`, the default, is a **Local read**. The other three have the
leader confirm with a quorum that it still leads before anything is
read: `near-linear-redirect` answers from the serving member if it has
applied the leader's read position and otherwise redirects to the
leader, `linear-redirect` has a follower redirect at once, and
`linear-catchup` waits until the serving member has applied that
position. They never fall back to a local answer. They promise
linearizability for writes through consensus only: a follower can lack the row of a
**Bypassed write** in any mode. A subscription in one of them repeats
the check when it has been silent for `es-read-idle-check`.
_Avoid_: "consistency level" (the header and the code say read mode)

<a name="bundle-has-address-not-identity"></a>
**Bundle**:
A RAFT message: one multipart MIME message carrying **1 or more
events**, applied as exactly one RAFT log entry. Addressed `(group,
index)` — a bundle has an *address* but no *identity*, since it is not
itself an event and has no UUID; the address is all that is needed to
say "what arrived together." A one-event bundle may skip the multipart
wrapper on the wire, but is still a bundle: there is no 1-vs-N
asymmetry in the model, only in the encoding.
_Avoid_: "batch" (implies throughput aggregation; a bundle is an
atomicity primitive that can also be used for throughput); treating a
bundle as an event (retired — it briefly had its own `es-id`
publishing into the group-topic, which the address makes unnecessary)

**Bundle store**:
Each bundle's bytes as the RAFT log holds them, the client's message
with the leader's stamp headers in front, with an `es_bundles` row
beside them for the bundle's metadata. A member keeps them in one
**Bundle file** per log index until it moves them into a **Pack file**
or an **Archive** file. A
stored event points into its bundle's bytes by byte range instead of
holding its own copy of the body. The bundle lives until no event is
stored in it and the retention for its unstored
parts (the group config key `unstored-part-retention`, an ISO 8601 duration) has
passed or is unset
(`docs/adr/0016-the-store-keeps-each-bundle-as-logged-and-purges-shred.md`,
`docs/adr/0029-hot-bundle-bytes-live-in-files.md`). **Compact** can move its surviving bytes to a
**Pack file**, and archival can move its body to an **Archive** file. Either one removes the
**Bundle file**.

**Bundle file**:
The file `<log_index>.bundle` that holds a **Bundle**'s stored bytes,
in a flat directory that belongs to the group. `apply()` writes it,
durably, before the transaction that inserts the bundle's `es_bundles`
row commits, so a file can outlive a transaction that did not commit.
Opening a db and **Sweep**s remove such files. It is member-local, like
the group db's `io` and `name`: members may keep their files on
different media, and nothing replicated records where one is.
A checkpoint pins the bundle files and **Pack file**s it streams, in
memory, until it ends; a pinned file is neither unlinked nor scrubbed
(`docs/adr/0029-hot-bundle-bytes-live-in-files.md`).
_Avoid_: "hot column" (retired — the bytes were a blob column of
`es_bundles` until ADR 0029)

**Pack file**:
A file `<uuid>.pack` that holds the surviving bytes of one or more
**Bundle**s, beside the **Bundle file**s. **Compact** writes it. It is
member-local, and it is never rewritten except where the **Sweep**
overwrites purged ranges
(`docs/adr/0032-compact-packs-survivors-across-bundles.md`).
_Avoid_: "compact file"; "archive" (an **Archive** file holds whole
bodies and is the cold tier)

**Compact**:
The step that an operator asks one member for, which writes the
**Survivor**s of the named **Bundle file**s and **Pack file**s into one
new **Pack file** and removes the named files. All of them are
compacted or none is. It changes nothing replicated, and nothing runs
it automatically.
_Avoid_: "compaction" alone, which also names RAFT's truncation of its
log; "explode" (there is no step that writes one file per part)

**Survivor**:
A byte of a **Bundle** that **Compact** keeps: any byte that is not in
a run of 64 or more `0x55` bytes. An applied purge leaves such a run
where it **Shred**s, so the message envelope, stored events and
retained unstored parts survive. A run that was real content is left
out too, and reads back the same. A shorter shredded run is kept. A
deadline that has passed removes nothing. The TTL chunk that purges the
bytes does, when it is applied.

**Locator table**:
The member-local `es_bundle_locator`, which maps each segment of a
packed **Bundle**, `(log_index, start, length)`, to a place in a **Pack
file**, and records the bundle's original length. A read rebuilds the
bundle with its segments at their original offsets and `0x55` in the
gaps, so the offsets in `es_events` mean the same on every member. It
is not in a checkpoint, and a checkpoint install empties it.

**Sweep**:
The step that overwrites, in **Bundle file**s, **Pack file**s and
**Archive** files, the ranges that purges recorded in the member-local
`es_pending_scrub`, and then removes the bundle files and pack files
that nothing needs. It runs when a db is
opened and when the host calls it. Eventual and best-effort: a purge is
made after sensitive data has leaked, so the cleanup must be prompt but
need not be atomic with the purge. `GET /cluster/{group}/pending-scrub`
reports the ranges that a member has not yet swept.

**Archive**:
A member's append-only files of **archived bodies**, one file per
archive step, named `archive-<first_log_index>-<last_log_index>.bundles`.
It is member-local: not replicated, not in a checkpoint, and not
**apply-visible state**. A member turns it on with its storage setting
`archive_after`, an ISO 8601 duration; unset or `null` is off, the
default. A bundle moves into the archive when no live TTL'd event
remains in it and `archive_after` has passed since its events were
applied, so archival never extends the life of an event that has a TTL.
Archival moves bytes and never rows: `es_events` is untouched, and no
replicated column records which file holds a body
(`docs/adr/0027-archived-bundle-bodies-are-member-local.md`).
_Avoid_: "cold storage" as the name of the feature (it is where an
operator may put the files)

**Archived body**:
The stored bytes of a whole **Bundle** that now live in an **Archive**
file instead of a **Bundle file**, which the archive step unlinks. A
read finds it through the member-local `es_archive_index`; a missing
file is an error to the reader. `apply()` never reads one. A **Shred** of
an archived body is recorded in `es_pending_scrub` and applied to reads
at once, and the file is overwritten by the next **Sweep**.

**Event identity**:
An event's UUID — logical, permanent, and shared across every copy of
the event, including foreign replicas. Never changes on replication.
_Avoid_: conflating with position (below) — this was an actual bug in
earlier drafts of this doc, not a hypothetical one.

**Event position**:
Where a specific copy of an event lives — the tuple `(group, index,
part, topic)`. Its identifying prefix `(group, index, part)` is the
event's **address**: the enclosing **Bundle**'s address `(group,
index)` plus the event's ordinal within that bundle. `index` is the
RAFT log entry's index; `part` counts from `0`. Both are needed
because one log entry carries a whole bundle, so `index` alone
addresses the bundle, not the event —
and because they are, all events sharing a `(group, index)` are
exactly the events that arrived in one bundle, which is what makes
bundle membership a property of position rather than a separate
record. `topic` trails the address as a non-identifying routing hint
(below). Deliberately *not* an ordinal within the topic: topic ordinals
would have to come from a durable per-topic high-water mark, since TTL
eviction can empty a topic entirely and make `MAX()` restart at zero,
silently reusing positions on exactly the low-traffic topics most
likely to fully evict — and that mark would be a hot row on every
append, contending with the eventual `BEGIN CONCURRENT` writers
`single-turso-db-per-group` leaves room for. The RAFT index is given rather
than derived, monotonic forever, never renumbered by compaction, and
identical on every replica by construction. `topic` is redundant for
uniqueness and carried anyway, so a position is self-sufficient for
routing when a client walks provenance across a group boundary — it
trails the identifying prefix precisely because it does not
participate in identity; the store is authoritative if a received
position disagrees. Unique per
copy; a replica has a different position from its source even though
it shares the same identity. This is what actually changes on
replication, not identity.
_Avoid_: "identity" (as a synonym — see Event identity); `raft-id` or
any `-id` spelling for `index` — it is an ordinal, per-copy, and
changes on replication, which is precisely what Event identity is not,
and conflating the two was a real bug in earlier drafts

**Eviction**:
The removal of an event whose retention has expired. Windowed retention
is a core guarantee rather than a policy — every event has a defined end
of life — so eviction is ordinary operation, not cleanup. It is an
*ordered, replicated* operation: every member evicts the same events at
the same point in the group's history, so that two members asked the
same question about the store's contents always answer alike.
_Avoid_: treating eviction as local housekeeping each member performs on
its own clock — the store's contents are read when deciding whether an
event has already been seen, so a member-local deletion schedule turns a
replicated decision into a per-member one; conflating with **Checkpoint**
(above): a checkpoint discards *log entries* whose effects are already
applied, on consensus's own cadence, while eviction discards *events*
whose retention has run out, on the group's. Neither is allowed to force
the other's hand.

**Chain purge**:
The early eviction of one causal chain, requested by an
`events.evict_immediately` event: a named root event plus every event
that links to a chain member under one named link key, transitively.
It is for a leak scoped to one chain rather than a whole topic. The
request is itself stored, in the reserved topic `es.evict` (in the
core's **namespace**), and is the
lasting record of the purge. The chain is deleted in bounded chunks,
newest first, so the root goes last; each chunk that deletes something
records a progress count, and the chunk that leaves the chain empty
records the total as the purge's completion. A purge starts from its
root and walks only toward events that link to it, so it reaches
nothing once the root is gone: when a root expires by TTL its edges go
with it, and descendants with longer retention can no longer be
reached from it. A purge of such a chain must start from a root that is
still stored. "Evicted" here means gone from query results and
shredded in the **Bundle store**, but not physically erased: the old
bytes can survive in the WAL and free pages. Copies survive for a while
on each member: in RAFT log entries until that member compacts its log
through the entry that completed the purge; in a follower's checkpoint
staging until it installs or discards that checkpoint; and in a
checkpoint send that was already running when the purge completed,
which reads the store as it was when the send began. Such a send can
still deliver evicted events. The follower deletes them again when it
catches up past the purge after installing, from the log or from a
later checkpoint. The engine has no `secure_delete`. To confirm that
a purge's log and staging copies are gone, an operator takes the log
index of the entry that completed it and checks that every member's
`GET /cluster/{group}/eviction-cleanup` reports `purged_through` at or
past it, `staging_stale: false` and `cleanup_enabled: true`
(`docs/adr/0008-chain-purge.md`, Residual copies, says how to find
that index).
_Avoid_: "secure delete", "erasure" — the purge guarantees neither.

**Shred**:
To overwrite an evicted event's byte range in its **Bundle store**
bytes with a fixed byte (`0x55`). The transaction that deletes the
event's row records the range in `es_pending_scrub`, and reads apply it
from the moment that transaction commits; the **Sweep** then writes it
into the **Bundle file**, **Pack file** or **Archive** file. TTL eviction and **Chain purge** both shred, whatever the
retention for unstored parts, even when the purge comes later in the
same entry as the event. `apply()` also shreds the parts that never
became events, when no retention is set for them. Every member shreds
the same ranges at the same log index.
Shredding gives the guarantee that `DELETE` gives, no more: old bytes
can survive in the WAL, in free pages, in the RAFT log until
compaction, in checkpoint copies, and in a **Bundle file** or **Pack
file** until the next **Sweep**.
_Avoid_: "crypto-shred" — that is a separate, deferred design
(`issue-01a24292-fef2-775c-b32b-385617b7de26-crypto-shred-event-data.md`);
"secure delete", "erasure".

**Ongoing purge**:
A **Chain purge** whose request has been applied and whose chain has
not yet been emptied. It is replicated state, recorded in the same
`apply()` as its request, so no member holds the request without it.
The group leader works through ongoing purges one at a time, in request
order, by proposing chunks; it keeps no record of its own, so a new
leader resumes from the replicated list.

**TTL recalculation**:
The retroactive change of stored rows' `delete_after` that a
`topic.changed` with `recalculateExisting` requests. `relative` mode
recomputes each row from its own base time (an event's `ingested_at`,
a projection row's `upserted_at`) and the new TTLs; `absolute` mode
sets fixed timestamps: `deleteAfter` for events and live projection
rows, and `tombstonePurgeAfter` for projection tombstones. An event's
new `delete_after` is capped by the governing TTL. Rows written at or
after the `topic.changed` event's position `(log_index, part)` already
have the new TTL and are left alone; rows from earlier parts of its
entry are recalculated. Like an **Ongoing purge**, an ongoing
recalculation is replicated state (`es_ttl_recalcs`), recorded in the
same `apply()` as its `topic.changed`. The leader's TTL loop works
through ongoing recalculations one at a time, in log order, by
proposing `topic.ttl_recalc_chunk` entries that name the recalculation
and carry no values. The chunk that finds fewer rows than its bound
removes the recalculation and stores `topic.ttl_recalc_completed` on
the group-topic. Every new value derives from the log and the stored
rows, never from a member's clock (**Log-anchored**).

**Ack / Nack**:
The two outcomes a subscriber reports for a delivered event — ack
means "handled," nack means "not handled, redeliver it." Either
outcome may carry follow-on events, committed atomically with the
ack/nack itself, never as a separate call. An ack or nack is an event
of system kind `ack` or `nack` on the group's reserved topic
`es.acks`, never on the acked event's topic, and it links to the
acked event under `acks`, and it names the **consumer** that sent it
in the header `es-consumer`. An ack or nack cannot itself be acked
(`docs/adr/0019-acks-live-on-the-reserved-es-acks-topic.md`).

**Consumer**:
A reader of one group whose position in that group's log the server
remembers across connections, so that a reconnecting client resumes
where it left off. Every subscription to events reads as a consumer.
A consumer is named by a UUID that the client generates (v7 is
recommended, not enforced), unique within its group.
Its position is a group-log position, not a position within a topic,
and the topics it reads are not part of its identity: a client that
wants a separate position per topic uses a separate consumer.
_Avoid_: durable subscription (a **subscription** is one `es-meta-sub`
on one WebSocket connection, and ends with it); consumer group
(**member** already names a RAFT participant, and work-sharing groups
are a separate, later design).

**Follow-on event**:
An event a subscriber's handler emits while reacting to a delivered
event, committed atomically together with that event's ack or nack.

**BFF plugin**:
An opt-in, in-process (native or WASM) plugin running ad-hoc,
read-only (`SELECT`-only) queries directly against the projection
store, including joins across projection types — the read-side
counterpart to an in-process projector. Not exposed to ordinary
remote clients; deployed by, and trusted by, the operator running the
instance. Never produces a persisted projection other consumers rely
on — its results are request-scoped, not a new projection type.

**Event apprentice**:
An instance embedded in a client application that joins a group of its
own with exactly one voting member — itself. Because a single-voter
group has no one to hold elections or heartbeats with, it degenerates
to a durable, ordered local log with a permanent self-leader, syncing
opportunistically through the same `remote=` push/pull mechanism any
replicator uses. It is therefore simultaneously a replica of every
group it subscribes to and a producer replicated by every group it
publishes to. The name carries intent the mechanics alone do not: an
apprentice exists to *work with* a group, not as a standalone or
development-only instance. Its durability is an application property,
not a platform one — a web game and a PWA in the same browser sit at
different points on it — and where it cannot durably maintain a
monotonic index it must mint a fresh group id at every start.
_Avoid_: "client" (too weak — implies no local log or positions);
"raft-of-one" (accurate mechanically, but says nothing about why one
exists)

**Event provenance**:
The 1:n list of **Event positions** a specific copy of an event has
travelled through — the position it was published at, plus one entry
per upstream hop a replicator forwarded it from. Forward-accumulated
only: a copy knows every position upstream of itself and none
downstream, because a group's replicated state must be derivable from
that group's own log. Deliberately *not* a causal-tracing **Link** — a
link references another event, provenance locates this one — so it is
its own concept with its own storage, not a key in the links map.
Carried on the wire as the single JSON-array-valued `es-positions`
header, one element per entry — `{group, index, part, topic,
observed-at, group-observed-at}`. Each entry pairs an **Event
position** with two timestamps, both required: `observed-at`, the observing
group's own receipt reading, and `group-observed-at`, the owning
group's own reading for that position, set once and forwarded
immutably. Both are integer milliseconds since the Unix epoch, like
`es-ingested-at`. An entry travels complete or does not travel. Their
difference is a lag measurement only — never an ordering key, since
the two clocks are unsynchronized.
_Avoid_: `replica-origin` (retired — it framed this as replica-only
metadata carried as a links key, and both halves were wrong); "parent
map" (retired with `4b7f`, superseded by **Link**); "stream position"
(rejected — `stream` already means both the subscribe feed and
replication direction, and the singular misreads a 1:n field).

**Link**:
A named, directed reference from one event to **another** event, in a
per-event map of `link name -> target event id`, carried on the wire as
the single JSON-object-valued `es-links` header. Values are always
bare event ids, always local to the event's own group. Names are
open-ended and application-definable (`audit`, `billing`), with
`physical` and `logical` conventional for causation and `actor` for
attribution — a distinct relationship that shares the same mechanism,
and one a lineage view should render distinctly.
_Avoid_: "parent" (retired with `4b7f` — entries span both causation
and attribution)

**Log-anchored**:
Of a trigger or mechanism: its firing point is a **log position**, not a
wall-clock moment. An ordinary event's `apply()` handler fires the local
action, so every member fires it at exactly the same *state* — applying
entry N means the state machine is precisely post-N, whatever the
member's clock reads or how far behind it is. Routine TTL eviction,
plugin checkpointing, and `recalculateExisting` are all instances.
Timestamps may still be *carried* (a TTL cutoff is a timestamp) — what
makes a mechanism log-anchored is that the timestamp is leader-stamped
into the entry and read from it, never read from the executing member's
clock. Preferred wherever a choice exists, for testability as much as
correctness: wall-clock-anchored behaviour is famously flaky to test,
whereas a log-anchored mechanism is exercised by appending an entry.
_Avoid_: "**the** sweep", "background sweep" as the *name of the
mechanism* — that named the wall-clock-anchored loop ADR 0005 replaced,
and calling the replacement by it hides the change. "Sweep" survives
as an ordinary noun for the aggregate operation a series of chunks
performs ("the sweep advances", "one chunk per sweep"), which has no
better word and implies nothing about what triggers it.
_Opposite_: **wall-clock-anchored**

**Apply-visible state**:
The subset of what a member can reach that `apply()` is permitted to
read: everything that is a deterministic function of the log prefix.
The line is **what the log determined**, not where the bytes physically
live. An event's body and headers arrived through the log, so they are
apply-visible wherever a member happened to store them — including in a
file. Projection state is apply-visible regardless of placement
tier, since a projection write is itself an ordinary event
(`projection-entry.upserted`) demuxed by `apply()`. The one exception
is a **Bypassed write**, which never reaches `apply()`. What is *not*
apply-visible is how this member stored things and what else is
happening to it: paths, mounts, inodes, permissions, size-on-disk,
mtime, storage shape (bundle file, **Pack file** or **Archive** file), the orphan-reaper's
queue, the wall clock, and member name/id. The operative rule for
payloads is **read the event, not the file** — an accessor resolving
from the row and returning body and headers, exposing nothing about the
container, and gated on the row's existence so an evicted-but-unreaped
file is unreadable.
_Avoid_: "local state" (ambiguous — some member-local storage holds
apply-visible content)

**Compaction key**:
The value a publisher puts in an event's `es-compaction-key` header to name
what the event is about. A newer event with the same topic, event kind and
key supersedes an older one, for a subscriber that asks for that. It removes
nothing from the log, and has no connection to **Compact**
(`docs/adr/0036-publishers-name-what-supersedes-with-es-compaction-key.md`).
_Avoid_: "entity id" (`es-id` identifies one event)

## Flagged ambiguities

**"Region" was overloaded across two senses; only one survives as
"region."** It was used to mean both the geographic sense above, and
(elsewhere, extensively) "RAFT group" — e.g. "'Region,' as used throughout
this doc, has really meant 'RAFT group' the whole time." Resolution: the
consensus-unit sense is retired in favor of **Group**; **Region** is
reserved exclusively for the geographic sense going forward. Any future use
of "region" that means a RAFT consensus unit is a bug in the prose.

**"Cluster" was also used to mean "RAFT group," inconsistently with
"instance."** E.g. "cluster topology," "a cluster that's lost quorum" —
the latter is actually imprecise regardless of terminology, since quorum is
a property of a **Group**, not of an **Instance** (an instance can be a
healthy member of one group while another group it belongs to has lost
quorum). Resolution: **Cluster** is retired entirely; occurrences are
replaced by **Group** or **Instance** depending on which was actually
meant in context.

**"Snapshot" was overloaded across two *unrelated* concepts.** The
projected-entity read/write concept (reading and writing a projection) and
RAFT's own internal log-compaction artifact happened to share a name,
despite having nothing to do with each other — one is a public API
resource, the other is a consensus-protocol implementation detail. There
was no real API surface yet to make renaming costly (nothing has shipped),
so resolved cleanly: the projected-entity concept merges into **Projection**
(read and write are the same concept, addressed two ways, not two separate
terms); RAFT's internal mechanism becomes **Checkpoint**. "Snapshot" is
fully retired from this project's vocabulary.

## Example dialogue

> **Dev**: Can one instance be a member of more than one group?
> **Domain expert**: Yes — `rafts=` (one `--group` per group) lists every
> group an instance joins at startup; nothing caps it at one.
>
> **Dev**: So if I say "the cluster lost quorum," what do I actually mean?
> **Domain expert**: You mean a specific *group* lost quorum. The instance
> itself doesn't have a quorum status — it might be a healthy member of
> three other groups at the same time.
>
> **Dev**: And "multi-region deployment"?
> **Domain expert**: That's the geographic sense — spanning physical
> locations. It's related to, but not identical with, how many groups
> exist: one instance in one geographic region can still join several
> groups.
