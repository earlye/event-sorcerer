# The topic registry is reserved, and only the bootstrap bundle can declare it

The topic registry is the projection type that `topic.created` and
`topic.changed` maintain. Its name is `es_topics`, and its table is
`es_topics_projections`, which follows the same `{type}_projections`
mapping as every other projection type. The `es_` prefix is reserved
for core names, so no user projection type may use it; `es_topics` is
the only projection type under that prefix. A
`topic.created { name: "es_topics", asProjection: true, ... }` is Applied
only in the group's first application entry, which is normally its
bootstrap bundle. Everywhere else it is Rejected. An application entry
is a RAFT entry that carries a bundle. Blank entries and membership
entries are not application entries, so the entries that
`initialize()` and leader elections write do not count.

Amended by `docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md`:
the registry is now `es.topics`, in the core's namespace `es`, and its
table is `"es.topics_projections"`, a quoted identifier. The `es_`
prefix stays reserved, to protect core table names such as
`es_events`. The rest of this ADR still says `es_topics`; read it as
`es.topics`.

We chose this over the earlier design, where the registry was an
ordinary topic named `topics`. Under that design, any user could take
the name `topics` first, and a group could declare the registry at any
point in its life. Declaring it late would leave the registry without
rows for every topic created before it, unless a backfill rebuilt
them, and a backfill would be another long chunked job like TTL
recalculation. Reserving the name stops users from squatting on it.
Restricting the declaration to the first entry means that a group's
registry either is declared in its first entry or is absent for the
group's whole life. Parts of the first entry placed before the
`es_topics` part are applied while no registry is loaded, so they get
no row; the dev bootstrap bundles therefore declare the registry
directly after `group.created`.

The check uses a persistent fact. When `apply()` finishes the group's
first application entry, it writes the key `bootstrapped` to
`es_group_config`, with that entry's log index as its value. A
declaration of `es_topics` is Applied only while that key is absent,
that is, only inside the first entry. The fact is written whatever the
entry contained: an entry that declares no registry, that does not
decode, or whose parts are all Rejected still writes it, because the
rule is that the registry may be declared only in the first entry, not
in the first entry that succeeds. It is written in the same transaction
as the entry, and outside the entry's savepoint, so an `es-atomic`
rollback does not remove it. Replaying the entry writes the same value
again. A `group.configured` cannot set the key. Checkpoints carry
`es_group_config`, so a member that installs a checkpoint has the fact
too. Every member therefore reaches the same outcome.

Gate 1 does not check the declaration. Whether a bundle becomes the
first application entry depends on what else reaches the log before
it, which the leader cannot know when it validates the bundle. Gate 1
checks only that the topic control events' bodies decode.

An earlier version of this ADR keyed the rule on an Applied
`group.created` earlier in the same entry, with a flag that lasted for
one entry. That left two gaps. A group bootstrapped without
`group.created`, which ADR 0006 allows, accepted a later client bundle
of `group.created` followed by the declaration. And once a TTL evicted
the bootstrap `group.created`, a resubmitted one was no longer a
Duplicate, so the same bundle was Applied. The persistent fact closes
both gaps. Keeping `group.created` forever with an infinite TTL was
also considered and rejected: the governing TTL is a ceiling on every
event, and an infinite TTL would not close the first gap.

## Consequences

- The registry stays optional per group, but the choice is made in
  the group's first application entry and is final. A group whose
  first entry does not declare the registry can never have projection
  types, because `asProjection: true` is Rejected when no registry is
  loaded.
- This narrows ADR 0006 ("the bootstrap bundle is operator policy")
  for one event. The operator still decides whether the registry
  exists, but only the first entry can carry that decision.
- Nothing guarantees that the bootstrap bundle is the first
  application entry. After `initialize()`, `api` waits for a leader
  and then submits the bundle, and the group's write routes are
  already served during that wait. If another member wins the first
  election, the submission is refused, and the operator must submit
  the bundle again through that member's write route, which widens the
  window. Either way, a client write that commits first
  becomes the first entry, and the bootstrap bundle's declaration of
  the registry is then Rejected. `spawn_bootstrap` then ends with an
  error, and `/cluster/{group}/init` logs a warning. The group then has no registry for its whole
  life. The TTL and evict loops do not cause this: they propose an
  entry only when the store holds an expired row or an ongoing purge,
  and a new group holds neither.
- A group whose entries were applied by a build without this fact has
  no `bootstrapped` key, so its next application entry counts as its
  first, and may declare the registry. Members must all run a build
  with the fact before such a group applies another entry, or their
  `es_group_config` tables differ.
