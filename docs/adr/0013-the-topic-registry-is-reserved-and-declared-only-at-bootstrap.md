# The topic registry is reserved, and only the bootstrap bundle can declare it

The topic registry is the projection type that `topic.created` and
`topic.changed` maintain. Its name is `es_topics`, and its table is
`es_topics_projections`, which follows the same `{type}_projections`
mapping as every other projection type. The `es_` prefix is reserved
for core names, and `es_topics` is the one exception. A
`topic.created { name: "es_topics", asProjection: true }` is Applied
only when an earlier part of the same bundle is an Applied
`group.created`. Everywhere else it is Rejected. In practice, that
means only a group's bootstrap bundle can declare the registry.

We chose this over the earlier design, where the registry was an
ordinary topic named `topics`. Under that design, any user could take
the name `topics` first, and a group could declare the registry at any
point in its life. Declaring it late would leave the registry without
rows for every topic created before it, unless a backfill rebuilt
them, and a backfill would be another long chunked job like TTL
recalculation. Reserving the name stops users from squatting on it.
Restricting the declaration to bootstrap means that a group's registry
is either complete from log index one or absent for the group's whole
life.

The check uses the bundle, not a persistent flag. Gate 1 looks for a
`group.created` part earlier in the same bundle and rejects early,
but its answer is only advisory. `apply()` makes the decision: while
it applies one entry, it keeps a flag that an Applied `group.created`
part sets, and the flag ends when that entry is done. Every member
therefore reaches the same outcome, and nothing needs to be
checkpointed.

## Consequences

- The registry stays optional per group, but the choice is made at
  bootstrap and is final. A group that bootstraps without it can never
  have projection types, because `asProjection: true` is Rejected when
  no registry is loaded.
- This narrows ADR 0006 ("the bootstrap bundle is operator policy")
  for one event. The operator still decides whether the registry
  exists, but only the bootstrap bundle can carry that decision.
