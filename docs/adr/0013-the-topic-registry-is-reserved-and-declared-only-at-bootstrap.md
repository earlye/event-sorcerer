# The topic registry is reserved, and only the bootstrap bundle can declare it

The topic registry is the projection type that `topic.created` and
`topic.changed` maintain. Its name is `es_topics`, and its table is
`es_topics_projections`, which follows the same `{type}_projections`
mapping as every other projection type. The `es_` prefix is reserved
for core names, so no user projection type may use it; `es_topics` is
the only projection type under that prefix. A
`topic.created { name: "es_topics", asProjection: true }` is Applied
only when an earlier part of the same bundle is an Applied
`group.created`. Everywhere else it is Rejected. In practice, for a
group whose bootstrap bundle carries `group.created`, only that bundle
can declare the registry (see the last two Consequences for the
exceptions).

We chose this over the earlier design, where the registry was an
ordinary topic named `topics`. Under that design, any user could take
the name `topics` first, and a group could declare the registry at any
point in its life. Declaring it late would leave the registry without
rows for every topic created before it, unless a backfill rebuilt
them, and a backfill would be another long chunked job like TTL
recalculation. Reserving the name stops users from squatting on it.
Restricting the declaration to bootstrap means that, when the bootstrap
bundle carries `group.created` and it stays stored, a group's registry
either is declared in its first entry or is absent for the group's
whole life. Parts of
the bootstrap bundle placed before the `es_topics` part are applied
while no registry is loaded, so they get no row; the dev bootstrap
bundles therefore declare the registry directly after `group.created`.

The check uses the bundle, not a persistent flag. Gate 1 looks for a
`group.created` part earlier in the same bundle and rejects early,
but its answer is only advisory. `apply()` makes the decision: while
it applies one entry, it keeps a flag that an Applied `group.created`
part sets, and the flag ends when that entry is done. Every member
therefore reaches the same outcome, and nothing needs to be
checkpointed.

## Consequences

- The registry stays optional per group, but the choice is made at
  bootstrap and is final while the bootstrap `group.created` stays
  stored. A group that bootstraps with `group.created` but without the
  registry can then never have projection types, because
  `asProjection: true` is Rejected when no registry is loaded.
- This narrows ADR 0006 ("the bootstrap bundle is operator policy")
  for one event. The operator still decides whether the registry
  exists, but only the bootstrap bundle can carry that decision.
- The rule holds only for groups whose bootstrap bundle carries
  `group.created`. ADR 0006 also allows a group to bootstrap with no
  bundle, or with a bundle that omits `group.created`. Nothing refuses
  a `group.created` on the ordinary write path, so in such a group the
  first client to submit `group.created` followed by the `es_topics`
  declaration in one bundle declares the registry, and topics created
  before that get no row. Closing this gap needs a persistent fact that
  `apply()` can read; this ADR does not add one.
- The rule also holds only while the bootstrap `group.created` stays
  in the event store. Once a TTL evicts it, whether its own `es-ttl`
  or the governing TTL, a resubmitted `group.created` is no longer a
  Duplicate, and the same gap opens.
