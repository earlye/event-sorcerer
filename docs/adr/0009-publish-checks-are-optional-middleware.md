# Publish-path checks are optional middleware above the SDK, not SDK enforcement

Several event kinds are produced only by the cluster itself:
`events.ttl_chunk`, `projection-entry.ttl_chunk`, `events.evict_chunk`,
`events.evict_progress`, `events.evict_completed`,
`topic.ttl_recalc_chunk` and `topic.ttl_recalc_completed`. A client that
publishes one of them can evict data early or fake a purge's or a TTL
recalculation's record.
The obvious place to refuse them is the SDK's write path, so that the
check runs for everyone. We decided against that. Checks on what a
client may publish (which event kinds are allowed, and later which
roles may publish what) live in optional layers that wrap the SDK, in
the way that HTTP middleware wraps a handler. The `api` crate decides
which of these layers to include.

The reason is that not every deployment needs them. When the whole
ecosystem runs in a trusted environment (game state, for example),
nothing untrusted reaches the write path, and the cost of checking
every part of every bundle may matter for performance. Leaving the
layer out should be possible without forking the SDK.

## Considered options

- **Refuse the internal kinds in the SDK's `submit()`**, which client
  bytes pass through and the internal loops do not. This was rejected
  because it puts the cost on every deployment, including trusted
  ones, and it mixes policy into the SDK.
- **Refuse them in `submit_bundle`, with a separate entry point for
  the internal loops.** This was rejected for the same reason, and
  because it changes more code.

## Consequences

- Code that embeds the SDK and calls `submit()` or `submit_bundle()`
  directly can publish internal kinds. The SDK documents this on both
  functions instead of refusing those kinds.
- Authorization (`issue-019f6762-...-minimal-admin-scoped-authz.md`)
  follows the same shape: the SDK may define the `SecurityContext`
  type, but a wrapping layer accepts and enforces it.
- The kind check is written as an allow-list of the kinds that a
  client may publish, not as a list of refused kinds.
