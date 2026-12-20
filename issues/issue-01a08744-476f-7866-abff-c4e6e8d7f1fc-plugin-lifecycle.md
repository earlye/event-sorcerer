# Plugin lifecycle: fingerprints, fail-stop, and safe transitions

## Context

Spun out of grilling
`resolved-019f8c19-...-event-bundle-mechanism.md` (2026-09-03..09), which
reached it by a long chain: bundles are one RAFT entry -> `apply()`
must be total -> validation splits into two gates -> Gate 2's authz and
topic checks are Atomic-tier projections -> should RBAC, TTL policy,
and the topic registry be *optional* bolt-ons at all? -> if optional,
where is that recorded?

The answer that opened this issue: **not as a policy payload on
`group.created`, but as ordinary events describing plugin lifecycle** —
`group.plugin_loaded`, `group.plugin_configured`,
`group.plugin_disable`, `group.plugin_removed`. A member that sees a
`plugin_loaded` it cannot honor **halts rather than diverging**.

Why this shape rather than a config flag: Atomic-tier validation runs
inside `apply()`, the deterministic replicated state machine. If one
voting member has the RBAC hook and another doesn't, they reach
different outcomes for the same entry and diverge silently. So what is
optional must be a property of the **group**, agreed by every member
and recorded in the group's own log — never per-instance config, and
never a build-time choice. (Unstated in `vision.md` and worth stating:
this implies every member of a group runs a compatible build, since
native Atomic-tier projectors are compiled in at build time.)

Making the plugin set a replicated fact *indexed by log position* is
what keeps `apply()` determinism well-defined across a plugin change:
entries before the load index apply without it, entries after apply
with it. Structurally the same insight that makes RAFT membership
changes safe.

## Fail-stop is principled, not a hack

A member that halts is indistinguishable from a member that crashed,
and RAFT already tolerates crashed members. So suicide is not a new
failure mode — it is an existing one, reused deliberately, in trade for
the one genuinely unrecoverable outcome (silent divergence).

**Two grades of fail-stop, worth keeping distinct:**

- **Recoverable.** A member holding v1 but not v2 applies
  `[plugin_disable{v1}, plugin_enable{v2}]`, hits the enable, cannot
  load, and halts with the transaction rolled back — so it never
  persists the disabled-and-not-replaced state. Install the binary,
  restart, it applies. Costs one member.
- **Permanent, group-destroying.** `plugin_loaded{p}` commits and no
  quorum can honor it. Every member halts as it applies, including any
  fresh member replaying later. It cannot be undone, because undoing
  means committing `plugin_removed`, which needs the quorum just lost.

**Mitigation for the permanent case: a pre-flight.** Members advertise
what they can load (`member.capabilities_announced { plugins: [...] }`)
and `plugin_loaded` is only proposable once a quorum has said yes. The
suggestive parallel: RAFT already uses a two-phase protocol (joint
consensus) for the one *other* change that can destroy a group —
membership. Plugin loading is in the same hazard class and plausibly
wants the same shape.

**Rejected: inspecting entries at append time.** Tempting, since a
follower halting before acking would keep a bad entry from committing
at all. But `publish-path-abuse-mitigation` leans on RAFT's requirement
that log storage be a dumb, unconditional append target, and
content-inspecting followers break that. Halt at apply; let the
pre-flight carry the safety.

## Fingerprints: hash is authoritative, semver is metadata

A fingerprint is name + semver + hash, and the three have different
standing:

- **hash** identifies exact behavior. The only component `apply()` can
  trust.
- **semver** is operator-facing — useful for expressing intent and
  ordering a config migration, and it must *never* drive a
  compatibility decision. "2.0.0 is compatible with 1.x" is a human
  promise, and `apply()` cannot act on a promise.
- **name** is just which plugin.

**The trap in a "do you support fingerprint F?" entry point.** For
replay to be safe, a newer plugin must produce *bit-identical* state
transitions for the entries the old one applied — not merely
compatible behavior. That makes bug fixes the poison: a `2.0.0` that
fixes a `1.2.35` authz bug must *not* claim support, because faithful
replay means reproducing the bug. An author asked "do you support
this?" answers with intent, and intent is almost always "yes, and
better," which is exactly wrong. The entry point is only honest if it
means **"do I contain the code for F,"** never "am I compatible with
F."

**How far back old behavior is needed is bounded by checkpointing, not
by plugin history.** A member that installs a checkpoint taken past a
transition never applies the older entries, so it never needs the old
fingerprint — and openraft already sends a snapshot to a member too far
behind. So the member's logic is not "do I support F?" but: *the log I
would have to replay contains fingerprints I lack -> don't replay,
fetch a checkpoint past that point -> fail-stop only if no peer can
supply one.*

**Genesis replay is the case checkpoints don't save.** A group that
wants to replay from genesis needs plugins carrying every historical
behavior, dispatching on the fingerprint in the log, with `2.0.0`
containing `1.2.35`'s code path verbatim. That population is the same
one opting into never-TTL events and `generational-archival`, so the
escape hatches line up: ordinary groups take the checkpoint route and
plugins carry one behavior; eternal-history groups also accept plugins
that carry all of it.

## `group.checkpoint_requested`: promoting a local RAFT operation

**Verified against openraft 0.9.24** (the vendored version), not
assumed: RAFT itself has no replicated checkpoint — the Raft paper has
each server snapshot independently — and openraft exposes only local
calls, `raft.trigger().snapshot()` and `trigger().purge_log(upto)`.

<a name="log-anchored-trigger"></a>
But this system can promote it: an ordinary event whose `apply()`
handler fires the local trigger. Because apply is ordered, every member
fires it at exactly the same *state* — applying entry N means the state
machine is precisely post-N, whatever the wall-clock time or however
far behind the member was — giving a coordinated checkpoint at a known
log index. That makes a plugin-transition window closable by design
rather than by operational convention.

<a name="convention-worth-naming"></a>
Not a one-off pattern: `events-evict-immediately` already proposes
`events.gc_requested` ("run the eviction loop now, bypassing
throttling"). Same promotion of a local maintenance operation into a
replicated, ordered request. Worth naming as a convention rather than
inventing twice.

**Three verified constraints:**

- **The trigger is fire-and-forget.** `snapshot()` queues an
  `ExternalCommand` and returns; the snapshot builds asynchronously, so
  applying the entry does not mean the checkpoint exists.
- **Calling it inline from `apply()` can deadlock.**
  `send_external_command` awaits a send on RaftCore's channel and
  `apply()` runs inside RaftCore's own loop — it must be spawned.
- **A checkpoint alone doesn't close the window; purge does.** openraft
  sends a follower a snapshot only when it is behind the retained log
  range, and `purge_log` explicitly refuses to purge anything not
  already in a snapshot. Also relevant: `SnapshotPolicy::Never` is a
  valid config, so an operator can switch off the cadence this whole
  argument leans on.

## Removal: disable is the separator that makes it measurable

A naive `member.checkpoint_completed { index }` -> `plugin_removed`
ordering races — arbitrary events commit in between, including ones the
plugin would have affected, so the acknowledged checkpoint is stale by
the time the removal commits. Disabling first fixes it:

```
plugin_disable{p} -> group.checkpoint_requested
  -> { n possibly unrelated events, including ones that would have had
       side-effects from p had it not been disabled }
  -> {per member} member.checkpoint_completed { index }
  -> purge up to the transition
  -> plugin_removed{p}
```

Disabling converts "needed for an open-ended future window" into
"needed only for a closed past window," and only a closed window can be
measured — so events accumulating between the acks and the removal are
harmless by construction. Third appearance of the joint-consensus shape
(an intermediate state both configurations pass through before the old
one retires), which is the argument for building it once rather than
three times ad hoc.

**The acknowledgment protocol is about availability, not safety.**
Safety comes from fail-stop plus hash-identified fingerprints: a member
that must apply an entry requiring a fingerprint it lacks halts and
never diverges. Getting the sequence wrong therefore costs a member,
not correctness — so the protocol need not be airtight to be worth
having. Same for purge: an unpurged log lets openraft replay
pre-disable entries to a lagging member instead of sending a snapshot,
and that member halts. Annoying, not unsafe.

**Concrete requirement: the active plugin set must be serialized into
the checkpoint.** A member installing a checkpoint at index N needs to
know which plugins were active at N, both to load them and to fail-stop
correctly on what follows — and it cannot derive that from the log,
since the log prefix is precisely what the checkpoint replaced. So the
plugin set is replicated state-machine state, not local instance
config.

## Upgrade is an atomic bundle

`[plugin_disable{rbac-v1}, plugin_enable{rbac-v2}]` submitted as one
bundle is one RAFT entry, so no index exists at which neither is active
and no other event can interleave. **This is what removes the need for
a `loaded`/`active` state split** — there is never an overlap window,
so "both active" semantics (intersection for a validation plugin,
conflicting writes for a projection plugin) never have to be defined.

Config belongs in an earlier, ordinary entry: an unenabled plugin's
config has no effect, config migration may be large, and the swap
should stay small. So the full choreography is `plugin_loaded{v2}`
(pre-flighted), `plugin_configured{v2}`, then the atomic
`[disable{v1}, enable{v2}]`, then checkpoint/ack/purge, then
`plugin_removed{v1}`.

This is also the second concrete case in the repo of atomicity being
*required* rather than merely nice, alongside group bootstrap — both
control-plane lifecycle bundles. Under event-at-a-time validation the
enable failing would leave v1 disabled and v2 not enabled: the group
open, persisted.

## Plugin invocation contract

Owned jointly with `event-bundle-mechanism`, which owns the bundle half.

- **The plugin set is frozen for the duration of one entry's apply.**
  Lifecycle events take effect at the entry boundary, never mid-bundle.
  Without this, `[disable{rbac}, ...]` makes disabling authz
  self-authorizing — anyone who can publish a bundle turns rbac off in
  part 0 and sails through the rest.

<a name="plugins-invoked-per-part"></a>
- **Plugins are invoked per-part, with the whole bundle as context** —
  what came before (already applied), what comes after (not yet), and
  the computed resulting plugin set.
- **The core computes the resulting plugin set and supplies it, but
  plugins are not blind to lifecycle events.** Two distinct needs:
  *"what will the set be"* is a derived fact the core should compute
  (otherwise a bundle disabling two validation plugins can have each
  approve on the belief the other survives), while *"may this actor
  perform this administrative action"* is rbac's actual job and needs
  the raw events — e.g. `[disable{rbac}, disable{other1},
  enable{other2}, enable{rbac-v2}]`, where rbac must judge whether
  other1/other2 are configurable under pre-bundle policy and whether
  rbac-v2 is suitable.
- **A plugin's effects must live entirely inside the transaction.**
  Anything outside SQL — touching a file, calling out, mutating
  in-process state — survives a rollback and breaks all-or-nothing.
  Enforceable for WASM by not importing such host functions at apply
  time; for native it's the same trust trade `vision.md` already
  accepts for native projectors.
- **Plugin-load authority is the root of trust; no plugin can defend
  against it.** rbac can ask "am I being replaced?" but never "by
  something at least as strict," having no access to v2's semantics.
  `[disable rbac-v1, enable rbac-v2-that-allows-everything]` is
  unstoppable by rbac. Correct rather than broken — it means whoever
  may publish plugin-lifecycle events is omnipotent over the group.

## Relevant files

- `issues/resolved/resolved-019f8c19-...-event-bundle-mechanism.md` — the grill
  this was spun out of; owns bundles, the two validation gates, and
  `es-atomic-bundle`.
- `issues/issue-019f6762-...-minimal-admin-scoped-authz.md` — where
  plugin-lifecycle publish authority (the root of trust above) must be
  scoped.
- `issues/resolved/resolved-019f80ab-...-events-evict-immediately.md` —
  `events.gc_requested`, the sibling instance of promoting a local
  maintenance operation into a replicated event.
- `issues/resolved-019f80ae-...-generational-archival.md` — the
  never-TTL/eternal-history population that needs genesis replay, hence
  multi-fingerprint plugins.
- `issues/resolved-019f67cd-...-per-group-storage-layout.md` — Atomic-tier
  projections, the execution model plugins participate in.
- `vision.md` (In-process projectors section) — native vs WASM,
  `Extism` as adoptable prior art, the sandboxing/trust argument.
- `event-sorcerer-sdk/src/storage/state_machine.rs` — today's trivial
  identity `apply()`, which has no plugin concept at all.
- openraft 0.9.24 `src/raft/trigger.rs`, `src/config/config.rs` —
  `trigger().snapshot()`, `purge_log(upto)`, `SnapshotPolicy`.
- `issues/deferred/deferred-01a23f93-...-topic-auto-create-plugin-verdicts.md`
  — deferred until this issue lands. A plugin verdict on topic
  auto-create must run in `apply()`, so it needs the replicated plugin
  set, frozen for each entry, that this issue defines.

## Open questions

- Is the "members report a fact as an event; a dangerous transition
  waits for quorum agreement" pattern built once as a general
  mechanism, or ad hoc per transition? Two instances so far
  (`member.capabilities_announced`, `member.checkpoint_completed`),
  both quorum-destroying if got wrong.
- Are RBAC, TTL policy, and the topic registry actually plugins, or
  core with plugin-shaped extension points? Explored but unresolved in
  the parent grill — see its Open / exploratory section, including the
  group-level **governing TTL** proposal (a mandatory default *and*
  ceiling) needed so that "no TTL plugin" doesn't silently become full
  event sourcing, against `vision.md`'s emphatic no-escape-hatch
  stance.
- Does `group.checkpoint_requested` need an acknowledgment
  (`member.checkpoint_completed`) as a general mechanism, given the
  trigger is fire-and-forget and nothing in the log says the checkpoint
  exists?
- Native plugins are compiled in at build time — so what does
  `plugin_loaded` mean for them operationally, and how does a member
  advertise capability for a plugin it can only gain by redeploying?
