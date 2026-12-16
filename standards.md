# Standards

Implementation-level conventions, distinct from `vision.md`'s
architecture/design decisions. This doc is for concrete rules that
apply once code exists — it should stay a short, growing list, not a
second design document.

## API URL shape

`{domain}/{version}/{path}` — e.g. `/events/v1/{group}`,
`/topics/v1/{group}/{topic}/entry/{id}` — not `{version}/{domain}/{path}`.
Versioning per-domain, rather than one shared version for the whole
API, keeps each bounded context independently evolvable.

## Naming design tiers/alternatives

Give a fixed set of design alternatives short, descriptive names, not
numbered "Option N" labels (e.g. `vision.md`'s in-process-projector
placement tiers are `Atomic`/`Durable-Relayed`/`External`, not "Option
1/2/3"). A number carries no meaning on its own and forces a reader —
especially one context-switching back into a doc after time away — to
hold a lookup table in their head just to follow the prose.

## Wire header namespace: `es-` prefix

Every event-sorcerer-specific HTTP/WebSocket/MIME-part header is
prefixed `es-` (`es-event-kind`, `es-id`, `es-topic`, `es-links`) —
not the generic `X-` convention, which RFC 6648 deprecated
specifically for signaling "unstandardized"; this is ordinary
project-specific namespacing, distinguishing our headers from standard
HTTP/MIME ones (`Content-Type`, `Content-Length`) appearing in the same
request or part. Chosen short over `event-sorcerer-` given how much
repeated per-header overhead a many-part bundle on a high-volume topic
could otherwise accumulate.

## Patching forked dependencies

When a forked dependency needs a change, patch it via
[NQAF](https://github.com/earlye/nqaf) — maintain a set of prompts
describing the intended change rather than a hand-maintained diff, so
upstream releases can be re-mirrored cleanly and the change re-applied
with AI assistance instead of resolving merge conflicts. Not a
hand-rolled patch file or a long-lived divergent branch.

Fork drift against upstream is handled by `nqaf`'s mirror-then-reapply
mechanism, not left as an implicit maintenance burden: mirror pulls a
clean upstream copy into the fork's remote, then re-apply tries a plain
merge first, falling back to resetting to fresh upstream and replaying
the fork's own recorded patch prompts through an agent to reconstruct
its changes from scratch.

### Vendored dependency: Turso

`turso`/`turso_core` (per `vision.md`'s `fab8` storage-engine
discussion) is actually depended on now — see the RAFT log/state
machine storage layer in `event-sorcerer-sdk/src/storage/` — pulled from
`github.com/earlye-forks/turso` (a fork of `tursodatabase/turso`), not
the upstream repo directly. The fork exists so that if any of the
BETA-stage caveats already flagged in `vision.md` (missing `synchronous`
pragma modes, no `wal_autocheckpoint`/`journal_size_limit`) turn into
real blockers, a fix can be applied and used immediately, then upstreamed,
rather than waiting on turso's own release cadence.

`nqaf`'s mirror/reapply mechanism above is proven so far on one other
dependency, not yet wired up for this fork specifically — wire it up
here too rather than let this fork be the one-off exception.

### Unverified engine claims go in `turso-conformance`

Any behaviour this project depends on but has not confirmed in
`earlye-forks/turso` gets an executable test in the `turso-conformance`
crate — one test per claim, each independently red or green. The crate
is a workspace `exclude`, not a member, so `cargo test` at the root
never builds it and a still-unmet claim cannot block unrelated work;
it is run deliberately (`cargo test --manifest-path
turso-conformance/Cargo.toml`) and is expected to be red until the
claim holds. That red set *is* the NQAF backlog — see
`docs/adr/0003-turso-conformance-crate.md` for why deliberately-red
and excluded, rather than a green characterization test or a red
workspace member.

Two tiers inside the crate, because "red" has to be readable:

- **Smoke** — must always be green. The engine opens, and the turso
  revision resolved in `turso-conformance/Cargo.lock` equals the one
  in the workspace `Cargo.lock`. The workspace pins turso by bare
  `git =` URL with no `rev`, and an excluded crate resolves its own
  lock independently, so without this check a green suite can attest a
  property of a revision the product does not use.
- **Claims** — one test per unverified behaviour, red until it holds.

Smoke green with claims red is a healthy known issue. Smoke red, or
zero tests reported at all (a compile failure), is rot in the suite
itself and needs fixing before any claim result means anything.

Run it with `just conformance`. It is deliberately not part of
`just test`, so a red claim never blocks the ordinary gate.

CI runs it too, as the non-blocking `conformance` job in
`.github/workflows/ci.yml`, and reports the two tiers differently.
Smoke red, or zero smoke tests run, turns the check red. A red claim
leaves the check green and shows up as a warning annotation and a line
in the job summary that names the claim. Keep it that way: a red check
invites someone (or an agent watching the PR) to "fix" engine
behaviour in the fork. The blocking `test` job runs
`just check-turso-pin`, which compares the turso revision in the two
lockfiles without compiling, so revision drift fails the PR.

Two mechanics worth not rediscovering. The crate carries an empty
`[workspace]` table of its own: the root manifest's `exclude` is not
sufficient by itself, because cargo walks *up* from the crate
directory, and a git worktree under `.claude/worktrees/` sits inside
the main checkout, so cargo finds that repo's manifest and errors with
"current package believes it's in a workspace when it's not." And
every claim needs a **control** that must fail — e.g. two transactions
writing the *same* row, which must conflict. Without it a green claim
is unfalsifiable: it could equally mean the probe never actually
overlapped and the behaviour was never exercised.

<a name="verified-turso-revision"></a>
As of 2026-11-27 every current claim (MVCC conflict granularity,
`ON DELETE CASCADE`, savepoint `ROLLBACK TO`, the bounded eviction
chunk, the `WITH RECURSIVE` chain-delete chunk in
`claim_recursive_cte_chain_delete`) passes against turso `ff6103c3`,
so the suite is fully green and holds no open NQAF asks. turso's
`COMPAT.md` still lists `WITH RECURSIVE` as unsupported; that row is
out of date for this revision. The suite stays in place as the
regression guard for NQAF re-mirrors, which reconstruct fork changes
lossily and could silently drop a behaviour the product depends on.

<a name="cite-by-anchor-not-line"></a>
## Cross-document citations: anchors, not line numbers

These docs cite each other constantly, and line numbers rot silently —
editing a file invalidates every reference into it, including
references in that same change. The
`resolved-01a09fd3-...-ttl-eviction-determinism.md` branch did this to
itself three times before noticing, and a stale range is worse than no
citation: it reads as verified and points at the wrong text, sometimes
at text arguing the opposite.

**Markdown targets get a named anchor.** Place
`<a name="kebab-case-name"></a>` on its own line, blank line above,
immediately before the paragraph or block it names:

```md
<a name="grace-period"></a>
**Genuinely hard, unresolved question, not assumed: ...**
```

Cite it as `resolved-019f80ae-...#grace-period`. Name the anchor for the
**claim**, not the location, so renaming one signals a change in
meaning rather than a change in position. `<a name>` rather than
`<a id>` is the longer-established form on GitHub; both render as
nothing.

The rendered hyperlink is the lesser benefit. The primary consumer is
whoever opens the raw file, and `grep -n 'name="grace-period"'` is the
operation that survives edits — which a line range is precisely unable
to do.

**Code targets get a sha, a symbol, or both**, since source cannot
carry an anchor without littering it. The two forms answer different
questions and the choice is about intent:

- `state_machine.rs:205-209@5e65538` — **evidentiary**: "this is what I
  read." Permanent, verifiable with `git show 5e65538:path`, and the
  same thing GitHub's `y` permalink produces. The right default for a
  claim resting on specific code.
- `state_machine.rs apply()` — **navigational**: "read the current
  implementation." Tracks edits, which the sha form deliberately does
  not.

**The default for our own code is both:**
`state_machine.rs apply() :205-209@5e65538`. The reader gets the lines
that the author read and the symbol to find today's version. Use the
symbol alone only when the citation points at a whole function or
type rather than at particular lines. The failure mode to avoid is a
reader following an evidentiary citation expecting current code.

**Code in another repository** puts the repository name and its sha
first: `turso@<turso-sha>:core/storage/pager.rs:3114-3140`. The name
comes first so that nobody looks the sha up in this repository. For
turso, the sha is the `turso_core` revision in `Cargo.lock` at the
commit that introduced the citation. Citations in `turso-conformance/`
read `turso-conformance/Cargo.lock` instead; `just check-turso-pin`
keeps the two equal. These citations are always evidence, so they
have no symbol form.

**Code from a crates.io dependency** uses the crate and its version:
`openraft@0.9.24:src/core/sm/worker.rs:43-55`. Take the version from
`Cargo.lock` at the commit that introduced the citation. A published
version cannot change, so it is as permanent as a sha.

**Text that mentions a line number without citing it**, such as a
quoted old citation, a grill log entry or a panic location, ends with
a marker: `<!-- not-a-citation -->` in markdown, `// not-a-citation`
in Rust. Pasted output goes in a code block instead, because code
blocks are exempt.

**Resolved issues** are a record of what their author read. Pin their
code citations to the sha that was current when the citation was
written, and keep the line numbers. If you convert the citations in a
resolved file after the fact, add a short note at the bottom of the
file that says so.

**Ordering constraint:** a sha cannot be cited before it exists, so
**the target commits first and the reference second** — split the work
across two commits where one change would otherwise contain both. A PR
that cites its own commits must be merged with a merge commit, because
a squash or rebase merge leaves those shas unreachable.

`just check-citations` enforces these forms. It scans markdown outside
code blocks and `//` comments in Rust. It skips the citations in this
file, but the anchors that this file defines still count as targets.
It fails on:

- a line-number citation without `@<sha>`. The file name may end in
  md, rs, toml, ts, py, yml, yaml, sh, lock, json, sql or c, or be a
  short form such as `ADR 0005` or an issue's description. A symbol
  followed by `:N` (`apply() :205`) and any backticked `:N` count too.
  A citation that starts with any `<word>@<ref>:` prefix is into
  another repository and passes.
- a line number written as prose (`~line 843`).
- a `file.md#anchor` with no matching `name="anchor"`. The file part
  may also be shortened with `...` or be an issue's description. A
  bare `#anchor` fails when no markdown file defines it, if it is
  kebab-case or backticked. That includes GitHub heading links such as
  `[toc](#some-heading)`. Anchors and their definitions must be
  kebab-case. Use a bare `#anchor` only for an anchor in the same
  file. For another file, name it (`vision.md#two-ttls`).
- a sha that is not a commit in this repository.
- a code fence that is never closed.
- two ADRs in `docs/adr/` that share a 4-digit number, so that a plain
  `ADR NNNN` citation names one ADR.

It runs as the `citations` job in CI. A failure turns the PR red and
should be treated as blocking, although GitHub does not enforce it on
this repository's plan.

## Rust: background task cancellation

Prefer `tokio::task::AbortHandle` over holding a bare `JoinHandle`
purely to call `.abort()` on it later. `AbortHandle` cancels a task
without needing to hold or await its join result, which matters for
long-lived background loops (RAFT heartbeats, replication loops)
spawned and torn down independently of whatever spawned them.
