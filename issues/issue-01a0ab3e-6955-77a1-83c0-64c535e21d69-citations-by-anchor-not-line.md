# Convert remaining line-number citations to the anchor/sha convention

## Context

`standards.md` now carries a **Cross-document citations: anchors, not
line numbers** section, added in PR #12. PR #12 converted only the
citations whose *target* file was already in its own diff, because
inserting anchor lines shifts line numbers and would have broken any
citation into that file it was not also converting. Everything else
still uses line ranges.

**The rot is demonstrated, not hypothetical.** Over PR #12's six
self-review rounds, three separate citations went stale *because of
edits made in that same PR* — each time pointing at plausible-looking
but wrong text, and once at a paragraph arguing the opposite of the
claim it was cited for. A stale range is worse than no citation,
because it reads as verified.

The convention, in brief:

- Markdown targets get `<a name="kebab-case"></a>` on its own line
  before the block they name, cited as `file.md#kebab-case`. Named for
  the **claim**, not the location.
- Code targets take a sha, a symbol, or both, chosen by intent:
  `:205-209@5e65538` is evidentiary ("what I read", permanent,
  `git show`-able); `apply()` is navigational ("the current
  implementation", tracks edits).
- A sha cannot be cited before it exists, so **the target commits
  first, the reference second**.

## Scope

Files still carrying line-range citations after PR #12:

- `docs/adr/0004-one-shared-event-store-table-per-group.md`
- `issues/issue-019f67cd-...-per-group-storage-layout.md`
- `issues/issue-019f6bef-...-global-per-group-event-store.md`
- `issues/resolved/resolved-019f8c19-...-event-bundle-mechanism.md`
- `issues/issue-01a08ebe-...-zero-copy-event-payload-path.md`
- `issues/issue-01a093bf-...-large-entry-replication-instability.md`
- `issues/issue-01a09fd3-...-file-backed-bundle-storage.md`
- `issues/resolved/resolved-019f628c-...-sdk-mountable-raft-router.md`
- `issues/resolved/resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`

Plus the residue in files PR #12 did touch, whose *targets* were out of
its diff: `docs/adr/0005-...`,
`issues/resolved/resolved-01a09fd3-...-ttl-eviction-determinism.md`,
`issues/issue-019f80ae-...-generational-archival.md`,
`turso-conformance/tests/claim_bounded_eviction_chunk.rs`.

**Three citations are already known-wrong** and are the concrete reason
this is worth doing rather than a tidy-up:

- `docs/adr/0004-...:9`
- `issues/issue-019f67cd-...:230`
- `issues/resolved/resolved-019f76f4-...:58`

All three cite `state_machine.rs:202` for `apply` being `&mut self`.
`:202` is `applied_state()`'s closing `Ok((last_applied_log,
last_membership))`; `apply()` is `:205` and the `self.conn.lock().await`
that actually serialises it is `:209`. The claims they make are correct
— only the line moved.

## Ordering constraint

**Blocked on PR #12 merging.** Anchors inserted into `vision.md`,
`generational-archival.md` and `events-evict-immediately.md` shift line
numbers in exactly the files #12 modifies, so doing this first
guarantees conflicts, and doing it on a branch off `main` concurrently
guarantees them too.

## Next steps

- Wait for #12.
- Per target file: check for citations into it from outside the batch
  before inserting anchors, since that is the failure this convention
  exists to prevent. `grep -rn '{target-slug}[^ ]*:[0-9]'` is the check
  PR #12 used.
- Anchor names should match the claim, so reuse the nine already
  defined (`grace-period`, `two-ttls`, `placement-tiers`,
  `conditional-ordering-guard`, `projection-writes-are-events`,
  `the-proposal`, `atomic-tier-argument`, `gc-requested`,
  `group-bootstrap-metadata-projections`) rather than inventing
  synonyms.
- After converting, verify every referenced anchor resolves — compare
  the set of `#anchor` references against the set of `name="anchor"`
  definitions.

## Relevant files

- `standards.md` — the convention this implements, added by PR #12.
- `issues/resolved/resolved-01a09fd3-...-ttl-eviction-determinism.md` —
  the worked example: nine anchors, 21 converted citations, four
  sha-pinned code citations.

## Blocked by

- PR #12 (`earlye/362474e168a1/ttl-eviction-determinism`) — must merge
  first; see **Ordering constraint**.

## Grill Log

### 2026-11-25

- Q: PR #12 merged on 2026-09-16, so what does this work wait for now? — A:
  `earlye/57373c478240/single-turso-db-per-group`. That branch rewrites
  `state_machine.rs`, `log.rs`, `demux.rs` and `turso_db.rs`, which are the
  targets of most of the navigation citations. It also edits four of the
  markdown files with the most citations. Converting first would cause
  conflicts, and its merge would re-break the converted citations. It is
  expected to land within minutes, so do the whole conversion in one pass
  after it merges.
- Q: How should citations in `issues/resolved/*` be handled, given that
  those files are a historical record? — A: Code citations keep their line
  numbers and get pinned to the sha that was current when the issue was
  resolved (`:N-M@<sha>`, found with `git log` on the citing file). If the
  line was already wrong at that sha, correct the line number too. Markdown
  citations become anchors, as in open files. Each resolved file that
  changes gets a short note at the bottom saying that its citations were
  converted to the anchor/sha convention afterwards, and linking to this
  issue. Rejected: leaving resolved files frozen, because that leaves the
  known-wrong `resolved-019f76f4:58` in place. Also rejected: converting
  them to symbol citations that follow the current code, because that
  rewrites what the author actually read.
- Q: In open issues and ADRs, which form should citations into our own
  code take? — A: Both forms by default, e.g. `log.rs append() :52@<sha>`.
  Use the symbol alone only when the citation points at a whole function
  or type rather than particular lines. Rejected: judging the intent of
  each of the ~130 citations, because a reviewer can't easily check those
  judgments. Also rejected: symbol only, because it loses the evidence of
  what the author read. To recover the sha, use `git log -S` on the citing
  line to find the commit that introduced it, then cite main as of that
  commit. (I proposed this rule alongside option 1. The user answered "1"
  and didn't object to the rule.)
- Q: How should we cite upstream turso code (~40 citations), given that
  turso isn't in our repo and the pin changed in PR #21? — A:
  `turso@<turso-sha>:core/storage/pager.rs:3114-3140`. The turso sha comes
  from `Cargo.lock` as of the commit that introduced the citation. Put the
  repo name in front so that nobody looks up the sha in our repo. These
  citations are always evidence, so they get no symbol form. Add a
  sentence to `standards.md` describing this form for citations into
  other repos. Rejected: an indirect "turso pin as of our commit X" form,
  because it takes two steps to reconstruct. Also rejected: re-reading
  every citation against today's `ff6103c3`, because that changes what the
  author actually read.
- Q: Should this PR add a check that stops new line-number citations from
  appearing? — A: Yes. Add a `just check-citations` recipe and run it as
  its own blocking job in `.github/workflows/ci.yml`, separate from the
  `test` job. It fails on:
  - a `name.(md|rs|toml):N` citation without `@<sha>`;
  - a `file.md#anchor` reference with no matching `name="anchor"`
    definition;
  - a cited sha that doesn't exist (`git cat-file -e`). This needs
    `fetch-depth: 0`. `turso@<sha>` citations are skipped, because those
    shas live in the fork.

  It scans `*.md` files and comments in `*.rs` files. `standards.md` and
  code blocks are exempt, because they hold the examples. Use grep/awk
  with no compiling, in the style of `check-turso-pin`. Rejected: a
  non-blocking warning, because warnings get ignored. That is how about
  160 new line-number citations got in after the convention landed.
- Q: How should text that mentions a line number without being a
  citation (quoted old citations, grill logs, panic locations) get past
  the check? — A: For now, an opt-out marker at the end of the line:
  `<!-- not-a-citation -->` in markdown, `// not-a-citation` in Rust.
  Pasted output goes in code blocks, which are already exempt. Rejected:
  a list of exempt files, because it lets later real citations in those
  files through. Also rejected for now: block markers. **Alternative to
  remember:** turn it around and give citations an explicit prefix, such
  as `citation:file.rs:32@<sha>`. The check would then validate only
  prefixed text, and anything else that looks like `file:N` would be
  plain text. That makes citations unambiguous and removes the need for
  opt-out markers. It also requires every citation to carry the prefix,
  so the check would have to catch unprefixed ones some other way, or
  accept that it misses them.
- Q: How should the PR be structured? — A: One PR, with commits in
  dependency order:
  1. `standards.md` additions;
  2. anchors in the target markdown files;
  3. one commit per citing file, converting its citations;
  4. last, the `check-citations` recipe and CI job.

  Rejected: two PRs (the check non-blocking first, then the conversion),
  because each PR would have to re-check citations into files that the
  other one moved. Accepted consequence: once the check is on main, any
  open branch that still has old-style citations fails CI the next time
  it merges main.
