# Convert remaining line-number citations to the anchor/sha convention

## Context

`standards.md` has a section called **Cross-document citations:
anchors, not line numbers**. PR #12 added it. PR #12 converted only the
citations whose *target* file was already in its own diff. It left the
rest alone because inserting anchor lines shifts line numbers, which
would have broken any citation into that file that it was not also
converting. Every other citation still uses line ranges.

**The rot is demonstrated, not hypothetical.** Over PR #12's six
self-review rounds, three citations went stale *because of edits made
in that same PR*. Each one then pointed at plausible-looking but wrong
text, and one pointed at a paragraph that argued the opposite of the
claim it was cited for. A stale range is worse than no citation,
because it reads as verified.

Since PR #12, about 160 new line-number citations have been added. No
check stopped them, which is why this issue now adds one.

The convention, in brief:

- Markdown targets get `<a name="kebab-case"></a>` on its own line
  before the block that they name. They are cited as
  `file.md#kebab-case`. The anchor is named for the **claim**, not the <!-- not-a-citation -->
  location.
- Code targets take a sha, a symbol, or both, depending on intent.
  A sha-pinned line citation is evidentiary: it says "this is what I read", it
  is permanent, and `git show` can display it. `apply()` is
  navigational: it says "read the current implementation", and it
  follows edits.
- A sha cannot be cited before it exists, so **the target commits
  first and the reference second**.

The worked example in `standards.md` uses `apply()` at `:205-209`. <!-- not-a-citation -->
Those were the lines of `apply()` and its `self.conn.lock().await` at
`5e65538` (PR #10, 2026-09-12). `standards.md` pinned that example to
`a27352f`, which does not exist in this repository; it probably came
from a branch that was squashed. Step 1 changed it to `5e65538`.

PR #23 (single-turso-db-per-group) rewrote `state_machine.rs`. On
current `main`, `apply()` is at lines 222-231. It no longer calls
`self.conn.lock().await`. Instead it calls `self.db.begin().await` at
line 226, and `Handle::begin()` in `turso_db.rs` takes the connection
mutex.

## Scope

This inventory was taken on 2026-11-25, on `main` after PR #23 merged
(`623c6b7`). It counts line-number citations in `*.md` files outside
code blocks and in comments in `*.rs` files. It excludes `target/`,
`.git`, the examples in `standards.md`, and this issue. It matches both
`name.(md|rs|toml):N[-M]` and the shortened forms without an extension,
such as `events-api:162-177` or `issue-019f67cd-...:185-209`. <!-- not-a-citation -->

There are **247 citations: 119 in open files and 128 in resolved
files.** None of them carries a sha yet.

| Target kind                        | Open | Resolved | Total |
| ---------------------------------- | ---: | -------: | ----: |
| Our own code (`.rs`, `Cargo.toml`) |   74 |       41 |   115 |
| Markdown in this repo              |   32 |       32 |    64 |
| Upstream turso                     |   11 |       49 |    60 |
| Upstream openraft                  |    2 |        4 |     6 |
| Upstream multer                    |    0 |        2 |     2 |

Turso citations are the ones into paths such as
`core/storage/pager.rs`, `core/storage/wal.rs`,
`core/storage/sqlite3_ondisk.rs`, `core/storage/journal_mode.rs`,
`core/lib.rs`, `core/connection.rs`, `core/statement.rs`,
`core/io/*.rs`, `core/vdbe/mod.rs`, `core/translate/mod.rs` and
`sqlite/parser/src/parser.rs`. Many of them drop the `core/` prefix.

**Open files** (119 citations in 14 files):

| Citations | File | Own | Markdown | Turso | openraft |
| --: | --- | --: | --: | --: | --: |
| 41 | `issues/issue-019f6760-...-multi-group-instantiation-routing.md` | 31 | 10 | | |
| 32 | `issues/issue-01a0c184-...-retire-instance-flag.md` | 28 | 3 | | 1 |
| 9 | `turso-conformance/tests/claim_checkpoint_failed_is_durable.rs` | | | 9 | |
| 9 | `issues/issue-01a09fd3-...-file-backed-bundle-storage.md` | 3 | 6 | | |
| 8 | `docs/adr/0005-log-driven-ttl-eviction.md` | | 6 | 2 | |
| 5 | `docs/adr/0006-group-bootstrap-is-an-operator-supplied-bundle.md` | 2 | 3 | | |
| 5 | `issues/resolved/resolved-01a210ce-...-raft-log-json-payload-encoding.md` | 5 | | | |
| 3 | `docs/adr/0007-group-creation-requires-peer-agreement.md` | 2 | | | 1 |
| 2 | `issues/resolved-019f80ae-...-generational-archival.md` | | 2 | | |
| 1 | `vision.md` | | 1 | | |
| 1 | `turso-conformance/tests/claim_bounded_eviction_chunk.rs` | | 1 | | |
| 1 | `docs/adr/0004-one-shared-event-store-table-per-group.md` | 1 | | | |
| 1 | `issues/issue-019f67cd-...-per-group-storage-layout.md` | 1 | | | |
| 1 | `issues/resolved/resolved-01a093bf-...-large-entry-replication-instability.md` | 1 | | | |

**Resolved files** (128 citations in 8 files):

| Citations | File | Own | Markdown | Turso | Other upstream |
| --: | --- | --: | --: | --: | --: |
| 93 | `issues/resolved/resolved-01a0c5c3-...-single-turso-db-per-group.md` | 34 | 8 | 47 | 4 openraft |
| 19 | `issues/resolved/resolved-01a09fd3-...-ttl-eviction-determinism.md` | | 17 | 2 | |
| 7 | `issues/resolved/resolved-019f8c19-...-event-bundle-mechanism.md` | 3 | 4 | | |
| 4 | `issues/resolved/resolved-01a2132e-...-update-turso-to-latest-fork.md` | 2 | 2 | | |
| 2 | `issues/resolved/resolved-01a08ebe-...-zero-copy-event-payload-path.md` | | | | 2 multer |
| 1 | `issues/resolved/resolved-019f76f4-...-verify-mvcc-single-global-event-store.md` | 1 | | | |
| 1 | `issues/resolved/resolved-019f6bef-...-global-per-group-event-store.md` | | 1 | | |
| 1 | `issues/resolved/resolved-019f628c-...-sdk-mountable-raft-router.md` | 1 | | | |

The markdown targets are `vision.md`, `CONTEXT.md`, `standards.md`,
ADRs 0003, 0004 and 0007, `issue-019f6760-...-events-api.md`,
`issue-019f67cd-...-per-group-storage-layout.md`,
`issue-01a08744-...-plugin-lifecycle.md`,
`resolved-019f6bef-...-global-per-group-event-store.md`,
`resolved-019f8c19-...-event-bundle-mechanism.md` and
`resolved-01a09fd3-...-ttl-eviction-determinism.md`.

**Citations whose target name is now ambiguous or stale.** Fix these
while converting them:

- Six citations point at `global-per-group-event-store`, either as
  `issue-019f6bef-...` or in a short form. That issue is now
  `issues/resolved/resolved-019f6bef-...`, and `issue-019f6bef` is now a
  different file (`event-point-lookup-api`).
- `issue-019f6760-...` and `issue-01a09fd3-...` each match two files.
  Use the full slug.
- Bare `lib.rs`, `mod.rs` and `main.rs` could mean our code or turso's.
  Inside `resolved-01a0c5c3`, a bare `lib.rs` with a line number above
  500 is turso's `core/lib.rs`.
- `resolved-019f628c` cites `embedded-sdk/src/network.rs`, a path from
  before the crate was renamed. That is correct for a resolved file
  pinned to its sha, so leave the path alone.
- Some citations list several ranges, such as
  `raft_core.rs:880-896,1600-1609`. The check must match the whole <!-- not-a-citation -->
  list.

**The three `state_machine.rs:202` citations were correct when they <!-- not-a-citation -->
were written.** They are:

- `docs/adr/0004-one-shared-event-store-table-per-group.md`, line 9;
- `issues/issue-019f67cd-...-per-group-storage-layout.md`, line 277;
- `issues/resolved/resolved-019f76f4-...-verify-mvcc-single-global-event-store.md`,
  line 58.

All three cite `state_machine.rs:202` for `apply` being `&mut self`. <!-- not-a-citation -->
They were introduced by `0ff0c1f` (PR #9, 2026-09-11), and at that
commit `apply()` was at line 202. PR #10 (`5e65538`) then shifted
`apply()` to line 205, which made them stale. Pinning them to
`0ff0c1f` makes them correct without changing the line number. Their
claim still holds on current `main`: `apply()` takes `&mut self`, and
it serialises through `self.db.begin()`.

## Ordering

Nothing blocks this issue now. PR #12 merged on 2026-09-16.
`single-turso-db-per-group` merged as PR #23 on 2026-11-25. Ordering
mattered because both of those changes rewrote the files that these
citations point into. Converting before they merged would have caused
conflicts, and their merges would have broken the new citations again.

## Plan

Do all of this in one PR, with commits in the order below. Each step
depends on the ones before it, because a sha or an anchor must exist
before a citation can point at it.

**1. `standards.md` additions (one commit).**

- Add a sentence describing citations into other repositories:
  `turso@<turso-sha>:core/storage/pager.rs:3114-3140`. The turso sha <!-- not-a-citation -->
  is the `turso_core` revision in `Cargo.lock` as of the commit that
  introduced the citation. For citations in `turso-conformance/`, read
  `turso-conformance/Cargo.lock`; `just check-turso-pin` keeps the two
  equal. The repository name comes first so that nobody looks the sha
  up in this repository. These citations are always evidence, so they
  get no symbol form.
- Add the per-line opt-out marker for text that mentions a line number
  without being a citation, such as quoted old citations, grill logs
  and panic locations. In markdown it is `<!-- not-a-citation -->` at
  the end of the line. In Rust it is `// not-a-citation`. Pasted output
  goes in a code block instead, because code blocks are exempt.
- Change the example sha from `a27352f` to `5e65538`.

- Add the crates.io form, `<crate>@<version>:path:N-M` (for example
  `openraft@0.9.24:src/core/sm/worker.rs:43-55`). The version comes from
  `Cargo.lock` as of the commit that introduced the citation. This covers
  openraft (6 citations) and multer (2). A published crates.io version
  can't change, so it is as permanent as a sha. The check skips any
  `name@` prefix that isn't followed by a hex sha.

**2. Anchors in the target markdown files (one commit).**

Add anchors to the markdown targets listed under **Scope**. Before
inserting anchors into a file, check for citations into it from
outside this batch, because inserting lines breaks those citations.
`grep -rn '{target-slug}[^ ]*:[0-9]'` is the check that PR #12 used.

Reuse an existing anchor when it names the same claim. These anchors
exist today:

- `vision.md`: `projection-writes-are-events`,
  `conditional-ordering-guard`, `two-ttls`, `placement-tiers`,
  `group-bootstrap-metadata-projections`;
- `resolved-019f80ab-...-events-evict-immediately.md`:
  `atomic-tier-argument`, `gc-requested`;
- `resolved-019f80ae-...-generational-archival.md`: `the-proposal`,
  `grace-period`.

For example, the citations of `vision.md:705-747` and <!-- not-a-citation -->
`vision.md:707-728` probably belong on <!-- not-a-citation -->
`group-bootstrap-metadata-projections`, which is at line 705. Where no
anchor fits, name a new one for the claim that the citing text makes,
not for the heading that it happens to sit under.

**3. Convert citations (one commit per citing file).**

Open files (`issues/*.md`, `docs/adr/`, `vision.md`, `CONTEXT.md`,
and `.rs` comments):

- Our own code becomes `file.rs symbol() :N-M@<sha>`, for example
  `log.rs append() :52@<sha>`. Use the symbol alone only when the <!-- not-a-citation -->
  citation points at a whole function or type rather than particular
  lines. To find the sha, run `git log -S` on the citing line to find
  the commit that introduced it, and cite `main` as of that commit.
  Keep the line numbers as they were at that sha.
- Turso code becomes `turso@<turso-sha>:path:N-M`, with no symbol.
- Markdown targets become `file.md#anchor`. <!-- not-a-citation -->

Resolved files (`issues/resolved/*`):

- Code citations keep their line numbers. Pin them to the sha that was
  current when the issue was resolved (`:N-M@<sha>`), which `git log`
  on the citing file shows. If the line was already wrong at that sha,
  correct the line number too. Turso citations use the `turso@` form.
- Markdown citations become anchors, as in open files.
- At the bottom of each resolved file that changes, add a short note.
  It should say that the citations were converted to the anchor/sha
  convention afterwards, and it should link to this issue.

**4. The `check-citations` check (last commit).**

Add a `just check-citations` recipe. Write it in grep/awk with nothing
to compile, in the style of `check-turso-pin` in the `justfile`. Run it
as its own blocking job in `.github/workflows/ci.yml`, separate from
the `test` job. That job needs `fetch-depth: 0` so that old shas are
available.

The check scans `*.md` files and comments in `*.rs` files. It exempts
`standards.md`, code blocks, and lines that end with the
not-a-citation marker. It fails on:

- a `name.(md|rs|toml):N` citation without `@<sha>`, including the
  shortened forms without an extension and lists of several ranges;
- a `file.md#anchor` reference with no matching `name="anchor"` <!-- not-a-citation -->
  definition;
- a cited sha that does not exist, tested with `git cat-file -e`. It
  skips `turso@<sha>` citations, because those shas live in the fork.

GitHub can't make the new job a required check on this repository.
It is a private repository on the free plan, and the branch protection
and rulesets APIs return 403. A failing `citations` job turns the PR red
and should be treated as blocking, but it does not stop a merge. Once
the check is on `main`, any open branch that still has old-style
citations will fail CI the next time it merges `main`.

An alternative was recorded but not chosen: give citations an explicit
prefix, such as `citation:file.rs:32@<sha>`, and validate only <!-- not-a-citation -->
prefixed text. See the grill log for the trade-off.

## Relevant files

- `standards.md`, the section **Cross-document citations: anchors, not
  line numbers**: the convention that this issue implements and
  extends.
- `issues/resolved/resolved-01a09fd3-...-ttl-eviction-determinism.md`:
  the worked example from PR #12, with nine anchors, 21 converted
  citations and four sha-pinned code citations. It still has 19
  unconverted citations whose targets were outside PR #12's diff.
- `issues/resolved/resolved-01a0c5c3-...-single-turso-db-per-group.md`:
  the largest single job, with 93 citations, 47 of them into turso.
- `event-sorcerer-sdk/src/storage/state_machine.rs` and
  `event-sorcerer-sdk/src/storage/turso_db.rs`: the most-cited own
  code, rewritten by PR #23.
- `justfile` (`check-turso-pin`): the style for the new recipe.
- `.github/workflows/ci.yml`: where the new job goes.
- `Cargo.lock` and `turso-conformance/Cargo.lock`: the source of the
  turso sha for each citation.

## Grill Log

### 2026-11-25

- Q: PR #12 merged on 2026-09-16, so what does this work wait for now? — A:
  `earlye/57373c478240/single-turso-db-per-group`. That branch rewrites
  `state_machine.rs`, `log.rs`, `demux.rs` and `turso_db.rs`, which are the
  targets of most of the navigation citations. It also edits four of the
  markdown files with the most citations. Converting first would cause
  conflicts, and its merge would re-break the converted citations. Do the
  whole conversion in one pass after it merges.
- Q: How should citations in `issues/resolved/*` be handled, given that
  those files are a historical record? — A: Code citations keep their line
  numbers and get pinned to the sha that was current when the issue was
  resolved (`:N-M@<sha>`, found with `git log` on the citing file). If the
  line was already wrong at that sha, correct the line number too. Markdown
  citations become anchors, as in open files. Each resolved file that
  changes gets a short note at the bottom saying that its citations were
  converted to the anchor/sha convention afterwards, and linking to this
  issue. Rejected: leaving resolved files frozen, because that leaves the
  known-wrong `resolved-019f76f4:58` in place. Also rejected: converting <!-- not-a-citation -->
  them to symbol citations that follow the current code, because that
  rewrites what the author actually read.
- Q: In open issues and ADRs, which form should citations into our own
  code take? — A: Both forms by default, e.g. `log.rs append() :52@<sha>`. <!-- not-a-citation -->
  Use the symbol alone only when the citation points at a whole function
  or type rather than particular lines. Rejected: judging the intent of
  each of the ~130 citations, because a reviewer can't easily check those
  judgments. Also rejected: symbol only, because it loses the evidence of
  what the author read. To recover the sha, use `git log -S` on the citing
  line to find the commit that introduced it, then cite main as of that
  commit. The user accepted the `git log -S` rule along with the
  both-forms default.
- Q: How should we cite upstream turso code (~40 citations), given that
  turso isn't in our repo and the pin changed in PR #21? — A:
  `turso@<turso-sha>:core/storage/pager.rs:3114-3140`. The turso sha comes <!-- not-a-citation -->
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
  - a `file.md#anchor` reference with no matching `name="anchor"` <!-- not-a-citation -->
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
  as `citation:file.rs:32@<sha>`. The check would then validate only <!-- not-a-citation -->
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
- Q: How should citations into crates.io dependencies (openraft, 6;
  multer, 2) be written, given that they have no git sha? — A:
  `<crate>@<version>:path:N-M`, using the version from `Cargo.lock` as of
  the commit that introduced the citation. A published version cannot
  change, so it is as permanent as a sha. Rejected: looking up an upstream
  git sha for each one, because that is extra work and adds nothing.

*Note: citations in this file used to carry line numbers and a commit sha. The line numbers referred to a revision from before the repository history was flattened, and that revision no longer exists, so the line numbers and shas were removed. File names and symbols are unchanged.*
