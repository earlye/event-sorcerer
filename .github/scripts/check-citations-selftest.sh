#!/usr/bin/env bash
# Self-test for check-citations.sh. A green run of the checker on this
# repository shows only that it finds no false positives today. An awk that
# matched nothing would also be green, so this test shows that each rule still
# fails when it should (docs/adr/0003-turso-conformance-crate.md#every-claim-needs-a-control).
#
# It builds a temporary git repository, copies the checker into it, and writes
# fixtures. Each bad fixture line comes with the exact message that the checker
# must print for it. The test then checks that:
#   - the checker exits 1 and prints exactly the expected messages;
#   - after the bad fixtures are removed, it exits 0 on the rest;
#   - it exits 2 when awk lacks ERE interval support (any other non-zero
#     status means the checker itself failed);
#   - in a repository with no issues/ or docs/adr/, it still reports problems.
#
# Not covered: a short sha that matches more than one commit. Making two
# commits share a 7-character prefix takes tens of thousands of commits.
set -euo pipefail
export LC_ALL=C

checker="$(cd "$(dirname "$0")" && pwd)/check-citations.sh"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
repo="$tmp/repo"
mkdir -p "$repo/.github/scripts" "$repo/issues/resolved" "$repo/docs/adr" "$repo/src"
cp "$checker" "$repo/.github/scripts/check-citations.sh"
cd "$repo"
git init -q
git -c user.name=selftest -c user.email=selftest@example.invalid -c commit.gpgsign=false \
    commit -q --allow-empty -m base
sha="$(git rev-parse HEAD | cut -c1-7)"
tree="$(git rev-parse 'HEAD^{tree}' | cut -c1-7)"

cases=0
: > "$tmp/expected"

# bad FILE LINE MESSAGE: append LINE to FILE, and expect "FILE:N: MESSAGE".
bad() {
    printf '%s\n' "$2" >> "$1"
    printf '%s:%d: %s\n' "$1" "$(wc -l < "$1")" "$3" >> "$tmp/expected"
    cases=$((cases + 1))
}
# ok FILE LINE: append LINE to FILE, and to the clean copy of FILE.
ok() {
    printf '%s\n' "$2" >> "$1"
    printf '%s\n' "$2" >> "$1.clean"
}
nosha() { printf 'line-number: %s has no @<sha>' "$1"; }
prose() { printf 'prose: "%s" cites a line number; use an anchor or file:N@<sha>' "$1"; }

# Anchor targets. standards.md is exempt from citation checks, but its anchors
# count as targets.
printf '%s\n' '<a name="real-anchor"></a>' 'text' \
    > issues/issue-01234567-89ab-7cde-8f01-23456789abcd-target-doc.md
printf '%s\n' '<a name="ri-anchor"></a>' 'text' \
    > issues/resolved/resolved-89abcdef-0123-7456-89ab-cdef01234567-retire-instance-flag.md
printf '%s\n' '<a name="adr-anchor"></a>' 'text' > docs/adr/0001-some-decision.md
# Not ADRs: phase 2 fails if adr-number groups these with 0001-some-decision.md.
mkdir -p docs/adr/archive
printf '%s\n' 'text' > docs/adr/0001.md
printf '%s\n' 'text' > docs/adr/archive/0001-old.md
printf '%s\n' '<a name="std-anchor"></a>' 'See x.rs:12 and ~line 4 and `#not-defined-std`.' > standards.md

md=bad.md
# line-number: every name form.
for ext in md rs toml ts py yml yaml sh lock json sql c; do
    bad $md "See x.$ext:3-4 here." "$(nosha "x.$ext:3-4")"
done
bad $md 'See justfile:7.' "$(nosha 'justfile:7')"
bad $md 'See .gitignore:2.' "$(nosha '.gitignore:2')"
bad $md 'See issue-01234567-...:5.' "$(nosha 'issue-01234567-...:5')"
bad $md 'See resolved-89abcdef-...:5.' "$(nosha 'resolved-89abcdef-...:5')"
bad $md 'See docs/adr/0001-some:9.' "$(nosha 'docs/adr/0001-some:9')"
bad $md 'See ADR 0001:9.' "$(nosha 'ADR 0001:9')"
bad $md 'See RI:40.' "$(nosha 'RI:40')"
bad $md 'See target-doc:10.' "$(nosha 'target-doc:10')"
bad $md 'See y.rs:1-2,5-6 for both.' "$(nosha 'y.rs:1-2,5-6')"
bad $md 'See `state_machine.rs`:205.' "$(nosha 'state_machine.rs`:205')"
# line-number: a symbol, a space and `:N`.
bad $md 'See state_machine.rs apply() :205-209 here.' "$(nosha ':205-209')"
bad $md 'See `state_machine.rs apply() :205-209`.' "$(nosha ':205-209')"
bad $md 'See `apply()` :205.' "$(nosha ':205')"
bad $md 'See value[0] :3.' "$(nosha ':3')"
# A short name that ends in a digit, a space and `:N`.
bad $md 'See ADR 0001 :3.' "$(nosha ':3')"
bad $md 'See ADR-0001 :4.' "$(nosha ':4')"
bad $md 'See docs/adr/0001 :5.' "$(nosha ':5')"
# line-number: any backticked `:N`, including a port.
bad $md 'Lines `:12-14` of it.' "$(nosha ':12-14')"
bad $md 'It listens on `:8080`.' "$(nosha ':8080')"
# line-number: these pass.
ok $md "See ok.rs:1@$sha and \`ok.rs\`:2@$sha."
ok $md "See state_machine.rs apply() :205-209@$sha."
ok $md "See \`state_machine.rs apply() :205-209@$sha\`."
ok $md 'See turso@abcdef1:core/storage/pager.rs:3114-3140.'
ok $md 'See openraft@0.9.24:src/core/sm/worker.rs:43-55.'
ok $md 'See x.rs:9 here. <!-- not-a-citation -->'
# Shapes that are not citations.
ok $md 'Fetch http://localhost:8080/path#frag-ment and https://x.example/a.rs:12.'
ok $md 'At 10:30, std::io::Error hit 50% of 3:1 cases, issue #12 in C# and &#8230;.'
ok $md 'Run `cargo test` in the `x.rs` file.'
ok $md 'Ratio was 3 :1 overall.'

# prose
bad $md 'See ~line 12.' "$(prose '~line 12')"
bad $md 'See ~lines 3-4.' "$(prose '~lines 3-4')"
bad $md 'See `vision.md` ~1385.' "$(prose 'vision.md` ~1385')"
bad $md 'The fix is near ~line' "$(prose '~line 12')"
ok $md '12 of the file.'

# sha
bad $md 'See x.rs:1@deadbee.' 'sha: @deadbee is not a commit in this repository'
bad $md "See x.rs:1@$tree, a tree." "sha: @$tree is not a commit in this repository"
ok $md 'See turso@deadbee:core/lib.rs:1.'

# anchor
bad $md 'See issue-01234567-89ab-7cde-8f01-23456789abcd-target-doc.md#nope.' \
    'anchor: issue-01234567-89ab-7cde-8f01-23456789abcd-target-doc.md#nope has no name="nope" in the target'
bad $md 'See issue-01234567-...-target-doc.md#nope.' \
    'anchor: issue-01234567-...-target-doc.md#nope has no name="nope" in the target'
bad $md 'See target-doc#nope.' 'anchor: target-doc#nope has no name="nope" in the target'
bad $md 'See RI#nope.' 'anchor: RI#nope has no name="nope" in the target'
bad $md 'See missing.md#real-anchor.' 'anchor: missing.md#real-anchor names no markdown file'
bad $md 'See `#not-defined`.' 'anchor: #not-defined is not defined in any markdown file'
bad $md 'See #also-not-defined.' 'anchor: #also-not-defined is not defined in any markdown file'
bad $md 'See [toc](#some-heading).' 'anchor: #some-heading is not defined in any markdown file'
bad $md 'See `#x`.' 'anchor: #x is not defined in any markdown file'
bad $md 'See `#Not-Real`.' 'anchor: #Not-Real is not kebab-case'
bad $md 'See `#snake_case`.' 'anchor: #snake_case is not kebab-case'
bad $md 'See target-doc#Real-Anchor.' 'anchor: target-doc#Real-Anchor is not kebab-case'
bad $md '<a name="Bad_Name"></a>' 'anchor: name="Bad_Name" is not kebab-case'
ok $md 'See issue-01234567-89ab-7cde-8f01-23456789abcd-target-doc.md#real-anchor.'
ok $md 'See issues/issue-01234567-...-target-doc.md#real-anchor and target-doc#real-anchor.'
ok $md 'See RI#ri-anchor, 0001-some-decision.md#adr-anchor and `#std-anchor`.'
ok $md 'See #word and `#real-anchor`.'
# Only `<a name=...>` defines an anchor, so a prose name="..." neither defines
# one nor has to be kebab-case.
ok $md 'The form sets name="ghost" and name="Some_Value".'
bad $md 'See `#ghost`.' 'anchor: #ghost is not defined in any markdown file'
# A marked definition skips the kebab-case check.
ok $md 'Example: `<a name="Foo_Bar">` <!-- not-a-citation -->'
# A bare reference must start with a letter.
ok $md 'Steps #3-5 of the plan.'

# Code fences. A fence with an info string does not close an open fence, so
# the line after the real close is prose again.
ok $md '```rust'
ok $md '```rust'
ok $md 'x.rs:1 ~line 2 `#nowhere-at-all`'
ok $md '```'
bad $md 'After the fence, after.rs:2.' "$(nosha 'after.rs:2')"
ok $md '````md'
ok $md '```rust'
ok $md 'x.rs:1'
ok $md '```'
ok $md '````'
bad $md 'After the nested fence, after.rs:3.' "$(nosha 'after.rs:3')"
ok $md '~~~'
ok $md 'x.rs:1'
ok $md '~~~'

# A non-ASCII file name, which git quotes unless core.quotePath is off.
bad 'naïve.md' 'See n.rs:1.' "$(nosha 'n.rs:1')"

# Fences never closed: one in a file that another follows, and one in the last
# file that the checker reads.
printf '%s\n' 'text' >> a-open.md
bad a-open.md '```rust' 'fence: the fence opened at line 2 is never closed'
printf '%s\n' 'x.rs:1' >> a-open.md
bad zz-open.md '```' 'fence: the fence opened at line 1 is never closed'

# Three ADRs that share a number. Each is reported at line 1 with the others'
# names, in sorted order.
bad docs/adr/0001-another-decision.md 'text' \
    'adr-number: 0001 is also the number of docs/adr/0001-some-decision.md, docs/adr/0001-third-decision.md'
bad docs/adr/0001-third-decision.md 'text' \
    'adr-number: 0001 is also the number of docs/adr/0001-another-decision.md, docs/adr/0001-some-decision.md'
# 0001-some-decision.md has 2 lines but is reported at line 1, so `bad` cannot
# write this expected line.
printf '%s:1: %s\n' docs/adr/0001-some-decision.md \
    'adr-number: 0001 is also the number of docs/adr/0001-another-decision.md, docs/adr/0001-third-decision.md' >> "$tmp/expected"
cases=$((cases + 1))

# Exactly two ADRs that share a number, which is how the real collisions occur.
printf '%s\n' 'text' > docs/adr/0002-first-pair.md
bad docs/adr/0002-second-pair.md 'text' \
    'adr-number: 0002 is also the number of docs/adr/0002-first-pair.md'
printf '%s:1: %s\n' docs/adr/0002-first-pair.md \
    'adr-number: 0002 is also the number of docs/adr/0002-second-pair.md' >> "$tmp/expected"
cases=$((cases + 1))

# Rust: `//` comments only.
rs=src/bad.rs
bad $rs '// See foo.rs:12.' "$(nosha 'foo.rs:12')"
bad $rs '/// See doc.rs:13.' "$(nosha 'doc.rs:13')"
bad $rs '//! See inner.rs:14.' "$(nosha 'inner.rs:14')"
bad $rs '//tight.rs:4' "$(nosha 'tight.rs:4')"
bad $rs 'let x = 1;//semi.rs:5' "$(nosha 'semi.rs:5')"
bad $rs 'fn f() {}// brace.rs:6' "$(nosha 'brace.rs:6')"
bad $rs 'let s = "a // b.rs:6"; // real.rs:7' "$(nosha 'real.rs:7')"
bad $rs 'let s = "q\" // c.rs:8"; // d.rs:9' "$(nosha 'd.rs:9')"
bad $rs "let c = '\"'; // e.rs:10" "$(nosha 'e.rs:10')"
bad $rs '// See ~line 20.' "$(prose '~line 20')"
bad $rs '// See apply() :20.' "$(nosha ':20')"
bad $rs '// See `#rs-not-defined`.' 'anchor: #rs-not-defined is not defined in any markdown file'
ok $rs 'let s = "x // f.rs:11";'
ok $rs '// g.rs:12 // not-a-citation'
ok $rs '/* j.rs:15 is in a block comment, which is not scanned */'
ok $rs "// See ok.rs:1@$sha and target-doc#real-anchor."
ok $rs 'let u = "http://localhost:8080";'

# 1. Every bad fixture fails with exactly its message.
sort -t: -k1,1 -k2,2n "$tmp/expected" > "$tmp/expected.sorted"
status=0
.github/scripts/check-citations.sh > "$tmp/actual" 2> "$tmp/stderr" || status=$?
failed=0
if [[ $status -ne 1 ]]; then
    echo "check-citations-selftest: expected exit 1 on the bad fixtures, got $status." >&2
    cat "$tmp/stderr" >&2
    failed=1
fi
if ! diff -u "$tmp/expected.sorted" "$tmp/actual" >&2; then
    echo "check-citations-selftest: output differs from the expected list (- expected, + actual)." >&2
    failed=1
fi

# 2. With the bad fixtures removed, the rest is clean.
rm -f bad.md src/bad.rs naïve.md a-open.md zz-open.md docs/adr/0001-another-decision.md \
    docs/adr/0001-third-decision.md docs/adr/0002-first-pair.md docs/adr/0002-second-pair.md
mv bad.md.clean ok.md
mv src/bad.rs.clean src/ok.rs
status=0
.github/scripts/check-citations.sh > "$tmp/actual" 2> "$tmp/stderr" || status=$?
if [[ $status -ne 0 ]]; then
    echo "check-citations-selftest: expected exit 0 on the clean fixtures, got $status:" >&2
    cat "$tmp/actual" "$tmp/stderr" >&2
    failed=1
fi

# 3. An awk that fails the interval probe makes the checker exit 2.
mkdir "$tmp/fakebin"
printf '#!/bin/sh\nexit 1\n' > "$tmp/fakebin/awk"
chmod +x "$tmp/fakebin/awk"
status=0
PATH="$tmp/fakebin:$PATH" .github/scripts/check-citations.sh > /dev/null 2>&1 || status=$?
if [[ $status -ne 2 ]]; then
    echo "check-citations-selftest: expected exit 2 when awk lacks intervals, got $status." >&2
    failed=1
fi

# 4. A repository with no issues/ or docs/adr/ files still gets scanned.
bare="$tmp/bare"
mkdir -p "$bare/.github/scripts"
cp "$checker" "$bare/.github/scripts/check-citations.sh"
printf '%s\n' 'See x.rs:1.' > "$bare/only.md"
git -C "$bare" init -q
status=0
(cd "$bare" && .github/scripts/check-citations.sh) > "$tmp/actual" 2> "$tmp/stderr" || status=$?
if [[ $status -ne 1 ]] || [[ "$(cat "$tmp/actual")" != "only.md:1: $(nosha 'x.rs:1')" ]]; then
    echo "check-citations-selftest: expected one problem and exit 1 in a repository with no issues/ or docs/adr/, got $status:" >&2
    cat "$tmp/actual" "$tmp/stderr" >&2
    failed=1
fi

if [[ $failed -ne 0 ]]; then
    exit 1
fi
echo "check-citations-selftest: $cases failure cases and 3 exit-status checks passed."
