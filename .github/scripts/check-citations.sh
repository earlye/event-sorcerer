#!/usr/bin/env bash
# Check that cross-document citations follow standards.md's
# "Cross-document citations" section. See that section for the forms.
#
# Scans *.md files (outside fenced code blocks) and `//` comments in *.rs
# files. Skips target/, .git and ignored files, and any line that ends with the
# not-a-citation marker (`<!-- not-a-citation -->` in markdown,
# `// not-a-citation` in Rust). It skips the citations in standards.md, but the
# anchors that standards.md defines still count as targets. `just
# check-citations` runs it, and so does the `citations` job in
# .github/workflows/ci.yml. `just check-citations-selftest` checks the checker.
#
# Fails on:
#   line-number  a `name.ext:N`, `name.ext:N-M` or `name.ext:N-M,P-Q` citation
#                that has no trailing `@<sha>`. The extensions are md, rs, toml,
#                ts, py, yml, yaml, sh, lock, json, sql and c. A closing
#                backtick may sit between the name and `:N`. Shortened names
#                count too: `issue-<hex8>-...`, `resolved-<hex8>-...`,
#                `docs/adr/NNNN-...`, `ADR NNNN`, `RI` (short for
#                retire-instance-flag in one resolved issue), `justfile`,
#                `.gitignore`, and the description part of any issue or ADR
#                filename (`events-api`). A symbol followed by a space and
#                `:N` (`apply() :205`) needs `@<sha>` too. Any backticked `:N`,
#                `:N-M` or `:N-M,P-Q` counts as a relative citation; other uses
#                of that shape need the not-a-citation marker. A citation
#                prefixed by `<word>@<ref>:` (turso@<sha>:, openraft@0.9.24:) is
#                into another repository and passes.
#   anchor       `file.md#anchor` whose target has no `name="anchor"`
#                definition. Only `<a name="...">` defines an anchor; a
#                `name="..."` elsewhere in prose does not. The file part may be
#                shortened with `...`, or be an issue or ADR description
#                (`events-api#anchor`) or `RI`. A bare `#anchor` passes when any
#                markdown file in the repository defines it. A bare reference
#                is only checked when it starts with a letter and is kebab-case
#                or backticked, so a GitHub heading link such as
#                `[toc](#some-heading)` fails when no file defines that name,
#                and `#3-5` is not checked. Anchor references and
#                `<a name="...">` definitions must be kebab-case, unless the
#                definition's line carries the not-a-citation marker.
#   prose        a line number written as prose: `~line N`, `~lines N-M`, a
#                `~line` at the end of a line with the number on the next
#                line, or a file name followed by `~N` (`vision.md` ~1385).
#   sha          `@<hex sha>` that git cannot resolve to exactly one commit.
#                `<word>@<sha>:` (another repository) is skipped. Old shas need
#                the full history, so CI checks out with `fetch-depth: 0`.
#   fence        a markdown code fence that is never closed. A fence closes
#                only on a line that holds nothing but the fence characters.
#   adr-number   two .md files in docs/adr/ that share a 4-digit number prefix.
#                Each of them is reported at line 1 with the names of the
#                others, so that a plain `ADR NNNN` citation names one ADR.
#
# Exits 0 when clean, 1 when it finds problems, and 2 when awk lacks ERE
# interval support. Any other non-zero status means the script itself failed.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

# Every awk and sort here runs in the C locale, so BSD awk (macOS), mawk and
# gawk (Ubuntu) all match bytes the same way. The `…` in the patterns is then
# three bytes, which works both in an alternation and in a bracket expression.
export LC_ALL=C

# The patterns use ERE intervals such as {7,40}. An awk without them would
# match nothing and report no problems, so stop here instead.
if ! echo abc1234 | awk '/^[a-f0-9]{7}$/ { ok = 1 } END { exit !ok }'; then
    echo "check-citations: $(command -v awk) does not support ERE intervals such as {7}." >&2
    echo "  Every rule would match nothing. Install gawk, or a mawk newer than 2020." >&2
    exit 2
fi

files() {
    git -c core.quotePath=false ls-files -z -co --exclude-standard -- '*.md' '*.rs' |
        grep -zEv '(^|/)target/' |
        sort -z
}

# Description slugs from issue and ADR filenames, e.g. `events-api`. The
# `|| true` keeps pipefail from ending the script when a repository has no
# such files; the awk code below handles an empty `slugs`.
slugs="$(files | tr '\0' '\n' | { grep -E '^(issues/|docs/adr/)' || true; } | sed -E \
    -e 's#.*/##' -e 's#\.md$##' \
    -e 's#^(issue|resolved)-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}-##' \
    -e 's#^[0-9]{4}-##' | { grep -- - || true; } | sort -u | paste -sd'|' -)"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

files | xargs -0 awk -v slugs="$slugs" '
function emit(kind, a, b) { printf "%s\t%s:%d\t%s\t%s\n", kind, FILENAME, FNR, a, b }
# Where a Rust `//` comment starts, or 0. Skips `//` inside string literals.
function comment_start(l,    i, n, ch, q) {
    if (l ~ /^[ \t]*\/\//) return 1
    n = length(l); q = 0
    for (i = 1; i < n; i++) {
        ch = substr(l, i, 1)
        if (q) { if (ch == "\\") i++; else if (ch == "\"") q = 0; continue }
        if (ch == "\"") q = 1
        else if (ch == "'\''" && substr(l, i, 4) ~ /^'\''\\.'\''$/) i += 3
        else if (ch == "'\''" && substr(l, i, 3) ~ /^'\''.'\''$/) i += 2
        else if (substr(l, i, 2) == "//" && i > 1 && substr(l, i - 1, 1) ~ /[ \t;{}]/) return i
    }
    return 0
}
BEGIN {
    name = "([A-Za-z0-9_.\\/…-]*\\.(md|rs|toml|ts|py|yml|yaml|sh|lock|json|sql|c)|justfile|\\.gitignore|(issue|resolved)-[0-9a-f]{8}[A-Za-z0-9_.…-]*|docs\\/adr\\/[0-9]{4}[A-Za-z0-9_.…-]*|ADR[ -]?[0-9]{4}|RI"
    if (slugs != "") name = name "|" slugs
    name = name ")"
    nums = ":[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*"
    re = name "`?" nums
    # A cited name, or a symbol that does not end in a digit, then a space and
    # `:N`. A bare digit before the space is not enough, so that "3 :1" is not
    # read as a citation, but `ADR 0001 :3` is.
    spaced = "(" name "`?|[]A-Za-z_)]`?) " nums
    slug_re = "^(" slugs ")$"
}
FNR == 1 {
    if (fence != "") printf "FENCE\t%s\t\t\n", fence_at
    fence = ""; pend = ""; is_md = (FILENAME ~ /\.md$/); skip_refs = (FILENAME == "standards.md")
}
{
    line = $0
    # A `~line` that ended the previous line, with its number on this one.
    if (pend != "") {
        if (line !~ /not-a-citation[ \t]*(-->)?[ \t]*$/ && match(line, /^[ \t\/!>*-]*[0-9]+(-[0-9]+)?/))
            printf "PROSE\t%s\t%s\t\n", pend, pend_tok " " substr(line, RSTART, RLENGTH)
        pend = ""
    }
    if (is_md) {
        if (match(line, /^[ \t]*(```+|~~~+)/)) {
            m = substr(line, RSTART, RLENGTH); rest = substr(line, RSTART + RLENGTH)
            sub(/^[ \t]*/, "", m)
            if (fence == "") { fence = m; fence_at = FILENAME ":" FNR; next }
            if (substr(m, 1, 1) == substr(fence, 1, 1) && length(m) >= length(fence) && rest ~ /^[ \t]*$/) { fence = ""; next }
        }
        if (fence != "") next
        # Anchor definitions, collected from every markdown file. A marked line
        # still defines its anchors, but they skip the kebab-case check.
        marked = (line ~ /<!-- not-a-citation -->[ \t]*$/)
        s = line
        while (match(s, /<a name="[^"]+"/)) {
            emit("DEF", substr(s, RSTART + 9, RLENGTH - 10), marked ? "marked" : "")
            s = substr(s, RSTART + RLENGTH)
        }
        if (skip_refs) next
        if (marked) next
        text = line
    } else {
        if (line ~ /\/\/ not-a-citation[ \t]*$/) next
        c = comment_start(line)
        if (!c) next
        text = substr(line, c)
        sub(/^[ \t]*\/\/[\/!]?/, " ", text)
    }
    # Drop URLs, so that ports and URL fragments are not read as citations.
    gsub(/[a-z]+:\/\/[^] \t)>`"]*/, " ", text)

    # line-number citations
    s = text
    while (match(s, re)) {
        tok = substr(s, RSTART, RLENGTH)
        before = substr(s, 1, RSTART - 1)
        s = substr(s, RSTART + RLENGTH)
        if (substr(before, length(before), 1) ~ /[A-Za-z0-9_.\/-]/) continue
        if (before ~ /[A-Za-z0-9_-]+@[A-Za-z0-9._+-]+:$/) continue
        if (s ~ /^@[0-9a-f]{7,40}([^0-9A-Za-z_]|$)/) continue
        emit("FAIL", tok, "")
    }

    # A symbol, a space and `:N`, as in `apply() :205`.
    s = text
    while (match(s, spaced)) {
        tok = substr(s, RSTART, RLENGTH)
        s = substr(s, RSTART + RLENGTH)
        if (s ~ /^@[0-9a-f]{7,40}([^0-9A-Za-z_]|$)/) continue
        sub(/^[^:]*/, "", tok)
        emit("FAIL", tok, "")
    }

    # Relative citations: any backticked `:N`, `:N-M` or `:N-M,P-Q`.
    s = text
    while (match(s, /`:[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*`/)) {
        emit("FAIL", substr(s, RSTART + 1, RLENGTH - 2), "")
        s = substr(s, RSTART + RLENGTH)
    }

    # Prose line numbers: `~line N`, `~lines N-M`, and a file name followed
    # by `~N`. A trailing `~line` is checked against the next line above.
    s = text
    while (match(s, /~ ?[Ll]ines? ?~?[0-9]+(-[0-9]+)?/)) {
        emit("PROSE", substr(s, RSTART, RLENGTH), "")
        s = substr(s, RSTART + RLENGTH)
    }
    if (match(text, /~ ?[Ll]ines?[ \t]*$/)) {
        pend = FILENAME ":" FNR
        pend_tok = substr(text, RSTART, RLENGTH); sub(/[ \t]+$/, "", pend_tok)
    }
    s = text
    while (match(s, name "`? ~[0-9]+(-[0-9]+)?")) {
        tok = substr(s, RSTART, RLENGTH)
        before = substr(s, 1, RSTART - 1)
        s = substr(s, RSTART + RLENGTH)
        if (substr(before, length(before), 1) ~ /[A-Za-z0-9_.\/-]/) continue
        emit("PROSE", tok, "")
    }

    # anchor references
    s = text
    while (match(s, /[A-Za-z0-9_.\/…-]*#[A-Za-z0-9_-]+/)) {
        tok = substr(s, RSTART, RLENGTH)
        before = substr(s, 1, RSTART - 1)
        s = substr(s, RSTART + RLENGTH)
        prev = substr(before, length(before), 1)
        if (prev ~ /[A-Za-z0-9_&]/) continue
        spec = tok; sub(/#.*/, "", spec)
        anc = tok; sub(/^[^#]*#/, "", anc)
        if (spec == "") {
            # Bare `#word` is only an anchor reference when it is kebab-case or
            # quoted, so that prose like "#1" or "#tag" is not checked. It must
            # start with a letter, so that a range like "#3-5" is not checked.
            if (anc !~ /^[A-Za-z]/) continue
            if (anc !~ /-/ && prev != "`") continue
            emit("BARE", anc, "")
        } else if (spec ~ /\.md$/ || spec ~ /(\.\.\.|…)/ || spec == "RI" || spec ~ slug_re) {
            emit("REF", spec, anc)
        }
    }

    # shas
    s = text
    while (match(s, /@[0-9a-f]{7,40}/)) {
        sha = substr(s, RSTART + 1, RLENGTH - 1)
        before = substr(s, 1, RSTART - 1)
        s = substr(s, RSTART + RLENGTH)
        if (s ~ /^[0-9A-Za-z_]/) continue
        if (before ~ /[A-Za-z][A-Za-z0-9_-]*$/ && s ~ /^:/) continue
        emit("SHA", sha, "")
    }
}
END { if (fence != "") printf "FENCE\t%s\t\t\n", fence_at }' > "$work/raw"

files | tr '\0' '\n' | grep '\.md$' > "$work/mdfiles"

# ADR numbers that more than one file in docs/adr/ uses.
awk '
/^docs\/adr\/[0-9]{4}-[^\/]*$/ {
    n = substr($0, length("docs/adr/") + 1, 4); c[n]++; f[n, c[n]] = $0
}
END {
    for (n in c) {
        if (c[n] < 2) continue
        for (i = 1; i <= c[n]; i++) {
            others = ""; sep = ""
            for (j = 1; j <= c[n]; j++) if (j != i) { others = others sep f[n, j]; sep = ", " }
            print f[n, i] ":1: adr-number: " n " is also the number of " others
        }
    }
}' "$work/mdfiles" > "$work/adr"

# Resolve shas in one git call. --batch-check prints one line per input line,
# in order, and its second field is the object type, or "missing" or
# "ambiguous". Anything other than a commit is a bad sha.
awk -F'\t' '$1 == "SHA" { print $3 }' "$work/raw" | sort -u > "$work/shas"
sed 's/$/^{commit}/' "$work/shas" | git cat-file --batch-check |
    paste "$work/shas" - | awk -F'\t' '{ split($2, f, " ") } f[2] != "commit" { print $1 }' > "$work/badshas"

awk -F'\t' '
FILENAME == ARGV[1] { md[++nmd] = $0; next }
FILENAME == ARGV[2] { bad[$0] = 1; next }
$1 == "DEF" { split($2, loc, ":"); def[loc[1] SUBSEP $3] = 1; anydef[$3] = 1; row[++n] = $0; next }
{ row[++n] = $0 }
function base(p) { sub(/.*\//, "", p); return p }
function slug(f) {
    f = base(f); sub(/\.md$/, "", f)
    sub(/^(issue|resolved)-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}-/, "", f)
    sub(/^[0-9]{4}-/, "", f)
    return f
}
# 0: no markdown file matches spec. 1: one does, but none defines anc.
# 2: a matching file defines anc.
function lookup(spec, anc,    i, f, k, pre, suf, p, st) {
    sub(/^(\.\.?\/)+/, "", spec)
    gsub(/…/, "...", spec)
    if (spec == "RI") spec = "retire-instance-flag"
    k = index(spec, "...")
    if (k) {
        pre = substr(spec, 1, k - 1); suf = substr(spec, k + 3)
        if (suf != "" && suf !~ /\.md$/) suf = suf ".md"
    }
    st = 0
    for (i = 1; i <= nmd; i++) {
        f = md[i]
        if (k) {
            p = (pre ~ /\// ? f : base(f))
            if (index(p, pre) != 1) continue
            if (suf != "" && (length(f) < length(suf) || substr(f, length(f) - length(suf) + 1) != suf)) continue
        } else if (spec ~ /\.md$/) {
            if (f != spec && substr(f, length(f) - length(spec)) != "/" spec) continue
        } else if (slug(f) != spec) continue
        if ((f SUBSEP anc) in def) return 2
        st = 1
    }
    return st
}
function kebab(a) { return a ~ /^[a-z0-9]+(-[a-z0-9]+)*$/ }
END {
    for (i = 1; i <= n; i++) {
        split(row[i], r, "\t")
        if (r[1] == "DEF") { if (r[4] != "marked" && !kebab(r[3])) print r[2] ": anchor: name=\"" r[3] "\" is not kebab-case" }
        else if (r[1] == "FAIL") print r[2] ": line-number: " r[3] " has no @<sha>"
        else if (r[1] == "PROSE") print r[2] ": prose: \"" r[3] "\" cites a line number; use an anchor or file:N@<sha>"
        else if (r[1] == "SHA") { if (r[3] in bad) print r[2] ": sha: @" r[3] " is not a commit in this repository" }
        else if (r[1] == "FENCE") { split(r[2], loc, ":"); print r[2] ": fence: the fence opened at line " loc[2] " is never closed" }
        else if (r[1] == "BARE") {
            if (!kebab(r[3])) print r[2] ": anchor: #" r[3] " is not kebab-case"
            else if (!(r[3] in anydef)) print r[2] ": anchor: #" r[3] " is not defined in any markdown file"
        } else if (r[1] == "REF") {
            if (!kebab(r[4])) { print r[2] ": anchor: " r[3] "#" r[4] " is not kebab-case"; continue }
            st = lookup(r[3], r[4])
            if (st == 0) print r[2] ": anchor: " r[3] "#" r[4] " names no markdown file"
            else if (st == 1) print r[2] ": anchor: " r[3] "#" r[4] " has no name=\"" r[4] "\" in the target"
        }
    }
}' "$work/mdfiles" "$work/badshas" "$work/raw" | sort -t: -k1,1 -k2,2n - "$work/adr" > "$work/out"

if [[ -s "$work/out" ]]; then
    cat "$work/out"
    echo "check-citations: $(wc -l < "$work/out" | tr -d ' ') problem(s). See standards.md, \"Cross-document citations\"." >&2
    if grep -q ': sha: ' "$work/out" && [[ "$(git rev-parse --is-shallow-repository)" == true ]]; then
        echo "check-citations: this is a shallow clone, so older commits are missing and their shas look unknown." >&2
        echo "  Fetch the full history (git fetch --unshallow, or fetch-depth: 0 in actions/checkout) and run it again." >&2
    fi
    exit 1
fi
echo "check-citations: no problems found."
