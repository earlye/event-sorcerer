#!/usr/bin/env bash
# Check that cross-document citations follow standards.md's
# "Cross-document citations" section. See that section for the forms.
#
# Scans *.md files (outside fenced code blocks) and comments in *.rs files.
# Skips standards.md, target/, .git and ignored files, and any line that ends
# with the not-a-citation marker (`<!-- not-a-citation -->` in markdown,
# `// not-a-citation` in Rust). `just check-citations` runs it, and so does the
# `citations` job in .github/workflows/ci.yml.
#
# Fails on:
#   line-number  a `name.ext:N`, `name.ext:N-M` or `name.ext:N-M,P-Q` citation
#                that has no trailing `@<sha>`. Shortened names count too:
#                `issue-<hex8>-...`, `resolved-<hex8>-...`, `docs/adr/NNNN-...`,
#                `ADR NNNN`, `RI`, `justfile`, and the description part of any
#                issue or ADR filename (`events-api`), and a quoted relative
#                `:N-M` whose file was named earlier. A citation prefixed by
#                `<repo-or-crate>@<ref>:` (turso@<sha>:, openraft@0.9.24:) is
#                into another repository and passes.
#   anchor       `file.md#anchor` (the file may be shortened with `...`) whose
#                target has no `name="anchor"` definition. A bare `#anchor`
#                passes when any markdown file in the repository defines it.
#   prose        a line number written as prose: `~line N`, `~lines N-M`, a
#                `~line` at the end of a line with the number on the next
#                line, or a file name followed by `~N` (`vision.md` ~1385).
#   sha          `@<hex sha>` that `git cat-file -e <sha>^{commit}` cannot
#                resolve. `<name>@<sha>:` (another repository) is skipped.
#                Old shas need the full history, so CI checks out with
#                `fetch-depth: 0`.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

files() {
    git ls-files -co --exclude-standard -- '*.md' '*.rs' |
        grep -Ev '(^|/)target/' |
        sort
}

# Description slugs from issue and ADR filenames, e.g. `events-api`.
slugs="$(files | grep -E '^(issues/|docs/adr/)' | sed -E \
    -e 's#.*/##' -e 's#\.md$##' \
    -e 's#^(issue|resolved)-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}-##' \
    -e 's#^[0-9]{4}-##' | grep -- - | sort -u | paste -sd'|' -)"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

files | tr '\n' '\0' | xargs -0 awk -v slugs="$slugs" '
function emit(kind, a, b) { printf "%s\t%s:%d\t%s\t%s\n", kind, FILENAME, FNR, a, b }
FNR == 1 { fence = ""; pend = ""; is_md = (FILENAME ~ /\.md$/); skip_refs = (FILENAME == "standards.md") }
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
            m = substr(line, RSTART, RLENGTH); sub(/^[ \t]*/, "", m)
            if (fence == "") { fence = m; next }
            if (substr(m, 1, 1) == substr(fence, 1, 1) && length(m) >= length(fence)) { fence = ""; next }
        }
        if (fence != "") next
        # Anchor definitions, collected from every markdown file.
        s = line
        while (match(s, /name="[^"]+"/)) {
            emit("DEF", substr(s, RSTART + 6, RLENGTH - 7), "")
            s = substr(s, RSTART + RLENGTH)
        }
        if (skip_refs) next
        if (line ~ /<!-- not-a-citation -->[ \t]*$/) next
        text = line
    } else {
        if (line ~ /\/\/ not-a-citation[ \t]*$/) next
        if (match(line, /^[ \t]*\/\//)) text = line
        else if (match(line, /[ \t]\/\/[ \t\/!]/)) text = substr(line, RSTART)
        else next
    }
    # Drop URLs, so that ports and URL fragments are not read as citations.
    gsub(/[a-z]+:\/\/[^ \t)>`"\]]*/, " ", text)

    # line-number citations
    name = "([A-Za-z0-9_.\\/…-]*\\.(md|rs|toml|ts|py|yml|yaml|sh|lock)|justfile|\\.gitignore|(issue|resolved)-[0-9a-f]{8}[A-Za-z0-9_.…-]*|docs\\/adr\\/[0-9]{4}[A-Za-z0-9_.…-]*|ADR[ -]?[0-9]{4}|RI"
    if (slugs != "") name = name "|" slugs
    name = name ")"
    re = name ":[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*"
    s = text; off = 0
    while (match(s, re)) {
        st = RSTART; ln = RLENGTH
        tok = substr(s, st, ln)
        before = substr(s, 1, st - 1)
        after = substr(s, st + ln)
        s = after
        prev = substr(before, length(before), 1)
        if (prev ~ /[A-Za-z0-9_.\/-]/) continue
        if (before ~ /[A-Za-z0-9_-]+@[A-Za-z0-9._+-]+:$/) continue
        if (after ~ /^@[0-9a-f]{7,40}([^0-9A-Za-z_]|$)/) continue
        emit("FAIL", "line-number citation without @<sha>", tok)
    }

    # Relative citations: a quoted `:N` or `:N-M` whose file was named
    # earlier in the sentence.
    s = text
    while (match(s, /`:[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*`/)) {
        tok = substr(s, RSTART + 1, RLENGTH - 2)
        s = substr(s, RSTART + RLENGTH)
        emit("FAIL", "line-number citation without @<sha>", tok)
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
    while (match(s, /[A-Za-z0-9_.\/…-]*#[a-z][a-z0-9-]*[a-z0-9]/)) {
        st = RSTART; ln = RLENGTH
        tok = substr(s, st, ln)
        before = substr(s, 1, st - 1)
        s = substr(s, st + ln)
        prev = substr(before, length(before), 1)
        if (prev ~ /[A-Za-z0-9_&]/) continue
        spec = tok; sub(/#.*/, "", spec)
        anc = tok; sub(/^[^#]*#/, "", anc)
        if (spec == "") {
            # Bare `#word` is only an anchor reference when it is kebab-case or
            # quoted, so that prose like "#1" or "#tag" is not checked.
            if (anc !~ /-/ && prev != "`") continue
            emit("BARE", anc, "")
        } else if (spec ~ /\.md$/ || spec ~ /(\.\.\.|…)/) {
            emit("REF", spec, anc)
        }
    }

    # shas
    s = text
    while (match(s, /@[0-9a-f]{7,40}/)) {
        st = RSTART; ln = RLENGTH
        sha = substr(s, st + 1, ln - 1)
        before = substr(s, 1, st - 1)
        after = substr(s, st + ln)
        s = after
        if (after ~ /^[0-9A-Za-z_]/) continue
        if (before ~ /[A-Za-z][A-Za-z0-9_-]*$/ && after ~ /^:/) continue
        emit("SHA", sha, "")
    }
}' > "$work/raw"

files | grep '\.md$' > "$work/mdfiles"

# Resolve shas in one git call.
awk -F'\t' '$1 == "SHA" { print $3 }' "$work/raw" | sort -u > "$work/shas"
: > "$work/badshas"
if [[ -s "$work/shas" ]]; then
    sed 's/$/^{commit}/' "$work/shas" | git cat-file --batch-check 2>/dev/null |
        awk '/ missing$/ { sub(/\^\{commit\} missing$/, ""); print }' > "$work/badshas"
fi

awk -F'\t' '
FILENAME == ARGV[1] { md[++nmd] = $0; next }
FILENAME == ARGV[2] { bad[$0] = 1; next }
$1 == "DEF" { split($2, loc, ":"); def[loc[1] SUBSEP $3] = 1; anydef[$3] = 1; next }
{ row[++n] = $0 }
function base(p) { sub(/.*\//, "", p); return p }
function candidates(spec,    i, p, pre, suf, k, out, f) {
    sub(/^(\.\.?\/)+/, "", spec)
    gsub(/…/, "...", spec)
    out = ""
    k = index(spec, "...")
    if (k) { pre = substr(spec, 1, k - 1); suf = substr(spec, k + 3) }
    for (i = 1; i <= nmd; i++) {
        f = md[i]
        if (k) {
            p = (pre ~ /\// ? f : base(f))
            if (index(p, pre) != 1) continue
            if (suf != "") {
                if (suf !~ /\.md$/) suf = suf ".md"
                if (length(f) < length(suf) || substr(f, length(f) - length(suf) + 1) != suf) continue
            }
        } else if (f != spec && substr(f, length(f) - length(spec)) != "/" spec) continue
        out = out f "\n"
    }
    return out
}
END {
    for (i = 1; i <= n; i++) {
        split(row[i], r, "\t")
        if (r[1] == "FAIL") print r[2] ": line-number: " r[4] " has no @<sha>"
        else if (r[1] == "PROSE") print r[2] ": prose: \"" r[3] "\" cites a line number; use an anchor or file:N@<sha>"
        else if (r[1] == "SHA" && (r[3] in bad)) print r[2] ": sha: @" r[3] " is not a commit in this repository"
        else if (r[1] == "BARE" && !(r[3] in anydef)) print r[2] ": anchor: #" r[3] " is not defined in any markdown file"
        else if (r[1] == "REF") {
            c = candidates(r[3])
            if (c == "") { print r[2] ": anchor: " r[3] "#" r[4] " names no markdown file"; continue }
            nc = split(c, cs, "\n"); ok = 0
            for (j = 1; j < nc; j++) if ((cs[j] SUBSEP r[4]) in def) ok = 1
            if (!ok) print r[2] ": anchor: " r[3] "#" r[4] " has no name=\"" r[4] "\" in the target"
        }
    }
}' "$work/mdfiles" "$work/badshas" "$work/raw" | sort -t: -k1,1 -k2,2n > "$work/out"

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
