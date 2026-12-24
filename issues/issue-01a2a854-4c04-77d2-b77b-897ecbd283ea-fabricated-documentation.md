---
description: "Audit: Documentation describes things that do not exist"
---

# Audit: Documentation describes things that do not exist

## Context

This is one audit point taken from Jepsen's analysis of ParticleDB 1.1.4
(https://jepsen.io/analyses/particledb-1.1.4). Check event-sorcerer against it,
whether or not its architecture makes the problem likely.

### What happened in ParticleDB

Sections 2, 3.2 and 4.4. The documentation referred to Java dependency coordinates that did not exist, so neither the JAR nor the source was available. It invented class and package names, made up default usernames in the quickstart and client examples (all wrong), and fabricated an email address for the report's author in the stored procedure documentation. The website also advertised client libraries in thirteen languages.

### The class of bug

Documentation is written, often by a language model, from what a product ought to contain rather than from what it does contain.

## How it could arise in event-sorcerer

This comes from a brief look at the code and docs while filing the issue, not
from an audit. Treat anything not described as seen as a guess.

Much of this repository's prose is written with AI help, and `README.md` says that much of `vision.md` is not built. That makes the risk plausible. No fabrication has been found, and nobody has looked.

## Relevant files

- `README.md`
- `vision.md`
- `CONTRIBUTING.md`
- `justfile`

## Overlapping open issues

- `issue-019f6ce8-bb68-79d3-b506-a8ee48a48173-cross-language-sdk-generation.md`
- `issue-01a25185-c208-71ef-b180-316c7aafb572-adr-0014-stale-es-topics-line.md`

Read them first, and link to their work rather than repeat it.

## Acceptance criteria

### Automated tests

First check which of these already exist. Add the rest, or defer them as
described under "Deferrals".

- Run every command, request and code example in the user-facing docs in CI (rustdoc tests for Rust, a script for shell and HTTP examples).
- Add a check, with a self-test, that every file path, `just` recipe, CLI flag and `es-` header named in the docs exists in the code.
- Mark unbuilt features in `vision.md` as unbuilt.

### Documentation

Add `docs/quality-assurance/fabricated-documentation.md` with a section that explains:

1. what this class of bug is, with the ParticleDB example above;
2. how event-sorcerer tries to prevent it, or why it cannot occur;
3. what testing is done to avoid it, naming each test, and what is not tested.

### Quality assurance checklist

Do these steps idempotently, so that running them twice changes nothing:

1. Create `README-quality-assurance.md` at the repository root if it does not exist.
2. Add the section `## Specific Quality Checks` to it if the section is missing.
3. In that section, add the bullet below if no bullet links to
   `docs/quality-assurance/fabricated-documentation.md`. Otherwise update that bullet.

```md
- [ ] Every name, command, default and example in the docs exists in the code and runs ([details](docs/quality-assurance/fabricated-documentation.md))
```

Mark it `- [x]` only when automated tests for this problem exist and have been
seen to pass. Otherwise leave it `- [ ]`, and add to the bullet a link to the
follow-up issue that tracks the gap.

### Deferrals

Anything deferred, whether a test, a fix or a documentation gap, gets its own
follow-up `issues/issue-{uuid7}-{slug}.md` file before this issue is
resolved. If the audit finds a real bug, file a follow-up issue for it too,
unless the work on this issue fixes it.
