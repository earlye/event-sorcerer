# Security Policy

## Status

Event Sorcerer is early and pre-release. No version is published, and there
is no supported release line. Security fixes land on `main`.

## Reporting a vulnerability

Please report vulnerabilities privately. Do not open a public issue or pull
request for them.

Use GitHub's private vulnerability reporting: open the
[Security tab](https://github.com/earlye/event-sorcerer/security) of this
repository and choose "Report a vulnerability", which creates a private
security advisory that only the maintainer can see.

If private vulnerability reporting is unavailable, open a GitHub issue that asks
for a private contact channel. Do not include any vulnerability details in that
issue.

Include what you can of the following:

- the affected crate and commit,
- steps to reproduce, or a proof of concept,
- the impact that you expect.

## What to expect

This is a small project without a security team. Reports are read and handled
on a best-effort basis. There is no promised response time, fix time, or
disclosure schedule. If a report is valid, the maintainer will work with you
on a fix and on crediting you if you want to be credited.

## Scope

The project has no production deployment. Reports about the code in this
repository are welcome. Vulnerabilities in dependencies, including the Turso
fork and `eaux`, which live in separate repositories, are best reported to
those projects as well.
