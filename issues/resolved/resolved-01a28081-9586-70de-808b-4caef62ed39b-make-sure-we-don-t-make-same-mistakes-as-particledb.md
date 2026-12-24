---
description: make sure we don't make same mistakes as particledb
---

Read https://jepsen.io/analyses/particledb-1.1.4. Produce an
issue-*.md file for each type of bug or failed claim (e.g., TLA+
proofs), regardless of whether the type of issue is something that
event-sorcerer would be prone to given its differing architecture.

Each issue should read as an auditing point to check event sorcerer
against. The idea is that each issue should result in automated tests
added to event-sorcerer's suite (unit tests, jepsen tests, etc), a
section in the docs about that specific type of bug, explaining what
the class of bug is, how event-sorcerer tries to prevent its
instantiation, and the testing done to avoid it. Further, the issue
should idempotently create a file `README-quality-assurance.md` and
idempotently add a section `## Specific Quality Checks`, and in that
section add a bullet for the specific problem type. Each bullet should
be prefixed with markdown task-list syntax to indicate that the
potential problem is either correctly handled or deferred. i.e., `-
[x] some potential problem` means the potential problem has automated
testing in place and is verified to not fail, while `- [ ] some
potential problem` means the potential problem is identified, but
testing or fixing is deferred into a follow-up `issue-*.md`.