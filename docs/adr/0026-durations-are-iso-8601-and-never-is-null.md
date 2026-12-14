# Durations are ISO 8601 strings, and never is an explicit null

Every user-facing duration is an ISO 8601 duration string such as
`PT30S`: topic bodies (`ttl`, `tombstoneTtl`), the `es-ttl` and
`es-governing-ttl` headers, the group configuration keys
`governing-ttl` and `unstored-part-retention`, CLI flags and their
environment variables, and benchmark settings. Where a value can mean
never, it is written as an explicit `null`: JSON `null` in a body, and
the literal text `null` in a header, flag or environment variable. A
missing value is an error. One hand-written parser and formatter,
`event_sorcerer_wire::duration`, serves every caller.

Settled while grilling the replacement of millisecond and second
durations
(`issues/issue-01a25c98-da0c-7643-8cc9-3eb6c823eb00-iso-8601-durations-everywhere.md`,
2026-12-13).

## Decisions

1. **ISO 8601 strings replace bare numbers.** A name such as
   `ttlMillis` or `--metrics-interval-secs` invites a human to get the
   arithmetic wrong, and a unit in the name does not help a reader who
   writes `ttlMillis: 3600`. `PT1H` states its own unit.
2. **The accepted subset is `W`, `D`, `H`, `M` and `S`.** `W` is seven
   days, `D` is exactly 24 hours, `H` is an hour, `M` is a minute and
   is accepted only after the `T`, and `S` is a second. A duration is
   elapsed time from a timestamp, so a day of exactly 24 hours has no
   daylight-saving ambiguity. Years and months (`P1Y`, `P1M`) are
   rejected with an error that says why, because their length depends
   on a calendar. `P30D` is the way to write roughly a month. The
   letters are upper case and there is no sign.
3. **Only the seconds take a fraction, to a millisecond.** The
   separator is `.`. Timestamps and stored durations are integer
   milliseconds, so a finer value (`PT0.0005S`) would have nothing to
   act on. It is an error, and is never rounded, because rounding
   would silently change what the caller asked for. Trailing zeros
   past the third digit (`PT1.5000S`) are not finer and are accepted.
   Microseconds were considered and declined, and the rule can be
   relaxed if timestamps ever move to microseconds.
4. **`null` is never, and a missing value is an error.** Headers,
   flags and environment variables have no JSON `null`, so they use
   the literal text `null`, the same word as a body. A missing value
   is refused everywhere. Accepting an absent value later breaks
   nobody, and refusing one that was accepted would break every
   caller that left it out, so the strict rule is the one that can
   be relaxed. This replaces the earlier rules that an absent `es-ttl`
   counted as infinity and that an absent `es-governing-ttl` meant
   unlimited, and ADR 0023's rule that a very large integer was in
   effect never.
5. **Every event part carries `es-ttl`.** The consequence of decision
   4 is that `es-ttl` is required on every part that is stored as an
   event, which is every part except a projection write. A projection
   write is still refused if it carries one, because a row's lifetime
   comes from its type. A caller that wants no per-event request
   writes `es-ttl: null`. Gate 1 enforces the presence, and Gate 2
   rejects a part that lacks it. The leader always stamps
   `es-governing-ttl`, as `null` for a group with no ceiling, and a
   bundle without the stamp is rejected. The group configuration
   key `governing-ttl` accepts a duration or `null`, and a group that
   has not set it has no ceiling.
6. **A TTL is at most one thousand years.** Longer values are
   refused, so a sum of a timestamp and a TTL cannot overflow. This
   replaces the `i64::MAX` sentinel and the saturating arithmetic
   that existed only for it. Internally a TTL is an
   `Option<Duration>` where `None` is never.
7. **A hard rename, with no compatibility.** `ttlMillis` became `ttl`,
   `tombstoneTtlMillis` became `tombstoneTtl`, the group configuration
   keys lost `-millis`, and every flag and environment variable lost
   `-millis` or `-secs`. There is no production deployment, so no
   migration and no period in which both names work. A body with an
   old field name is rejected as an unknown field, and
   `group.configured` refuses the old key names, so that an operator
   does not set a key that nothing reads. The header names `es-ttl`
   and `es-governing-ttl` are unchanged; only the value format changed.
8. **`topic.changed` keeps `tombstoneTtl` optional.** An absent
   `tombstoneTtl` leaves the topic's tombstone TTL unchanged, and
   `null` sets it to never. This is "no change", not "never", so it
   does not break decision 4. `ttl` is required on `topic.changed`.

## Rejected alternatives

- **Keep integers and rename the fields to say the unit.** The unit is
  already in the name today, and the arithmetic errors are what
  prompted this decision.
- **Allow years and months.** They have no fixed length, and a
  retention counted in elapsed time cannot be defined with them.
- **Round a finer fraction to a millisecond.** It hides a mistake.
- **An absent value means never in headers and flags.** It was the
  first proposal for headers, and was overruled in favor of
  one rule everywhere. It is easy to add later and impossible to take
  back.
- **A dependency for ISO 8601 parsing.** The accepted subset is small,
  and a general parser would accept calendar units that we refuse.

## Consequences

- **Every publisher edits its events.** Each part needs an `es-ttl`
  header, even for a caller that never used one. Test fixtures and
  bootstrap bundles carry `es-ttl: null`.
- **`unstored-part-retention` has no `null`.** Its stored form pairs a
  deadline with the byte ranges that it keeps, and an unset key already
  means that the bytes are not kept, so `null` would need a second
  state for "kept with no deadline". It takes a duration up to one
  thousand years. Revisit if someone needs it kept forever.
- **A TTL beyond one thousand years is an error**, and `null` is the
  way to ask for never.
