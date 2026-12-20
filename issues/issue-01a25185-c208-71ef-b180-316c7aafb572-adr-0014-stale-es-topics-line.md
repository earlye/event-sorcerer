# ADR 0014 still describes current behaviour with the old topic names

## Context

ADR 0021 (`docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md`)
renamed the system topics. The topic registry is now `es.topics` (it was
`es_topics`), the metrics samples topic is `metrics.samples` (it was
`metrics`), and the health projection type is `metrics.health` (it was
`health`).

ADR 0014
(`docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md`)
has an "Amended by 0021" note near its top. The note gives the new names
and says that the rest of the ADR still uses the old ones. That is the
right approach for statements about history.

But some lines in ADR 0014 describe how the system behaves now, and they
use the old names. A reader who skims, or who lands on one of those lines
from a search, may take the old name as current. The clearest case is
around line 82: a group whose bootstrap bundle "did not declare
`es_topics`" has no health projection. Today the registry is `es.topics`.

## Scope

Change the lines that describe current behaviour so that they use the new
names. Leave statements about history alone, and keep the amendment note.

Lines found by grepping ADR 0014 for `es_topics`, `metrics` and `health`
used as topic or projection names (line numbers as of `270f4f1`):

- Line 5: the emitter writes metrics events to `es-topic: metrics`. Now
  `metrics.samples`.
- Line 68: "the `metrics` topic would grow". Now `metrics.samples`.
- Line 73: "a per-topic TTL on `metrics` also applies". Now
  `metrics.samples`.
- Line 76: "the `health` projection type". Now `metrics.health`.
- Line 77: "declares `health` with `topic.created { asProjection: true }`".
  Now `metrics.health`.
- Line 79: "unless `health` was already declared with a TTL". Now
  `metrics.health`.
- Line 82: "did not declare `es_topics`". Now `es.topics`.
- Line 85: "re-reads the `metrics` topic". Now `metrics.samples`.
- Line 86: "the `health` projection". Now `metrics.health`.
- Line 106 (Follow-ups): "a 14-day per-topic TTL on `metrics`". This is an
  open follow-up, so it describes the current topic; now
  `metrics.samples`.

Lines that use "metrics" or "health" as ordinary words (for example
"the metrics topic" on line 59, "the health projector", or the crate name
`event-sorcerer-sdk-metrics`) do not name a topic in code form, and can
stay as they are.

The amendment note (lines 13-17) says that "the rest of this ADR still
says `metrics` and `health`, and `es_topics`". Once the lines above are
changed, that sentence needs to be updated or removed too.

## Relevant files

- `docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md:13-17@840631dfed67`
  — the amendment note.
- `docs/adr/0014-metrics-emission-and-health-projector-live-in-event-sorcerer-sdk-metrics.md:83@840631dfed67`
  — the `es_topics` line.
- `docs/adr/0021-topics-are-namespaced-by-a-dotted-prefix.md` — the ADR
  that renamed the topics.
