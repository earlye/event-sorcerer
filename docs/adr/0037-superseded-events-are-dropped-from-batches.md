# Superseded events are dropped from batches, not held on a timer per key

A subscriber that asks for fewer events gets them in batches. The server collects events for the
interval that the subscriber asked for, keeps the newest one for each compaction key
(`0036-publishers-name-what-supersedes-with-es-compaction-key.md`), sends the batch in log order,
and starts collecting again. An event without a key is kept in its place in the batch.

## Considered options

- **A timer per key.** Each key's update goes out as soon as the interval has passed since that
  key's last one, which spreads the traffic evenly. It was rejected because events would leave out
  of log order. The server could send the event at position 11 while it still holds position 10,
  and a subscriber that disconnected then and resumed after 11 would never receive position 10.

With batches, every dropped event has a newer one later in the log, so a subscriber that resumes
from the last position it received loses no key.

## Consequences

- An update can be as old as the interval when it is sent, even for a key that rarely changes.
- Each such subscription holds its own batch in memory. We accept that cost. Subscribers that ask
  for the same thing could later share batches. If memory becomes the problem, a view built by an
  intermediary can do this job outside the server.
