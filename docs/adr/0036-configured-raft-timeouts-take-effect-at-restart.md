# Configured RAFT timeouts take effect when a member restarts

The RAFT heartbeat interval and election timeouts can be set for a whole group
with `group.configured`. A member uses a new value the next time it starts, not
when it applies the event. To put a change into effect, the operator restarts the
members one at a time.

openraft 0.9.24 cannot change these timeouts on a running `Raft`, so applying them
live would mean shutting down and rebuilding the `Raft` inside the running
process. That needs a swappable `raft` handle, staggering so that the group does
not lose its leader repeatedly, and size limits (which follow the heartbeat
interval by default) that can change at runtime. These timeouts change rarely, so
we do not think that applying a change without a restart is worth that risk.

A configured value wins over the startup flags, so a flag cannot correct a bad
one. A value can pass validation and still be unworkable, for example a heartbeat
that is far too short for the network.

Checking members as you restart them does not catch every bad value. A leader
uses its own heartbeat interval as the time limit for each `append_entries`, so a
follower with a heartbeat that is too short looks healthy. The fault shows only
when such a member leads, and by then there may be no leader with the old
timeouts left. So try a new value first on a separate group that runs on the same
network, and then restart the members of the live group one at a time.

If a restarted member misbehaves, restart no more members. Send a new
`group.configured` (a good value, or `null`) while a leader that still runs the
old timeouts can commit it. A member whose election timeouts are too short keeps
calling elections and can depose that leader, so stop such a member until the
correction has committed. Every member that started with the bad value keeps it
until it is restarted after it has applied the correction. If every member has
already restarted with the bad value, the group may be unable to commit the
correction.
