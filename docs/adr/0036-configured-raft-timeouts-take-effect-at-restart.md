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
we do not think that live adoption is worth that risk.
