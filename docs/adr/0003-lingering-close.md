# ADR-0003: Lingering close on every server-initiated close

Status: accepted

## Context
During shutdown the first version lost replies: the server wrote them, then closed a socket that
still had unread client input. Linux answers that with RST, and the client's kernel discards
received-but-unread data. The shutdown test caught it (applied 17238, answered 17151).

## Decision
On close: `shutdown(Write)` to send FIN, then read and discard input until EOF, bounded to 1 s.

## Consequences
- Every written reply reaches a client that keeps reading (asserted in the shutdown test).
- Closing can take up to 1 s per connection, within the shutdown grace period.
