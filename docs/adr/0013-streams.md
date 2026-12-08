# ADR-0013: Streams and consumer groups

## Status

Accepted.

## Context

Streams add ordered append-only records and consumer-group delivery state to the sharded key/value
store. Entries, groups, pending-entry lists (PELs), and consumer ownership must remain
deterministic under the shard lock so replay, snapshots, and replication preserve the same state.
Blocking reads must reuse the existing waiter lifecycle without moving delivery outside the
transaction that serves the waiter.

## Decision

Represent each stream with ordered entry and group maps. Keep `last_id`, `entries_added`, and
`max_deleted_id` even after trimming or deleting entries. Track every pending ID in both the group
PEL and exactly one consumer PEL. Account for entries, groups, consumers, and pending IDs against
the owning shard's memory budget.

Resolve generated XADD IDs from one command timestamp and the current stream top ID, keeping IDs
monotonic if the clock moves backward. Journal explicit IDs and absolute group/consumer delivery
effects. Replay of an XADD ID at or below the current top is a no-op.

Reuse the generic FIFO waiter queues for XREAD and XREADGROUP. Resolve XREAD `$` at registration
under the shard lock. Serve XREADGROUP `>` by selecting entries, advancing `last_delivered`, and
creating PEL records atomically under the shard lock before returning the reply. Blocking commands
inside MULTI execute once without waiting. XREAD and XREADGROUP `BLOCK` values are signed integer
milliseconds; zero waits indefinitely.

Snapshots use `KVDSNAP5` and retain loaders for v1 through v4. DUMP/RESTORE includes complete
stream, group, PEL, consumer, and ID metadata state. The default RESP bulk limit is 512 MiB so
large stream DUMP payloads can be transferred by RESTORE and cluster MIGRATE.

## Consequences

Ordered maps make stream state and digests deterministic. Per-shard locking serializes writes to a
hot stream key, while independent stream keys can use separate shards. The existing generic
waiter machinery supplies timeout, cancellation, FIFO, and shutdown handling; stream serving adds
the XREAD boundary resolution and deliver-at-serve rules. Redis 7.4 differential and
at-least-once tests exercise command compatibility and consumer-group recovery.
`XINFO STREAM` preserves Redis' reply shape, while radix-tree counters remain representation-specific
because KVD stores entries in ordered maps rather than Redis listpacks.
