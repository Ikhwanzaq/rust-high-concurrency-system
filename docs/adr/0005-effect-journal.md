# ADR-0005: Persist an effect journal written under the shard lock

Status: accepted

## Context
Durability needs a total order of writes, but the store has none: shards are independent and
commands run on any worker thread. Logging the client's command after executing it (what a
single-threaded server can do) breaks here in three ways: two connections can log `SET k` in the
opposite order to the one the shard applied; `INCR`, `SET NX` and relative TTLs replay differently
depending on state and time; and a snapshot would need a globally consistent cut, which means
either stopping all writes or `fork()` with its copy-on-write memory spike.

## Decision
The store appends a record to one journal while holding the shard lock(s) of the keys it changed.
Records are deterministic effects (`SET k v PXAT ms`, `MSET`, `DEL`, `PEXPIREAT`, `PERSIST`,
`FLUSHALL`, and list operations).

- The AOF is the journal, written by one thread with group commit.
- A `KVDSNAP3` snapshot copies one shard at a time without pausing writes and records the current
  AOF position under each shard lock. Recovery filters each effect by stable shard and record
  start offset; destructive effects such as list pops are not replayed over data already copied.
  Legacy `KVDSNAP1`/`KVDSNAP2` snapshots use zero marks because they contain only idempotent value
  effects.
- Replies wait for the `write` (`everysec`, `no`) or the `fsync` (`always`) covering their batch.

## Alternatives rejected
- **Log client commands after execution**: order and determinism problems above.
- **One AOF per shard**: no contention, but a cross-shard `MSET` is no longer one atomic record,
  and N files need N fsyncs per commit.
- **`fork()` snapshot**: consistent, but doubles memory under write load and is unsafe with a
  multi-threaded runtime holding locks.
- **Acknowledge before `write` under `everysec`**: saves a hop through the writer thread, but a
  plain process crash would lose acknowledged writes, which Redis does not do. The first version
  did this and a `kill -9` test lost an acknowledged `SET`.

## Consequences
- One mutex (the journal buffer) is shared by all writes when persistence is on; critical section
  is one record encode + append.
- Expiry is journalled as `DEL`, and replay never consults the clock, so the same journal and
  snapshot boundary always recover the same state. Replication can ship the same records.
- Eviction, or any future way a key disappears, must journal a `DEL` under the shard lock.
- A snapshot alone is not point-in-time; snapshot + the AOF of the same generation is.
