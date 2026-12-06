# ADR-0010: List values and blocking pops

Status: accepted

## Context

The server supports strings, hashes, transactions, persistence, replication, and per-shard memory
budgets. Redis lists must integrate with those mechanisms while allowing blocked consumers to wait
without holding shard locks or delaying unrelated connections.

## Decision

- Store lists as `VecDeque<Bytes>`. A list is one key for expiry, WATCH, replication, and eviction.
  Account its key, entry allowance, and each element's payload plus a 16-byte allowance. Delete
  empty lists and bump the watched-key version.
- Route list growth through the existing per-shard budget, eviction, and OOM path. Replay does not
  evict. Include lists in invariant checks and make list digests order-dependent.
- Journal `LMOVE`/`BLMOVE` as one `__TXN` containing a value-bearing pop and push, including
  same-key rotations. This lets replay and shard filtering apply each half independently.
- Use a fixed-seed stable hash only for shard selection. Per-shard `HashMap`s retain randomized
  state; a caller can concentrate keys on a shard lock, causing contention but not bucket
  collisions in the inner maps.
- Write `KVDSNAP3` snapshots with tag 2 for lists, the source shard count, and one AOF position
  per shard; continue loading `KVDSNAP1` and `KVDSNAP2` with zero watermarks.
- During recovery, apply each effect only to keys whose shard watermark is not past the record's
  starting offset. Later AOF generations replay unfiltered.
- Keep replication full resync RESP-based, emit `SYNCSHARD` markers, and filter backlog effects
  per key until the stream passes every marker. Continue emitting `RPUSH` chunks of at most 1,024
  elements, followed by `PEXPIREAT` for a list with a deadline.
- Keep one waiter per blocking command and register it under every requested pop key's shard lock.
  Recheck for available values after registration. Writers collect ready keys and serve waiters
  after releasing their mutation locks. The serving path locks all operation shards in ascending
  order, claims each waiter once, and processes a key's queue FIFO. If the oneshot receiver has
  timed out, restore the popped value to the same end before releasing the locks.
- Wait inside the connection task with a stop-aware select. Shutdown cancels the wait and uses the
  normal lingering-close path. In `MULTI`, blocking commands are nonblocking; followers return
  `READONLY` for all list writes.
- Expose `kv_blocked_clients`, `kv_blocked_served_total`, and `kv_blocked_timeouts_total`, plus
  `INFO blocked_clients`.

## Consequences

- List commands compose with AOF, snapshots, full resync, WATCH, transactions, and shard-local
  eviction without a global write-path lock.
- Producers never wait for consumer sockets: values are claimed and journaled under the relevant
  shard locks, while replies are delivered through oneshots.
- Fair FIFO service is per key. A multi-key `BLPOP` registers one waiter across its keys and returns
  only one value.
