# ADR-0011: Sorted sets

## Status

Accepted.

## Context

Sorted sets add ordered numeric scores and member lookup to the sharded Redis-compatible store.
They must support logarithmic rank operations, bounded per-shard memory, deterministic replay,
and full resync without changing the server's single-key expiry and eviction model.

## Decision

Represent each sorted set with a member-to-score dictionary and an arena-backed skiplist with
spans. The skiplist orders by `(score, member bytes)`, uses a per-set xorshift level generator,
maximum level 32, and promotion probability 1/4. Normalize negative zero to zero and reject NaN.
Scores serialize as little-endian IEEE-754 bits in snapshots and as Redis-formatted absolute scores
in journal effects.

Account for each member as its byte length plus 64 bytes, in addition to the key and ordinary
entry allowance. Preflight growth against the shard budget; sorted sets remain normal eviction
candidates. BZPOP reuses the FIFO waiter queue and cancellation path established for list pops.

Snapshots use `KVDSNAP4`, retaining support for older snapshot versions. Full resync stays a RESP
stream and sends ordered ZADD chunks of at most 1,024 pairs followed by PEXPIREAT for TTL keys.
Journal writes record absolute resulting scores; removals and pops record only members actually
removed.

## Consequences

Rank, insertion, and removal are O(log n). Dictionary and skiplist invariants are checked by
`debug_check()` and randomized model tests. Per-shard OOM behavior is unchanged, and recovery and
replication apply the same deterministic effects as ordinary writes.
