# ADR-0004: Per-shard memory budgets with sampled eviction

Status: accepted

## Context

The store is partitioned into independently locked shards. Enforcing one exact global memory
budget on each write would require shared accounting or coordination across unrelated shards.
Eviction also needs an efficient way to choose candidates without scanning the full keyspace.

## Decision

Split configured `maxmemory` evenly across shards and enforce each budget under its shard lock.
Track each shard's logical key/value size and maintain a dense key vector with entry slots for
constant-time random sampling. For `allkeys-lru` and `volatile-lru`, maintain a 16-entry
per-shard pool of the oldest sampled `(key, last_access)` candidates. Two rounds of five samples
refresh the pool before each victim selection; stale, protected, already-selected, or
non-expiring volatile entries are discarded. `allkeys-random` chooses the first of five samples.
If sampling finds no candidate while eligible keys remain, scan the shard to avoid a spurious
OOM. `noeviction` is the default. Multi-shard MSET holds all involved locks, preflights capacity
and victims, then applies only if all shards can fit.

Eviction removals are journal effects: while holding the affected shard lock(s), write a `DEL`
for all victims before the triggering SET, INCRBY, or MSET effect. OOM emits no eviction or write
effect. AOF/replication apply and snapshot load update accounting and the key index but bypass
eviction; followers ignore local maxmemory and rely on the leader's DEL effects.

## Consequences

- Writes do not contend on global memory accounting, and key sampling is O(1).
- Memory can be stranded on a shard while another shard evicts. Stable shard hashing distributes
  typical keyspaces, but a caller can deliberately concentrate keys on one lock and cause
  contention; the budget is not a single global pool.
- Accounted bytes are key length + value length + a fixed 64-byte entry allowance, not a precise
  allocator or process RSS measurement.
- The small sampled LRU pool improves candidate quality without maintaining a read-updated global
  order; it remains an approximation of global LRU.
- MSET remains atomic and can return OOM without applying any key from the batch.
- Recovery may load more than the configured maxmemory and warns; the next write evicts. Followers
  may exceed their local setting, matching Redis `replica-ignore-maxmemory yes`.
