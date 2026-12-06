# ADR-0004: Per-shard memory budgets with sampled eviction

Status: accepted

## Context

The store is partitioned into independently locked shards. Enforcing one exact global memory
budget on each write would require shared accounting or coordination across unrelated shards.
Eviction also needs an efficient way to choose candidates without scanning the full keyspace.

## Decision

Split configured `maxmemory` evenly across shards and enforce each budget under its shard lock.
Track each shard's logical key/value size and maintain a dense key vector with entry slots for
constant-time random sampling. Use five-key sampled LRU for `allkeys-lru` and `volatile-lru`, and
the first sampled key for `allkeys-random`. `noeviction` is the default. Multi-shard MSET holds
all involved locks, preflights capacity and victims, then applies only if all shards can fit.

## Consequences

- Writes do not contend on global memory accounting, and key sampling is O(1).
- Memory can be stranded on a shard while another shard evicts. SipHash-distributed keys keep
  shards balanced in expectation, but the budget is not a single global pool.
- Accounted bytes are key length + value length + a fixed 64-byte entry allowance, not a precise
  allocator or process RSS measurement.
- Sampled LRU approximates global LRU; an access-order list would cost more synchronization and
  writes on every read.
- MSET remains atomic and can return OOM without applying any key from the batch.
