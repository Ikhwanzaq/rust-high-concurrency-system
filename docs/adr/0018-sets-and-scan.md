# ADR-0018: Sets and SCAN

## Status

Accepted.

## Context

Redis-compatible Sets and the SCAN family add unordered member collections and bounded
iteration without changing the store's key-level expiry, eviction, tracking, or replication
model. Mutations must remain replay-safe, including random removal and cross-key operations.

## Decision

Represent a Set as a `HashSet<Bytes>`. Account for each member in the shard budget and remove
the key when its final member is removed. Encode snapshots as `KVDSNAP6` with Set tag 5 while
continuing to load `KVDSNAP1` through `KVDSNAP5`; DUMP/RESTORE use the corresponding Set tag.
Full replication resync emits sorted, bounded SADD chunks. SADD and SREM journal their actual
member effects, and SPOP journals as SREM so replay is idempotent.

SMOVE and the three STORE operations run under the existing ordered multi-shard transaction
locks and are emitted as one transaction record. Cluster mode requires all keys of a multi-key
Set command to be in one slot; SMOVE cannot cross slots.

Every shard map is split into 1,024 fixed sub-maps selected from unused bits of the stable shard
hash. Point lookup remains O(1), while SCAN cursors traverse whole sub-maps and remain unsigned
decimal tokens across inserts, deletes, and rehashing. SCAN is node-local in cluster mode.

SSCAN, HSCAN, and ZSCAN return small collections (up to 128 members) in one call. Larger
collections use a process-wide, 1,024-entry LRU cache of member-name snapshots with a 60-second
idle expiry. A missing or evicted cursor starts from a fresh snapshot; results are filtered
against the live collection, and HSCAN/ZSCAN return current values. Snapshot memory is exported
as `kv_scan_cursor_bytes` and in `INFO` as `scan_cursor_bytes`.

## Consequences

Collection commands retain Redis' RESP2 array replies and use RESP3 Sets for SMEMBERS, SINTER,
SUNION, and SDIFF. Unordered results are serialized deterministically where practical, while
clients must not rely on iteration order. Collection scans are weakly consistent: inserts and
deletes may change pages, but keys removed since the cached snapshot are omitted.

The fixed sub-map count adds per-shard map metadata. P16 GET/SET measurements are recorded with
the feature benchmark evidence and should be repeated on the same host and workload when
changing the map layout.

Set benchmarks use the RESP2 workload driver `scripts/sets_bench.py` against a local `kvd` and
Redis 7.4 pair. It reports median SADD throughput for many-key and hot-key workloads, SINTER
throughput for two 10k-member Sets, and the elapsed time for a full scan of one million keys.
For example: `python3 scripts/sets_bench.py --kvd 127.0.0.1:6379 --redis 127.0.0.1:6380`.
