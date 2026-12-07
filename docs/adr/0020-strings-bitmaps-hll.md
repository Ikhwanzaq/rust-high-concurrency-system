# ADR-0020: Strings, Bitmaps, and HyperLogLog

## Status

Accepted

## Context

String utilities, bit operations, and probabilistic cardinality commands are widely used by
Redis clients. Their mutations must retain the existing key-level expiry, eviction, replication,
tracking, and persistence guarantees.

## Decision

Keep all values in the existing string representation. Bitmaps and HyperLogLogs are byte formats
inside ordinary string values; no snapshot-format change is required. Strings remain limited to
512 MiB, and offset writes account for zero-filled growth before allocating.

Journal replay records deterministic effects: APPEND as SETRANGE at the prior length, INCRBYFLOAT
as SET with KEEPTTL, BITFIELD as SETRANGE over the resulting byte span, BITOP as SET or DEL, and
GETDEL as DEL. GETEX records an absolute expiry or PERSIST. MSETNX is one transaction record.
PFADD journals its original command only when a register changes. Register updates use max, so
replaying a PFADD is idempotent and preserves the same sparse or dense representation, including
the cache-invalid bit. PFMERGE journals the resulting HLL bytes with KEEPTTL.

HyperLogLog values use Redis 7.4's `HYLL` header, sparse and dense layouts, 14-bit register
indexing, MurmurHash64A seed `0xadc83b19`, sparse promotion threshold of 3000 bytes, invalid-cache
bit, and Ertl cardinality estimator. PFCOUNT may update the cached cardinality in memory, but this
advisory cache update is not journaled. Cache bytes may therefore differ after replay; registers
and PFCOUNT results remain authoritative.

## Consequences

HLL values interoperate with Redis through GET/SET, DUMP/RESTORE, and MIGRATE. All multi-key
commands use the existing transaction and cluster-slot checks. Tracking and WATCH observe
mutations, including a PFCOUNT cache update, while the cache update itself creates no journal
effect.

Large-offset SETRANGE and SETBIT writes can require substantial zero-filled allocation. They
enforce both the string cap and the shard's configured memory policy before allocation.
