# ADR-0009: Hash values

Status: accepted

## Context

The server has a Redis-compatible command surface and per-shard memory budgets, but only stores
string values. Hashes need to compose with existing expiry, eviction, WATCH, transactions, AOF,
snapshots, and replication without introducing a cross-shard write-path lock.

## Decision

- Represent values as either `Str(Bytes)` or `Hash(HashMap<Bytes, Bytes>)`. A hash is one key for
  expiry, WATCH, eviction, and keyspace operations. String commands on hashes and hash commands on
  strings return Redis' `WRONGTYPE` error.
- Account strings as key bytes plus the 64-byte entry allowance. Account hashes as that same entry
  cost plus `field bytes + value bytes + 48-byte field allowance` per field. Update usage
  incrementally under the shard lock; verify it by recomputing the entry sizes in invariants.
  Growth through `HSET` uses the existing protected-key eviction and OOM path. Replay and snapshot
  loading never evict.
- Journal `HSET` and `HDEL` as strict RESP effects. `HINCRBY` and `HINCRBYFLOAT` journal the
  resulting field value as `HSET`, making replay deterministic. Transactions carry these effects
  inside the existing `__TXN` record.
- Write persistence snapshots as `KVDSNAP2`, with a per-entry type tag and length-delimited hash
  field/value pairs. Continue loading `KVDSNAP1` as string-only snapshots; reject unknown tags.
- Keep replication full resync RESP-based. Emit hash fields as `HSET` chunks of at most 1024 pairs
  and append `PEXPIREAT` for hashes with a TTL. This remains separate from the binary persistence
  snapshot format.
- Include hash values in `DEBUG DIGEST` with an XOR of per-field hashes so field iteration order
  does not affect the result.

## Consequences

- Hash writes preserve the shard-local memory-budget model and can evict only whole keys.
- Hash fields replicate and recover through the same journal effect parser as ordinary writes.
- Redis clients can use the listed hash commands, while full-resync chunks safely merge into one
  hash on the follower.
