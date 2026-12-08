# ADR-0022: Redis 7.4 command coverage

## Context

Redis compatibility depends on command replies, key access, notifications, and persistence behavior
agreeing across standalone, cluster, transaction, script, and replica execution paths. Multi-key
operations must be atomic across shard boundaries, while journal replay and full resync must remain
safe when effects are applied more than once.

## Decision

- Add the requested generic, list, hash, sorted-set, and sorting commands using Redis 7.4 as the
  protocol and error oracle. Keep Redis's RESP2/RESP3 reply shapes, numeric scores, errors, and
  command metadata.
- Route every multi-key operation through the existing ordered shard transaction path. SORT
  `BY`/`GET` patterns lock the keyspace atomically; cluster mode rejects patterns that may access
  different slots with Redis's command-specific errors.
- Journal `RENAME` as source deletion followed by a destination full-value overwrite with its
  remaining TTL. Store operations replace the destination as a whole or delete it for an empty
  result. `LINSERT` uses the list watermark to avoid duplicate insertion during replay.
- Reuse FIFO list and sorted-set blocking waiters for `BLMPOP` and `BZMPOP`, including count-based
  pops and key-deletion flags. Their notifications are emitted only after the operation succeeds.
- Emit the corresponding Redis keyspace events in command order. Recovery and replica effect
  application do not emit command notifications.
- Compare command replies against Redis 7.4 in RESP2 and RESP3. Random replies are checked for
  shape, count, uniqueness, and membership; `OBJECT IDLETIME` is compared approximately.

## Consequences

Command parsing, ACL metadata, cluster routing, key tracking, MULTI, and Lua all share the new
command key specifications. Blocking variants are dispatched through the blocking waiter path for
ordinary clients; calls from Lua execute without waiting, as Redis scripts do.

KVD remains single-database and uses database-zero keyspace notification channels. The pre-existing
RESP2 one-element `ZPOPMIN`/`ZPOPMAX` reply discrepancy is tracked separately and is not changed by
this decision.

## Performance

The release-build microbenchmarks compare base `dfd8168` with `perf/command-hotpaths`; each value
is the median of three interleaved `redis-benchmark -n 10000` runs. KVD used 128 shards with AOF
disabled. The fixed data was two 100-member sorted sets (`left:000..099` scored `0..99`,
`right:000..099` scored `100..199`) and a 100-element list with `item:050` at index 50. Latencies
are p50/p99 in milliseconds.

| Command / load | Base ops/s (p50 / p99) | Feature ops/s (p50 / p99) |
|---|---:|---:|
| `ZUNIONSTORE`, 50 clients, P16 | 4,552 (160.895 / 364.287) | 9,597 (80.959 / 148.351) |
| `ZUNIONSTORE`, 1 client, P1 | 4,533 (0.151 / 1.431) | 9,551 (0.087 / 0.175) |
| `LPOS`, 50 clients, P16 | 153,846 (4.959 / 9.703) | 588,235 (1.175 / 2.183) |
| `LPOS`, 1 client, P1 | 31,949 (0.023 / 0.047) | 32,154 (0.023 / 0.039) |
| `LLEN`, 50 clients, P16 | 1,111,111 (0.351 / 0.847) | 1,000,000 (0.407 / 0.863) |
| `LLEN`, 1 client, P1 | 28,571 (0.023 / 0.039) | 34,722 (0.023 / 0.039) |

The P16 GET/SET check (`-d 32 -r 100000 -t set,get`) measured SET at 909,091 ops/s
(0.407/0.951 ms p50/p99) on base and 1,111,111 (0.383/0.719 ms) on the feature. GET measured
1,000,000 (0.423/0.543 ms) and 1,000,000 (0.391/2.111 ms), respectively; throughput was unchanged,
with a higher feature p99 in this sample.

An AOF `appendfsync always` probe with the same sorted-set data measured 4,677 appended bytes per
`ZUNIONSTORE`, both for an absent and an existing destination. The record contains exactly one
`DEL`, one full `ZADD` for 200 members, and transaction framing.
