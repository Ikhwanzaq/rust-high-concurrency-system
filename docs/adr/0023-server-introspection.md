# ADR-0023: Redis-compatible server introspection

## Status

Accepted

## Context

Redis clients do not use only data commands. `redis-cli --stat`, `redis-benchmark`, monitoring
exporters, and failover tooling query `INFO`, `CONFIG`, `CLIENT`, and `SLOWLOG`. KVD's previous
server introspection returned a small KVD-specific `INFO` reply, duplicated its implementation,
and lacked the `CONFIG GET save` response required by `redis-benchmark`. There was also no
connection registry for inspection, filtering, or promptly killing blocked clients.

## Decision

- Keep a shared client registry keyed by stable connection IDs. A connection owns its mutable
  metadata and updates it from its task; the registry's parking-lot mutex is used for connection
  insertion/removal and to clone entries for explicit inspection. Never retain the registry lock
  across an await.
- Give each connection a kill watch. The normal request loop, blocked list/stream waits, script
  waits, Pub/Sub loop, and replication serving observe the watch so `CLIENT KILL` and
  `CLIENT UNBLOCK` do not depend on idle timeouts.
- Implement Redis 7.4 `CLIENT` list/info/kill filters, library metadata, no-evict state, reply
  control, pause/unpause, and unblock behavior. `CLIENT NO-TOUCH` is intentionally unsupported;
  it returns Redis's unknown-subcommand error shape until KVD can update last-access state at all
  relevant read sites.
- Use one section-aware `INFO` renderer for ordinary, transactional, and script execution.
  Preserve KVD fields alongside Redis fields. Keyspace counts are best-effort and use nonblocking
  shard locks so an introspection request cannot wait behind a long transaction.
- Record command statistics in per-command atomic counters using one monotonic start/end pair per
  dispatched command. Add SLOWLOG samples only when a command exceeds the configured threshold;
  argument count and size are bounded. `CONFIG RESETSTAT` clears command/error/slowlog and exposed
  runtime statistics.
- Make `CONFIG GET` accept multiple patterns and deduplicate keys. `CONFIG SET` validates every
  pair before applying any update, and only changes runtime settings that KVD can safely apply.
  `CONFIG REWRITE` reports that KVD has no active config file.
- `CLIENT PAUSE WRITE` gates client writes, write-capable scripts, and publish operations while
  reads continue. `ALL` gates client commands. Gates wait asynchronously without holding store or
  registry locks; replication I/O remains independent. Failover procedures must still fence the
  old leader and verify replica acknowledgements.

## Consequences

Redis CLI tools and compatible exporters can inspect KVD without a custom adapter. Client kill and
unblock operations have bounded wake-up latency even when their target is blocked or subscribed.
Per-command timing adds a pair of monotonic clock reads and atomic counter updates to dispatch;
five interleaved release-build P16 runs (`-n 10000000 -c 50 -P 16 -d 32 -r 100000 -t set,get`,
AOF disabled, 128 shards) measured median GET throughput of 845,094 ops/s on the base and 871,764
ops/s on this revision (+3.16%), and median SET throughput of 742,832 and 842,815 ops/s (+13.46%).
Because neither command regressed, timing was not coarsened or sampled.

Some buffer and memory-accounting values are zero or approximate because KVD does not retain the
same per-client output queue and allocator details as Redis. `INFO` preserves Redis section and
field names where available and also reports KVD-specific metrics. Runtime config values that KVD
cannot apply remain unsupported rather than being reported as mutable.
