# rust-high-concurrency-system

`kvd`: a sharded, Redis-compatible (RESP2) in-memory key-value server on tokio. Works with
`redis-cli`, `redis-benchmark` and any Redis client for the supported commands, uses every core,
and stays well-behaved under hostile load: bounded memory per connection, backpressure on slow
consumers, connection limits, and a graceful shutdown that answers every command it executed.

```
clients ─TCP─▶ accept loop ─(semaphore: max-clients)─▶ 1 task per connection
                                                       │ parse all buffered commands (zero-copy)
                                                       │ execute against the store
                                                       │ one write_all per batch
                                                       ▼
                       Store: 2^k shards × Mutex<HashMap + expiry heap>
                       multi-key ops lock shards in ascending order (atomic, deadlock-free)
                       snapshots briefly lock all shards, then serialize off-thread
```

## Results

Same 8 vCPU VM for server and client, 1M requests, 80% GET / 20% SET, 32 B values, 100k keys.
Redis 7.4 runs with persistence off. Numbers are from [`scripts/bench.sh`](scripts/bench.sh);
rerun it on your machine before quoting them.

| Client load | kvd | Redis 7.4 |
|---|---|---|
| kvbench, 50 conns, no pipelining | 202k ops/s, p99 0.53 ms | 120k ops/s, p99 0.84 ms |
| kvbench, 50 conns, pipeline 16 | 2.11M ops/s, p99 0.93 ms | 0.73M ops/s, p99 2.08 ms |
| kvbench, 200 conns, pipeline 16 | 0.87M ops/s, p99 1.80 ms | 0.61M ops/s, p99 15.4 ms |
| redis-benchmark SET, 50 conns, P16 | 790k rps | 600k rps |
| redis-benchmark GET, 50 conns, P16 | 847k rps | 706k rps |

Redis is single-threaded on purpose; the point is not "faster than Redis" but that the
lock-striped design scales with cores without giving up atomic multi-key commands. The client
competes for the same 8 cores, which caps both servers.

## What is tested

| Property | Test |
|---|---|
| Every split of the input stream parses identically; garbage never panics | [`resp.rs`](src/resp.rs) (incl. proptest) |
| Store accounting and key slots stay exact across random mutations; sampled LRU protects hot keys | [`store.rs`](src/store.rs) |
| `maxmemory` evicts under pipelined writes and noeviction OOM keeps TCP open | [`maxmemory_allkeys_lru_evicts_during_pipelined_sets`](tests/server.rs), [`noeviction_oom_keeps_tcp_connection_open`](tests/server.rs) |
| 32 clients × 1000 `INCR` return exactly `1..=32000`, no duplicates | [`concurrent_incr_is_linearizable`](tests/server.rs) |
| `MGET` never observes a half-applied `MSET` across shards | [`mset_mget_are_atomic_over_tcp`](tests/server.rs) |
| A client that never reads gets backpressure, others are not slowed | [`slow_consumer_gets_backpressure_and_is_isolated`](tests/server.rs) |
| Shutdown mid-pipeline: answered == applied, idle clients see EOF | [`graceful_shutdown_answers_everything_it_executed`](tests/server.rs) |
| Expired keys are reclaimed without being read | [`active_expiry_reclaims_untouched_keys`](tests/server.rs) |
| Max-clients rejects with a Redis error and recovers | [`max_clients_rejects_then_recovers`](tests/server.rs) |
| Oversized/malformed frames close the connection with an error | [`protocol_errors_and_limits_close_the_connection`](tests/server.rs) |
| Snapshot codec rejects corruption/truncation; restart preserves values and TTLs | [`persist.rs`](src/persist.rs), [`server.rs`](tests/server.rs) |
| Cross-shard MSET snapshots are consistent; BGSAVE remains responsive | [`store.rs`](src/store.rs), [`server.rs`](tests/server.rs) |

## Quick start

```bash
cargo run --release -- --bind 127.0.0.1:6379      # metrics on 127.0.0.1:9121
redis-cli SET k v EX 10 && redis-cli TTL k
cargo run --release -- --maxmemory 256mb --maxmemory-policy allkeys-lru
cargo run --release -- --dir ./data --save-interval 60
cargo run --release --bin kvbench -- --conns 50 --pipeline 16
./ci/local.sh            # merge gate: fmt, clippy, tests, Docker persistence smoke, links
./ci/local.sh --bench    # also the kvd vs Redis comparison
```

Docker: `docker build -t kvd . && docker run -p 6379:6379 -p 9121:9121 -v kvd-data:/data kvd`.

| Memory flag | Default | Notes |
|---|---|---|
| `--maxmemory` | `0` (unlimited) | Bytes, or a `kb`, `mb` or `gb` suffix (1024-based) |
| `--maxmemory-policy` | `noeviction` | `noeviction`, `allkeys-lru`, `volatile-lru` or `allkeys-random` |
| `--dir` | unset | Enable snapshots in this directory; disabled when omitted |
| `--save-interval` | `60` seconds | Periodic save interval; `0` disables periodic saves |
| `--ignore-corrupt-dump` | off | Quarantine an invalid `dump.kvd` and start empty |

With `noeviction`, memory-requiring writes that exceed the per-shard budget return an OOM error.
LRU and random policies evict keys when needed; `volatile-lru` only selects keys with a TTL.

## Persistence

With `--dir`, `SAVE` writes a synchronous snapshot, `BGSAVE` starts one in the background,
`LASTSAVE` returns the last successful save time, and `INFO`/`/metrics` expose save status and
duration. Periodic saves run only while there are unsaved mutations; graceful shutdown writes a
final snapshot. A missing `dump.kvd` starts empty. Corrupt dumps fail startup unless
`--ignore-corrupt-dump` is set. The Docker image stores snapshots under `/data`; mount a persistent
volume there.

The snapshot is a globally consistent point-in-time view. Shards are locked in order while
`Bytes` entries are cloned and expired keys are skipped, then locks are released before encoding
and durable file replacement. See [DESIGN.md](DESIGN.md#persistence) and the
[snapshot ADR](docs/adr/0005-snapshot-persistence.md) for durability and recovery details.

Release measurements on this host:

| Workload | Result |
|---|---|
| Snapshot 1M keys before pre-sizing/parallel cloning (3-run median) | 314,311 µs shard-lock pause; 1.672 s total save |
| Snapshot 1M keys with pre-sized parallel cloning (3-run median) | 74,894 µs shard-lock pause (53.5–157.1 ms range); 1.817 s total save; 133,000,029-byte file |
| `kvbench`, 5M requests, 50 conns, P16, no `--dir` (3-run median; before snapshot optimization) | 2,337,786 ops/s, p99 0.885 ms |
| Same `kvbench` workload, `--dir` + 1-second periodic saves (3-run median; before snapshot optimization) | 2,279,078 ops/s, p99 0.882 ms; each run observed a periodic save in progress |

## Commands

`PING ECHO GET SET [EX|PX|NX|XX|KEEPTTL|GET] DEL UNLINK EXISTS INCR DECR INCRBY DECRBY MGET MSET
EXPIRE PEXPIRE TTL PTTL PERSIST DBSIZE FLUSHALL FLUSHDB SELECT 0 INFO SAVE BGSAVE LASTSAVE QUIT`, plus `COMMAND`,
`CONFIG` and `CLIENT` stubs for client handshakes. `SET`, `MSET`, and new/growing increments
respect the configured memory limit; reads and deletion commands remain available after OOM.
Replies and error strings match Redis.

## Docs

- [DESIGN.md](DESIGN.md) — connection model, store, expiry, limits, shutdown, persistence
- [ADRs](docs/adr) — lock striping vs shard-per-core, backpressure, lingering close, eviction, persistence
- [Runbook](docs/runbook.md) — flags, metrics, alerts

## CI

GitHub Actions minutes are unavailable on this account, so [`ci/local.sh`](ci/local.sh) is the
merge gate; the [workflow](.github/workflows/ci.yml) is manual-only and runs the same script.
