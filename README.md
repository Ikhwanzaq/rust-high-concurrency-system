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

## Quick start

```bash
cargo run --release -- --bind 127.0.0.1:6379      # metrics on 127.0.0.1:9121
redis-cli SET k v EX 10 && redis-cli TTL k
cargo run --release -- --maxmemory 256mb --maxmemory-policy allkeys-lru
cargo run --release --bin kvbench -- --conns 50 --pipeline 16
./ci/local.sh            # merge gate: fmt, clippy, tests, docker build + SIGTERM smoke, links
./ci/local.sh --bench    # also the kvd vs Redis comparison
```

Docker: `docker build -t kvd . && docker run -p 6379:6379 -p 9121:9121 kvd`.

| Memory flag | Default | Notes |
|---|---|---|
| `--maxmemory` | `0` (unlimited) | Bytes, or a `kb`, `mb` or `gb` suffix (1024-based) |
| `--maxmemory-policy` | `noeviction` | `noeviction`, `allkeys-lru`, `volatile-lru` or `allkeys-random` |

With `noeviction`, memory-requiring writes that exceed the per-shard budget return an OOM error.
LRU and random policies evict keys when needed; `volatile-lru` only selects keys with a TTL.

## Commands

`PING ECHO GET SET [EX|PX|NX|XX|KEEPTTL|GET] DEL UNLINK EXISTS INCR DECR INCRBY DECRBY MGET MSET
EXPIRE PEXPIRE TTL PTTL PERSIST DBSIZE FLUSHALL FLUSHDB SELECT 0 INFO QUIT`, plus `COMMAND`,
`CONFIG` and `CLIENT` stubs for client handshakes. `SET`, `MSET`, and new/growing increments
respect the configured memory limit; reads and deletion commands remain available after OOM.
Replies and error strings match Redis.

## Docs

- [DESIGN.md](DESIGN.md) — connection model, store, expiry, limits, shutdown
- [ADRs](docs/adr) — lock striping vs shard-per-core, backpressure, lingering close, per-shard eviction
- [Runbook](docs/runbook.md) — flags, metrics, alerts

## CI

GitHub Actions minutes are unavailable on this account, so [`ci/local.sh`](ci/local.sh) is the
merge gate; the [workflow](.github/workflows/ci.yml) is manual-only and runs the same script.
