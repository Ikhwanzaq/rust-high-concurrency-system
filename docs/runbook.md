# Runbook

## Flags

| Flag | Default | Notes |
|---|---|---|
| `--bind` | `127.0.0.1:6379` | Use `0.0.0.0:6379` in containers (the image does) |
| `--metrics` | `127.0.0.1:9121` | `/metrics`, `/healthz`; empty string disables |
| `--shards` | 16 × cores | Rounded up to a power of two |
| `--threads` | cores | tokio worker threads |
| `--maxmemory` | 0 (unlimited) | Bytes, or `kb`/`mb`/`gb` (1024-based); divided per shard |
| `--maxmemory-policy` | `noeviction` | `noeviction`, `allkeys-lru`, `volatile-lru`, `allkeys-random` |
| `--max-clients` | 10000 | Also check `ulimit -n` is higher |
| `--max-bulk` | 16 MiB | Largest value/argument |
| `--idle-timeout` | 0 (off) | Seconds |
| `--shutdown-grace` | 5 | Seconds to drain on SIGTERM |

Logging: `RUST_LOG=debug` (default `info`).

## Metrics and alerts

| Metric | Alert | Meaning / action |
|---|---|---|
| `kv_connections_rejected_total` | rate > 0 | Hitting `--max-clients`: raise it or find the leaking client |
| `kv_connections_active` | near max-clients | Same, earlier warning |
| `kv_protocol_errors_total` | rate spike | Non-RESP traffic or oversized frames; check client versions |
| `kv_command_errors_total` / `kv_commands_total` | ratio > 1% | Clients sending wrong types/arity |
| `(kv_maxmemory_bytes > 0) and (kv_used_memory_bytes / kv_maxmemory_bytes > 0.9)` | sustained > 5 min | Near the configured per-shard memory limits; increase memory or reduce key/value sizes |
| `rate(kv_evicted_keys_total[5m])` | sustained rate > 0 | Eviction is active; investigate write volume, policy, and whether the configured budget is undersized |
| `kv_keys` | growth without bound | Check for keys without TTLs and review the configured memory policy |
| `kv_commands_total / kv_batches_total` | — | Average pipeline depth; ~1 means clients do not pipeline |

## Operations

- **Deploy / restart**: send SIGTERM and wait up to `--shutdown-grace` + 1 s. Data is in memory
  only; a restart empties the store.
- **Health**: `curl :9121/healthz` or `redis-cli PING`.
- **Inspect**: `redis-cli INFO`, `redis-cli DBSIZE`.
- **Load test**: `kvbench --addr host:6379 --conns 50 --pipeline 16`.
