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
| `--dir` | unset | Enables `dump.kvd` snapshots in this directory |
| `--save-interval` | 60 seconds | Periodic save interval; 0 disables periodic saves |
| `--ignore-corrupt-dump` | off | Quarantine an invalid snapshot and start empty |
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
| `increase(kv_snapshot_failures_total[5m])` | > 0 | Snapshot write failed; inspect logs, permissions, and free disk space |
| `time() - kv_snapshot_last_success_unixtime` | > 2 × save interval, when `--dir` is enabled | Snapshot age is stale; inspect dirty count and periodic-save status |
| `kv_snapshot_in_progress` | stuck at 1 | A save may be blocked on disk I/O; inspect process and filesystem health |
| `kv_keys` | growth without bound | Check for keys without TTLs and review the configured memory policy |
| `kv_commands_total / kv_batches_total` | — | Average pipeline depth; ~1 means clients do not pipeline |

## Operations

- **Deploy / restart**: send SIGTERM and wait up to `--shutdown-grace` + 1 s. With `--dir`,
  shutdown writes a final snapshot; without it, a restart empties the store.
- **Health**: `curl :9121/healthz` or `redis-cli PING`.
- **Inspect**: `redis-cli INFO`, `redis-cli DBSIZE`.
- **Load test**: `kvbench --addr host:6379 --conns 50 --pipeline 16`.
- **Save now**: use `redis-cli BGSAVE`, then watch `INFO`/`LASTSAVE` or snapshot metrics until the
  save finishes. `SAVE` blocks the client until the durable rename completes.
- **Backup**: wait for a successful save (`LASTSAVE` advances and
  `kv_snapshot_in_progress` is 0), then copy `dump.kvd` from the configured directory to the
  backup destination.
- **Restore**: stop kvd, place the backup as `<dir>/dump.kvd`, then restart. A corrupt dump fails
  startup by default; use `--ignore-corrupt-dump` only when intentionally starting empty after
  quarantining the bad file.
