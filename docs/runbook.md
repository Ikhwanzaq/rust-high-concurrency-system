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
| `--lua-time-limit` | 5000 | Milliseconds before `SCRIPT KILL` is available for a running script |
| `--lua-maxmemory` | 64 MiB | Per-worker Lua VM memory limit |
| `--tracking-table-max-keys` | 1000000 | Maximum retained tracked keys, divided across shards |
| `--shutdown-grace` | 5 | Seconds to drain on SIGTERM |
| `--dir` | unset (memory only) | Data directory; enables persistence and recovery at startup |
| `--appendonly` | `yes` | `no`: snapshots only (`--snapshot-interval`, `BGSAVE`, shutdown) |
| `--appendfsync` | `everysec` | `always` / `everysec` / `no`; see the table in [DESIGN](../DESIGN.md#aof-and-group-commit) |
| `--aof-rewrite-min-size` | 64 MiB | Rewrite when the AOF reaches this and the last snapshot's size; 0 = never |
| `--snapshot-interval` | 60 | Seconds, only with `--appendonly no`; 0 = never |
| `--replicaof` | unset (leader) | `host:port` of the leader; the node starts read-only and copies it |
| `--repl-backlog-size` | 16 MiB | Journal bytes a leader keeps for reconnecting followers; must exceed what is written during a full copy |
| `--repl-timeout` | 5 | Seconds of silence after which a follower reconnects; also the limit for a peer that stops reading |
| `--replica-priority` | 100 | Sentinel promotion priority; `0` makes this replica ineligible |
| `--replica-announce-port` | bound port | Port reported in `INFO replication` for Sentinel discovery; override when port-mapped |
| `--replica-announce-port` | bound port | Port reported in `INFO replication` for Sentinel replica discovery; override when port-mapped |
| `--min-replicas-to-write` | 0 | Reject leader writes unless this many replicas acknowledged within the lag limit |
| `--min-replicas-max-lag` | 10 | Seconds since the last `REPLCONF ACK` for a replica to count as good |
| `--cluster-enabled` | off | Enables Redis slot routing; requires `--dir` and persistent `nodes.json` |
| `--pubsub-buffer` | 1024 | Maximum queued messages per subscriber; a full queue disconnects that subscriber |

Logging: `RUST_LOG=debug` (default `info`).

`kvd-sentinel` accepts `--bind`, `--config`, `--monitor NAME,HOST,PORT,QUORUM`,
`--peers HOST:PORT,...`, `--announce-ip`, `--down-after-ms`, `--failover-timeout-ms`,
`--auth-user`, and `--auth-pass`. A config file uses Redis-style `sentinel monitor`,
`down-after-milliseconds`, `failover-timeout`, `parallel-syncs`, `auth-user`, and `auth-pass`
directives. `parallel-syncs` is accepted for compatibility; KVD reconfigures replicas one at a
time. Store the file on a writable persistent volume: Sentinel atomically rewrites its epochs and
known replicas/sentinels after state changes.

## Metrics and alerts

| Metric | Alert | Meaning / action |
|---|---|---|
| `kv_connections_rejected_total` | rate > 0 | Hitting `--max-clients`: raise it or find the leaking client |
| `kv_connections_active` | near max-clients | Same, earlier warning |
| `kv_blocked_clients` | sustained unexpected growth | Connections waiting on `BLPOP`, `BRPOP`, or `BLMOVE`; check producers, key names, and timeout behavior |
| `rate(kv_blocked_timeouts_total[5m])` | unexpectedly high | Blocking timeouts are frequent; check producer health and list-key routing |
| `rate(kv_blocked_served_total[5m])` | — | Number of blocked clients served by list writes |
| `kv_protocol_errors_total` | rate spike | Non-RESP traffic or oversized frames; check client versions |
| `kv_command_errors_total` / `kv_commands_total` | ratio > 1% | Clients sending wrong types/arity |
| `(kv_maxmemory_bytes > 0) and (kv_used_memory_bytes / kv_maxmemory_bytes > 0.9)` | sustained > 5 min | A leader is near its per-shard limits; increase memory or reduce key/value sizes. Replicas intentionally ignore local maxmemory and may exceed it. |
| `rate(kv_evicted_keys_total[5m])` | sustained rate > 0 | Eviction is active; investigate write volume, policy, and whether the configured budget is undersized |
| `kv_keys` | growth without bound | Check for keys without TTLs and review the configured memory policy |
| `kv_commands_total / kv_batches_total` | — | Average pipeline depth; ~1 means clients do not pipeline |
| `kv_aof_write_errors_total` | rate > 0 | AOF `write` failing (disk full?). Writes stall until it succeeds; free space |
| `kv_rewrite_failures_total` | rate > 0 | Snapshot failed; the AOF keeps growing. Check disk space and the log |
| `kv_aof_size_bytes` | far above `--aof-rewrite-min-size` | Rewrites are not completing |
| `kv_last_save_timestamp_seconds` | — | Last completed snapshot (0 = none since start) |
| `kv_recovery_truncated_bytes` | > 0 after a start | The previous run died mid-write; the torn record was dropped |
| `kv_aof_fsyncs_total`, `kv_snapshot_size_bytes`, `kv_rewrites_total`, `kv_recovery_snapshot_keys`, `kv_recovery_aof_records` | — | Informational |
| `kv_repl_link_up` | 0 on a follower for > 30 s | Follower cannot reach or sync with its leader; see its log ("replication link down") |
| `kv_repl_link_drops_total` | rate > 0 | Flapping link, or the follower keeps falling out of the backlog |
| `kv_repl_full_syncs_total` | rising without restarts | Backlog too small for the write rate: raise `--repl-backlog-size` |
| `kv_repl_connected_replicas` | below the expected count on the leader | A follower is gone |
| `client_tracking_disconnects_total` | rate > 0 | A tracked client stopped consuming invalidation pushes; investigate its read loop or disconnect behavior |
| `client_tracking_tracked_keys` / `client_tracking_table_bytes` | sustained growth toward configured capacity | Tracking table size and estimated memory; raise the bound or reduce cache key cardinality if evictions are frequent |
| `kv_scan_cursor_bytes` | sustained growth | Memory retained by large HSCAN/SSCAN/ZSCAN cursor snapshots; cursors expire after 60 seconds idle and the cache is capped at 1,024 entries |
| leader `master_repl_offset` minus follower `kv_repl_leader_offset` | growing | Follower cannot keep up (`INFO` on the leader shows `lag_bytes` per follower) |
| `kv_repl_is_replica`, `kv_repl_partial_syncs_total` | — | Informational |
| `kv_pubsub_channels`, `kv_pubsub_patterns` | — | Active local Pub/Sub channel and pattern counts |
| `kv_pubsub_messages_total` | — | Messages accepted into subscriber queues |
| `kv_pubsub_dropped_clients_total` | rate > 0 | Subscriber queues filled; check client read rate or increase `--pubsub-buffer` |

## Operations

### Client introspection and pause

Use `INFO server,clients,memory,stats,replication,keyspace` to inspect the server and live
workload. `CLIENT LIST [TYPE ...] [ID ...]` shows connection roles and activity; `CLIENT INFO`
reports the current connection. `CLIENT KILL` can target an ID, address, local address, user,
type, or age. `CLIENT UNBLOCK <id> [TIMEOUT|ERROR]` wakes a blocked command with a nil result or
an explicit unblock error. `SLOWLOG GET` and `INFO commandstats` help distinguish expensive
commands from connection or network pressure.

For planned failover, stop or fence application writers first. `CLIENT PAUSE <milliseconds> WRITE`
then holds new writes, `EVAL`/`EVALSHA` that can write, and `PUBLISH` while read commands continue.
Use `CLIENT PAUSE <milliseconds> ALL` only when all client commands must drain; it can also delay
the health checks used by clients. Replication I/O continues independently, as with Redis client
pausing. The active-expiry sweeper is suspended during a pause, so expiry cleanup may be delayed
until commands are unpaused. Confirm the promoted leader and routing before issuing
`CLIENT UNPAUSE`. A pause is temporary coordination, not a replacement for fencing the old leader
or verifying replica acknowledgements.

`CONFIG GET` accepts multiple glob patterns. `CONFIG SET` applies only runtime options supported by
KVD and validates the complete update before changing any setting. `CONFIG REWRITE` returns the
Redis-compatible no-config-file error. `CLIENT NO-TOUCH` remains unsupported.

- **ACLs**: use `--requirepass` for a single default-user password or `--aclfile /etc/kvd/users.acl`
  for Redis ACL `user` lines. `ACL SAVE` persists a complete file via temp-file/fsync/rename;
  `ACL LOAD` replaces users only after the whole file parses. Treat the file and command channel as
  secrets: passwords are stored as SHA-256 hashes, while `ACL LOG` records denied actions. ACL state
  is node-local, so distribute changes to every cluster node. Followers authenticate with
  `--masteruser`/`--masterauth`; `kvd-cluster --user <user> --pass <pass>` authenticates its admin
  connections, and `MIGRATE ... AUTH2 <user> <pass>` authenticates migration targets. Pub/Sub
  channel patterns are stored but not enforced until Pub/Sub is integrated.
- **RESP3 and tracking**: connections default to RESP2; send `HELLO 3` before enabling
  `CLIENT TRACKING ON`. `BCAST PREFIX p` invalidates matching writes without retaining per-key
  registrations. `OPTIN`/`OPTOUT` can be paired with `CLIENT CACHING YES|NO` for one-command
  control. `NOLOOP` suppresses notifications caused by the same client. `CLIENT GETREDIR` returns
  `-1`; `REDIRECT` is not supported until Pub/Sub channel `#6` is implemented. Flush-all delivers
  an `invalidate` push with a null key array. If the tracking table reaches its configured limit,
  entries are evicted with invalidations; a full push queue disconnects the client and increments
  `client_tracking_disconnects_total`.
- **Hashes**: `HSET`, `HSETNX`, `HGET`, `HMGET`, `HDEL`, `HLEN`, `HEXISTS`, `HGETALL`,
  `HKEYS`, `HVALS`, `HSTRLEN`, `HINCRBY`, and `HINCRBYFLOAT` operate on one hash key. A hash is
  one eviction victim; field storage is included in the shard budget. String and hash commands
  against the wrong value type return `WRONGTYPE`. `HGETALL` is O(n) and holds the shard lock
  while it copies the fields, so use it with care for very large hashes.
- **Sets and scans**: `SADD`, `SREM`, `SISMEMBER`, `SMISMEMBER`, `SMEMBERS`, `SCARD`, `SPOP`,
  `SRANDMEMBER`, `SMOVE`, `SINTER`, `SINTERCARD`, `SUNION`, `SDIFF`, and their STORE forms use
  one Set value per key. `SMOVE` and multi-key algebra require one cluster hash slot. `SCAN`
  supports `MATCH` and `TYPE`; use `redis-cli --scan --pattern 'prefix:*'` or
  `redis-cli --scan --type set`. `SSCAN`, `HSCAN`, and `ZSCAN` use cursors; large collections
  retain member-name snapshots in a bounded LRU, reported as `kv_scan_cursor_bytes` and
  `INFO scan_cursor_bytes`. Cursors can restart after idle expiry or eviction, so callers must
  tolerate duplicates and restart iteration when a cursor becomes unknown.
- **Lists**: `LPUSH`, `RPUSH`, `LPUSHX`, `RPUSHX`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `LINDEX`,
  `LSET`, `LTRIM`, `LREM`, `LINSERT`, `LPOS`, `LMOVE`, and `LMPOP` operate on list values;
  `LMOVE` and multipop commands can examine several keys. `BLPOP`, `BRPOP`, `BLMOVE`, `BLMPOP`,
  and `BZPOP*` timeouts are seconds; `XREAD` and `XREADGROUP` `BLOCK` values are integer
  milliseconds. Zero waits forever. Watch
  `kv_blocked_clients` and `INFO blocked_clients` when diagnosing consumers that are waiting longer
  than expected.
- **Sorted sets and sorting**: `ZUNION`, `ZINTER`, `ZDIFF`, `ZINTERCARD`, and `ZMPOP` read across
  multiple keys; their STORE forms and `ZRANGESTORE` replace a destination atomically. `BZMPOP`
  shares the FIFO blocking waiter path with `BZPOPMIN`/`BZPOPMAX`. `SORT` and `SORT_RO` can use
  `BY`/`GET` patterns to read external keys; in cluster mode those patterns must resolve within the
  command's slot. `SORT STORE` replaces its destination, including deleting it for an empty result.
- **Generic key commands**: `RENAME` preserves the source value and TTL at the destination, while
  `RENAMENX` leaves an existing destination unchanged. `TOUCH`, `EXPIRETIME`, and `PEXPIRETIME`
  expose key access and expiration metadata. `OBJECT ENCODING` reports the encoding selected from
  the stored value size and collection cardinality.
- **Snapshot compatibility**: `KVDSNAP3` includes the source shard count and per-shard AOF
  watermarks along with string, hash, and list tags. Recovery still accepts `KVDSNAP1` and
  `KVDSNAP2`, assigning them zero watermarks. Full replication resync remains RESP-based and
  carries `SYNCSHARD` markers so streamed effects can be filtered per key.
- **Transactions**: `MULTI`/`EXEC` makes the queued commands atomic to readers and commits their
  effects as one AOF/replication record. Queue-time errors dirty the transaction; runtime errors
  are returned per command and do not roll back successful effects. `WATCH` aborts `EXEC` with a
  null array when a watched key changes; retry the whole optimistic operation.
- **Lua scripts**: `EVAL`/`EVALSHA` hold the shards containing declared `KEYS` for the entire
  script, using the same lock ordering as `EXEC`; effects are replicated and persisted as one
  `__TXN` record. In cluster mode, every accessed key must be declared and owned by the receiving
  node. In non-cluster mode, undeclared keys are permitted only when they hash to a shard already
  locked by a declared key. `EVAL_RO` and `EVALSHA_RO` reject writes. The sandbox exposes base,
  table, string, and math only; `cjson`, `cmsgpack`, and `bit` are unsupported. A script exceeding
  `--lua-time-limit` continues to hold its key shards. Commands touching those shards wait
  asynchronously and return Redis's `BUSY` error once the script exceeds the limit; commands on
  unrelated shards continue. The sweeper and metrics renderer skip contended shards. `SCRIPT KILL`
  can stop a script only before a write, otherwise it returns `UNKILLABLE`. EVAL commands run in a
  dedicated Lua worker pool and await their result asynchronously. Each worker keeps a warm VM and
  acquires and releases the script's shard locks. `--lua-threads` sets the pool size and defaults to
  twice the runtime worker count. Scripts without declared keys do not lock shards.
- **Deploy / restart**: send SIGTERM and wait up to `--shutdown-grace` + 1 s, plus the final
  fsync or snapshot. Without `--dir` data is in memory only and a restart empties the store.
- **Persistence**: `kvd --dir /var/lib/kvd`. In Docker mount a volume and pass the flag:
  `docker run -v kvd-data:/data kvd --dir /data`. The image runs as uid 65532 and ships an empty
  `/data` owned by it, so a named volume works as is; a bind-mounted host directory must be
  writable by that uid.
- **Memory limit and replicas**: set `--maxmemory` and `--maxmemory-policy` on the leader. Evictions
  are journaled as `DEL` before their triggering write, so AOF recovery and replicas reproduce
  them. Replay and snapshots do not evict; after recovery an over-budget warning means the next
  memory-requiring write applies the configured policy. Replicas do not evict locally, matching Redis
  `replica-ignore-maxmemory yes`, and can use more memory than their local setting.
- **Large string offsets**: `SETRANGE` and `SETBIT` zero-fill through the requested offset. Their
  growth counts against the 512 MiB string cap and the shard memory budget; an oversized or
  over-budget offset is rejected before the zero-filled value is allocated. Prefer compact offsets
  and monitor `kv_used_memory_bytes` when bitmap keys grow.
- **Backup**: `redis-cli BGSAVE`, wait for `LASTSAVE` to change, copy `snapshot.*.kvs` and
  `appendonly.*.aof` together. One instance per directory; nothing locks it.
- **Start refused with "checksum mismatch" / "not a journal record" / "at byte N"**: the files are
  damaged beyond a torn tail and kvd did not touch them. Restore a backup, or, to accept the loss,
  truncate the named AOF at the reported byte (`truncate -s N file`), or delete the damaged
  snapshot (everything that was only in it is lost; the remaining AOF is still replayed).
- **Disk full**: writes stall (reads continue) and `kv_aof_write_errors_total` grows. Free space;
  writing resumes by itself and nothing acknowledged is lost.
- **fsync error**: kvd aborts on purpose (see DESIGN). Check the disk, then restart; recovery reads
  what really reached it.
- **Export to Redis**: `redis-cli BGSAVE` is not needed; the AOF is RESP:
  `redis-cli --pipe < appendonly.N.aof`.
- **Add a follower**: `kvd --replicaof leader:6379 [--dir ...]`, or `redis-cli REPLICAOF leader 6379`
  on a running node. Its keyspace is replaced by the leader's. Wait for
  `master_link_status:up` in `INFO`. The role is not saved: pass `--replicaof` on every start.
- **Sentinel failover**: run at least three Sentinels on independent failure domains for a
  majority. Configure each with the same `sentinel monitor` and the other Sentinel addresses:
  `kvd-sentinel --bind 0.0.0.0:26379 --config /var/lib/kvd-sentinel/sentinel.conf
  --monitor mymaster,leader,6379,1 --peers sentinel-b:26379,sentinel-c:26379`. Open the Sentinel
  port only to trusted clients and peers. Use
  `SENTINEL ckquorum mymaster` to check that quorum and majority authorization are reachable and
  `SENTINEL get-master-addr-by-name mymaster` from Sentinel-aware clients. A forced switch can be
  requested with `SENTINEL failover mymaster`; confirm the resulting address before sending writes.
  On replica nodes set `--replica-priority 0` to exclude a candidate. For split-brain protection,
  configure `--min-replicas-to-write 1 --min-replicas-max-lag 2` on every node. An isolated old
  leader then returns `NOREPLICAS Not enough good replicas to write.` after its ACKs age out.
  Sentinels exchange direct RESP `SENTINEL HELLO` messages with configured peers because this KVD
  stack has no Pub/Sub transport for Redis' `__sentinel__:hello` channel. Sentinel currently
  monitors standalone replication only; per-partition-group failover is out of scope. A returning
  old leader is demoted and synchronized from the promoted master.
- **Manual failover**: if no Sentinel is configured, stop writers, verify the old leader is fenced,
  promote the highest-offset follower with `redis-cli REPLICAOF NO ONE`, reconfigure other
  followers with `REPLICAOF newleader 6379`, and restart the old leader as a follower. Writes the
  old leader acknowledged but had not sent are lost unless the client used `WAIT 1 <ms>` and got
  `1` back.
- **Planned switch**: stop writers, `redis-cli WAIT <followers> 5000` on the leader until it
  returns the full count, then promote as above.
- **Health**: `curl :9121/healthz` or `redis-cli PING`.
- **Inspect**: `redis-cli INFO`, `redis-cli DBSIZE`.
- **Load test**: `kvbench --addr host:6379 --conns 50 --pipeline 16`.
- **Tracking load test**: start metrics, then run
  `python3 scripts/tracking_bench.py --addr host:6379 --metrics host:9121`; it preloads 100k keys,
  uses 50 RESP3 tracking clients with pipeline 16, and reports tracked-key count and estimated table
  bytes.
- **Static cluster**: start each node with `--cluster-enabled --dir <node-dir>`, then run
  `kvd-cluster create host-a:6379 host-b:6379 host-c:6379`. Use
  `kvd-cluster reshard --seed host-a:6379 --from <node-id> --to <node-id> --slots N` to move slots,
  and `kvd-cluster check --seed host-a:6379` to verify ownership agreement. `CLUSTER SETCONFIG` and
  `SETSLOT` (including KVD's `SETSLOT BATCH` admin extension) are accepted from any client: firewall
  cluster endpoints so only trusted operators can reach them. Redis-compatible slot routing does
  not include gossip or automatic failover.
- **Compose cluster**: `docker compose --profile cluster up` starts three nodes and runs the
  one-shot `cluster-init` service. Clients on the Compose network should use the advertised
  `kvd-a`, `kvd-b`, and `kvd-c` endpoints; host-published ports are 16379–16381, but redirects use
  the Compose service names.
- **Migration**: KVD's `DUMP` payload is versioned and checksummed but not Redis-RDB-compatible.
  `MIGRATE` waits for target acknowledgements and rechecks source key versions before deletion.
- **Pub/Sub**: subscriptions and published messages are not persisted or replicated. Slow
  subscribers are disconnected when their bounded queue fills; publishers never block on sockets.
- **Keyspace notifications**: disabled by default. Set `--notify-keyspace-events KEA` at startup
  or use `CONFIG SET notify-keyspace-events KEA`; inspect the canonical value with
  `CONFIG GET notify-keyspace-events`. Subscribe to `__keyspace@0__:<key>` to receive event names
  or `__keyevent@0__:<event>` to receive keys. KVD uses database 0; notifications are node-local
  and are not persisted or replicated. Classes include `g` (generic), `$` (strings), `l` (lists),
  `s` (sets), `h` (hashes), `z` (sorted sets), `t` (streams), `x` (expiry), `e` (eviction),
  `m` (key misses), and `n` (new keys). `A` enables all data classes except key-miss and new-key
  events.
