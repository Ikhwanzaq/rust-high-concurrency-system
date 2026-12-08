# rust-high-concurrency-system

`kvd`: a sharded, Redis-compatible in-memory key-value server on tokio. RESP2 is the connection
default; `HELLO 3` negotiates RESP3. It works with `redis-cli`, `redis-benchmark` and any Redis
client for the supported commands, uses every core,
and stays well-behaved under hostile load: bounded memory per connection, backpressure on slow
consumers and Pub/Sub subscribers, connection limits, and a graceful shutdown that answers every
command it executed.

## Feature surface

| Data type | Representative commands |
|---|---|
| Strings, Bitmaps, and HyperLogLog | `APPEND`, `GETRANGE`, `SETRANGE`, `SETBIT`, `BITFIELD`, `PFADD`, `PFCOUNT`, `PFMERGE` |
| Keyspace notifications | `--notify-keyspace-events`, `CONFIG GET/SET`, `__keyspace@0__:<key>`, `__keyevent@0__:<event>` |

```
clients ─TCP─▶ accept loop ─(semaphore: max-clients)─▶ 1 task per connection
                                                       │ parse all buffered commands (zero-copy)
                                                       │ execute against the store
                                                       │ MULTI/EXEC locks its shard set once
                                                       │ one write_all per batch
                                                       ▼
                       Store: 2^k shards × Mutex<1,024-bucket map + expiry heap>
                       multi-key ops lock shards in ascending order (atomic, deadlock-free)
```

## Results

Same 8 vCPU VM for server and client, 32 B values, 100k keys, 80% GET / 20% SET unless noted.
2M requests per row (200k under `always`). Both servers write their AOF to the same ext4 virtual
disk. Numbers are one run of [`scripts/bench.sh`](scripts/bench.sh) (`./ci/local.sh --bench`);
rerun it on your machine before quoting them. ops/s, p99 in parentheses.

**Persistence off**

| Client load | kvd | Redis 7.4 |
|---|---|---|
| kvbench, 50 conns, no pipelining | 174k (0.64 ms) | 92k (3.98 ms) |
| kvbench, 50 conns, pipeline 16 | 1.45M (3.62 ms) | 0.62M (6.72 ms) |
| kvbench, 200 conns, pipeline 16 | 1.74M (10.6 ms) | 0.59M (17.6 ms) |
| kvbench, 200 conns, pipeline 16, 100% SET | 2.29M (5.01 ms) | 0.66M (14.8 ms) |
| redis-benchmark SET, 50 conns, P16 | 824k rps | 642k rps |
| redis-benchmark GET, 50 conns, P16 | 819k rps | 747k rps |
| redis-benchmark ZADD, 50 conns, P16, single key | 111k rps | 485k rps |
| redis-benchmark ZADD, 50 conns, P16, single key, kvd `--threads 1` | 294k rps | 485k rps |
| redis-benchmark ZADD, 50 conns, P16, 100k random keys | 802k rps | 605k rps |

**AOF, `appendfsync everysec`** (kvd `--dir`, Redis `--appendonly yes`)

| Client load | kvd | Redis 7.4 |
|---|---|---|
| 50 conns, no pipelining | 165k (0.78 ms) | 103k (1.91 ms) |
| 50 conns, pipeline 16 | 1.68M (1.23 ms) | 0.58M (5.27 ms) |
| 200 conns, pipeline 16 | 2.11M (3.69 ms) | 0.66M (10.6 ms) |
| 200 conns, pipeline 16, 100% SET | 0.39M (49.6 ms) | 0.45M (17.6 ms) |

**AOF, `appendfsync always`** (every reply waits for an fsync)

| Client load | kvd | Redis 7.4 |
|---|---|---|
| 50 conns, no pipelining | 95k (5.42 ms) | 47k (7.24 ms) |
| 50 conns, pipeline 16 | 0.77M (5.23 ms) | 0.39M (5.50 ms) |
| 200 conns, pipeline 16 | 1.27M (8.69 ms) | 0.46M (25.2 ms) |
| 200 conns, pipeline 16, 100% SET | 1.05M (11.1 ms) | 0.30M (32.5 ms) |

Read these with care:

- Run-to-run spread on this VM is large, up to about ±30% on most rows. The `everysec` 100% SET
  row is the least stable: four more runs of it gave kvd 0.64M to 1.06M and Redis 0.39M to 0.49M,
  and the slow kvd runs show a single stall of about 0.4 s (p99.9), most likely `write` blocked
  behind the background fsync of the same file. It is the one row where kvd lost to Redis.
- The disk is virtual; an fsync here costs well under a millisecond. On a disk with slower or
  honest fsync the `always` rows drop for both servers.
- `always` with group commit is faster than Redis mostly because many connections share one
  fsync; with a single unpipelined connection there is nothing to share.
- The ZADD rows are medians of three 2M-request runs (`-r 100000`, `-c 50`, `-P 16`) with
  persistence off and kvd using 16 shards. The single-key rows use `redis-benchmark -t zadd`;
  the single-worker row starts kvd with `--threads 1`. The multi-key row uses
  `ZADD z:__rand_int__ __rand_int__ m:__rand_int__`; `DBSIZE` was 100,000 on both servers.
- The multi-key KVD ZADD runs ranged from 526k to 895k ops/s, so the table reports their median.

Redis is single-threaded on purpose; the point is not "faster than Redis" but that the
lock-striped design scales with cores without giving up atomic multi-key commands. The client
competes for the same 8 cores, which caps both servers.

### Sorted-set and list hot paths

Release-build microbenchmarks compared base `dfd8168` with `perf/command-hotpaths`, using
`redis-benchmark -n 10000` for three interleaved runs per server. KVD used 128 shards, AOF off,
and the same fixed data on both builds: two 100-member sorted sets (`left:000..099` scored
`0..99`, `right:000..099` scored `100..199`) and a 100-element list with `item:050` at index 50.
Each cell reports median ops/s (p50/p99 latency in ms).

| Command / load | Base | `perf/command-hotpaths` |
|---|---:|---:|
| `ZUNIONSTORE`, 50 clients, P16 | 4,552 (160.895 / 364.287) | 9,597 (80.959 / 148.351) |
| `ZUNIONSTORE`, 1 client, P1 | 4,533 (0.151 / 1.431) | 9,551 (0.087 / 0.175) |
| `LPOS`, 50 clients, P16 | 153,846 (4.959 / 9.703) | 588,235 (1.175 / 2.183) |
| `LPOS`, 1 client, P1 | 31,949 (0.023 / 0.047) | 32,154 (0.023 / 0.039) |
| `LLEN`, 50 clients, P16 | 1,111,111 (0.351 / 0.847) | 1,000,000 (0.407 / 0.863) |
| `LLEN`, 1 client, P1 | 28,571 (0.023 / 0.039) | 34,722 (0.023 / 0.039) |

The P16 GET/SET regression check used `-d 32 -r 100000 -t set,get`. SET measured 909,091
(0.407 / 0.951) on base and 1,111,111 (0.383 / 0.719) on the feature; GET measured 1,000,000
(0.423 / 0.543) and 1,000,000 (0.391 / 2.111), respectively. GET throughput was unchanged, though
its feature p99 was higher in this three-run sample.

With AOF enabled and the same sorted-set data, both the first and steady-state `ZUNIONSTORE`
appended 4,677 bytes: one `DEL` effect, one full `ZADD` for 200 members, and transaction framing.
The single `DEL` is emitted whether the destination exists or not.

## What is tested

| Property | Test |
|---|---|
| String, bitmap, and HLL command semantics, Redis 7.4 byte compatibility, and idempotent AOF replay | [`strings_bits_hll_diff.py`](scripts/strings_bits_hll_diff.py), [`strings_bits_hll.rs`](tests/strings_bits_hll.rs) |
| Keyspace notification flags, ordered Redis 7.4 event streams, expiry, eviction, transactions, Lua, RESP3, replication, and recovery | [`keyspace_notifications_diff.py`](scripts/keyspace_notifications_diff.py), [`keyspace_notifications.rs`](tests/keyspace_notifications.rs), [`notify.rs`](src/notify.rs) |
| Every split of the input stream parses identically; garbage never panics | [`resp.rs`](src/resp.rs) (incl. proptest) |
| Store accounting and key slots stay exact across random mutations; sampled LRU protects hot keys | [`store.rs`](src/store.rs) |
| `maxmemory` evicts under pipelined writes and noeviction OOM keeps TCP open | [`maxmemory_allkeys_lru_evicts_during_pipelined_sets`](tests/server.rs), [`noeviction_oom_keeps_tcp_connection_open`](tests/server.rs) |
| 32 clients × 1000 `INCR` return exactly `1..=32000`, no duplicates | [`concurrent_incr_is_linearizable`](tests/server.rs) |
| Redis 7.4 client registry, kill/unblock, pause, INFO, SLOWLOG, CONFIG and concurrent lifecycle behavior | [`introspection.rs`](tests/introspection.rs), [`introspection_diff.py`](scripts/introspection_diff.py) |
| `MGET` never observes a half-applied `MSET` across shards | [`mset_mget_are_atomic_over_tcp`](tests/server.rs) |
| Hash commands, type errors, overflow and float formatting follow the Redis contract | [`hash_commands_and_wrongtype_semantics`](tests/server.rs) |
| Sorted-set commands, score ordering, flags, WRONGTYPE, and blocking FIFO behavior | [`sorted_set_commands_match_redis_order_and_errors`](tests/server.rs), [`blocking_zset_pops_are_fifo_and_multi_is_nonblocking`](tests/server.rs) |
| 2,000 × 200 randomized sorted-set mutations match a BTreeMap model with invariant checks | [`skiplist_matches_ordered_model_for_two_thousand_random_sequences`](src/zset.rs) |
| Stream ID generation, ordered ranges, limited trims, and PEL ownership invariants | [`stream.rs`](src/stream.rs) |
| Stream replies and errors compared with Redis 7.4 over TCP | [`stream_diff.py`](scripts/stream_diff.py) |
| 4 producers, 6 consumer-group clients, dropped batches, and XAUTOCLAIM conserve every entry | [`stream_at_least_once.py`](scripts/stream_at_least_once.py) |
| KVDSNAP5 preserves stream groups and PEL; KVDSNAP4 remains readable | [`persist.rs`](src/persist.rs) |
| Large stream DUMP payload fits the RESP bulk limit | [`large_stream_dump_fits_a_resp_bulk`](src/cmd.rs) |
| Mixed string/hash/list accounting remains exact through randomized writes and eviction | [`random_string_hash_and_list_operations_preserve_accounting`](src/store.rs) |
| List commands preserve Redis index/count behavior and same-key `LMOVE` rotation | [`list_commands_and_blocking_multi_semantics`](tests/server.rs) |
| Three blocked pops are served FIFO by one five-element push; surplus and timeout cleanup are exact | [`blocking_list_fifo_surplus_multikey_and_timeout_cleanup`](tests/server.rs) |
| 32 producers and 32 consumers conserve all 1,024 values across four lists | [`blocking_list_conservation_32_producers_32_consumers`](tests/server.rs) |
| The same 1,024-item conservation stress survives `appendfsync always` and restart | [`blocking_list_conservation_aof_always_restart_digest`](tests/persistence.rs) |
| Eight FIFO `BLMOVE` waiters across shards move every queue value exactly once | [`blocking_move_across_shards_preserves_queue_order_and_values`](tests/server.rs) |
| List element accounting is exact and growth respects the shard OOM budget | [`list_operations_keep_accounting_and_obey_budget`](src/store.rs) |
| `EXEC` transfers a value across shards without a broken sum in concurrent `MGET`s | [`cross_shard_transfer_and_mget_preserve_the_sum`](tests/server.rs) |
| 16 concurrent `WATCH` clients × 500 `INCR`s finish at exactly 8000 | [`concurrent_watch_incr_clients_reach_exact_total`](tests/transactions.rs) |
| AOF `always` restart preserves a transaction; a torn `__TXN` record is dropped whole | [`transactions.rs`](tests/transactions.rs) |
| AOF restart preserves the hash digest; HSET/HINCRBY replay atomically inside `__TXN` | [`hash_aof_restart_preserves_digest`](tests/persistence.rs), [`transactions.rs`](tests/transactions.rs) |
| `KVDSNAP1` and `KVDSNAP2` remain readable; `KVDSNAP3` round-trips lists | [`persist.rs`](src/persist.rs) |
| Per-shard snapshot marks recover list pop/push/LMOVE, cross-shard transaction, and FLUSHALL races exactly | [`watermarks_make_rotation_races_recover_exactly`](src/persist.rs) |
| Replication applies transfers atomically; `WAIT` then yields matching digests | [`replication_applies_transfers_atomically_and_converges_after_wait`](tests/transactions.rs) |
| A client that never reads gets backpressure, others are not slowed | [`slow_consumer_gets_backpressure_and_is_isolated`](tests/server.rs) |
| Shutdown mid-pipeline: answered == applied, idle clients see EOF | [`graceful_shutdown_answers_everything_it_executed`](tests/server.rs) |
| Expired keys are reclaimed without being read | [`active_expiry_reclaims_untouched_keys`](tests/server.rs) |
| Max-clients rejects with a Redis error and recovers | [`max_clients_rejects_then_recovers`](tests/server.rs) |
| Oversized/malformed frames close the connection with an error | [`protocol_errors_and_limits_close_the_connection`](tests/server.rs) |
| `kill -9` under load, repeatedly: every acknowledged write is there after restart, no `MSET` torn | [`kill9_keeps_every_acknowledged_write`](tests/persistence.rs) |
| Same while snapshots/AOF rewrites run back to back | [`kill9_during_rewrites_keeps_every_acknowledged_write`](tests/persistence.rs) |
| A crash after each step of a rewrite recovers the exact state | [`crash_at_every_rewrite_step_loses_nothing`](src/persist.rs) |
| Torn last record is truncated at every cut point; other damage refuses to start | [`torn_tail_is_truncated_but_corruption_is_refused`](src/persist.rs), [`damaged_snapshot_is_refused`](src/persist.rs) |
| Journal of real commands replays to the same state; shard-by-shard snapshot + journal suffix equals live state | [`persist.rs`](src/persist.rs) (proptest) |
| `appendfsync always` acknowledges only after the fsync | [`always_commits_only_after_fsync`](src/persist.rs) |
| Leader + 2 followers under mixed write load, one joining midway, one with its link cut: identical keys, values and deadlines | [`followers_converge_under_load_with_a_late_joiner_and_a_cut_link`](tests/replication.rs) |
| Leader killed with SIGKILL: the promoted follower has every write `WAIT 1` confirmed; old leader and a killed follower rejoin and converge | [`failover_keeps_every_write_a_follower_acknowledged`](tests/replication.rs) |
| Sentinel monitors replicas, elects a failover leader, and reconfigures an old master on rejoin | [`demo-sentinel.sh`](scripts/demo-sentinel.sh) and [`sentinel`](src/sentinel/mod.rs) |
| A follower that falls out of the backlog gets a full resync | [`falling_out_of_the_backlog_forces_a_full_resync`](tests/replication.rs) |
| Full resync transfers a TTL hash larger than 1024 fields; `WAIT` yields a matching digest | [`full_resync_transfers_large_ttl_hash_in_hset_chunks`](tests/replication.rs) |
| Full resync during concurrent list pushes/pops converges after `WAIT` | [`full_resync_converges_during_concurrent_list_push_pop_traffic`](tests/replication.rs) |
| A follower acknowledges exactly the bytes it applied and resumes there; `WAIT` counts only such acknowledgements | [`follower_acknowledges_exactly_...`](tests/replication.rs), [`wait_counts_only_...`](tests/replication.rs) |

## Quick start

```bash
cargo run --release -- --bind 127.0.0.1:6379      # metrics on 127.0.0.1:9121
cargo run --release -- --dir ./data               # + AOF and snapshots, recovered at startup
cargo run --release -- --bind 127.0.0.1:6380 --metrics "" --replicaof 127.0.0.1:6379   # follower
redis-cli SET k v EX 10 && redis-cli TTL k
cargo run --release -- --maxmemory 256mb --maxmemory-policy allkeys-lru
cargo run --release -- --tracking-table-max-keys 1000000
cargo run --release --bin kvd-sentinel -- --bind 127.0.0.1:26379 --monitor mymaster,127.0.0.1,6379,1
cargo run --release --bin kvbench -- --conns 50 --pipeline 16
cargo run --release -- --dir ./node-a --cluster-enabled --bind 127.0.0.1:6379
cargo run --release --bin kvd-cluster -- create 127.0.0.1:6379 127.0.0.1:6380 127.0.0.1:6381
./ci/local.sh            # merge gate: fmt, clippy, tests, docker build + SIGTERM smoke, links
./ci/local.sh --bench    # also the kvd vs Redis comparison
```

## RESP3 and client-side caching

Connections start in RESP2. Use `HELLO 3` to select RESP3; its maps, sets, doubles, booleans,
nulls, and pushes are encoded natively, while RESP2 commands retain their existing reply shapes.
RESP3 changes supported shape-sensitive replies such as `HGETALL`, `CONFIG GET`, sorted-set scores,
`XREAD`, and `XINFO`.

`CLIENT TRACKING ON` registers keys read by the connection. Writes, expiry, eviction, flushes,
transactions, scripts, and follower-applied changes send RESP3 `invalidate` pushes. `BCAST` can
limit invalidations to `PREFIX` values; `OPTIN`/`OPTOUT` and `CLIENT CACHING YES|NO` control the
next command, and `NOLOOP` suppresses the writer's own notification. Tracking is bounded by
`--tracking-table-max-keys` (default 1,000,000); evicted tracking entries are invalidated so
clients do not retain stale cache values. `REDIRECT` is explicitly unsupported until Pub/Sub
routes invalidations through the target client's `__redis__:invalidate` subscription.

Docker: `docker build -t kvd . && docker run -p 6379:6379 -p 9121:9121 kvd`.
For an isolated three-node static cluster, use `docker compose --profile cluster up`; the
`cluster-init` service assigns slots. Cluster administration commands are accepted from every
client, so do not expose cluster endpoints to untrusted networks. Clients on the Compose network
should use the advertised `kvd-a`, `kvd-b`, and `kvd-c` addresses so MOVED and ASK redirects resolve.

| Memory flag | Default | Notes |
|---|---|---|
| `--maxmemory` | `0` (unlimited) | Bytes, or a `kb`, `mb` or `gb` suffix (1024-based) |
| `--maxmemory-policy` | `noeviction` | `noeviction`, `allkeys-lru`, `volatile-lru` or `allkeys-random` |

With `noeviction`, memory-requiring writes that exceed the per-shard budget return an OOM error.
LRU and random policies evict keys when needed; `volatile-lru` only selects keys with a TTL.
Evicted keys are journaled as `DEL` effects before the write that triggered them, so AOF recovery
and replication reproduce the leader's keyspace. Replay and snapshot loading never evict. Replicas
also do not enforce their local maxmemory setting (like Redis `replica-ignore-maxmemory yes`), so
their usage can exceed that setting while they follow a leader; the leader's eviction `DEL`s keep
the keyspaces converged. Recovery warns if loaded usage is over maxmemory, and the next write
applies the configured policy (eviction, or OOM under `noeviction`).

## Commands

`PING ECHO GET SET [EX|PX|NX|XX|KEEPTTL|GET] DEL UNLINK EXISTS INCR DECR INCRBY DECRBY MGET MSET
HSET HSETNX HGET HMGET HDEL HLEN HEXISTS HGETALL HKEYS HVALS HSTRLEN HINCRBY HINCRBYFLOAT
LPUSH RPUSH LPUSHX RPUSHX LPOP RPOP LLEN LRANGE LINDEX LSET LTRIM LREM LINSERT LPOS LMOVE
LMPOP BLMPOP BLPOP BRPOP BLMOVE
SADD SREM SISMEMBER SMISMEMBER SMEMBERS SCARD SPOP SRANDMEMBER SMOVE SINTER SINTERCARD SUNION SDIFF
SINTERSTORE SUNIONSTORE SDIFFSTORE SCAN SSCAN HSCAN ZSCAN
ZADD ZINCRBY ZREM ZCARD ZSCORE ZMSCORE ZRANK ZREVRANK ZCOUNT ZLEXCOUNT ZRANGE ZRANGEBYSCORE
ZREVRANGEBYSCORE ZRANGEBYLEX ZREVRANGEBYLEX ZREVRANGE ZPOPMIN ZPOPMAX BZPOPMIN BZPOPMAX
ZUNION ZINTER ZDIFF ZUNIONSTORE ZINTERSTORE ZDIFFSTORE ZINTERCARD ZRANGESTORE ZRANDMEMBER
ZMPOP BZMPOP ZREMRANGEBYSCORE ZREMRANGEBYRANK ZREMRANGEBYLEX HRANDFIELD SORT SORT_RO
RENAME RENAMENX TOUCH OBJECT EXPIRETIME PEXPIRETIME XADD XLEN XRANGE XREVRANGE XDEL XTRIM XREAD
XGROUP XREADGROUP XACK XPENDING XCLAIM XAUTOCLAIM XINFO TYPE DUMP RESTORE MIGRATE
EXPIRE PEXPIRE TTL PTTL PERSIST DBSIZE FLUSHALL FLUSHDB SELECT 0 INFO BGSAVE BGREWRITEAOF LASTSAVE
REPLICAOF WAIT MULTI EXEC DISCARD WATCH UNWATCH SUBSCRIBE UNSUBSCRIBE PSUBSCRIBE PUNSUBSCRIBE
PUBLISH PUBSUB SLOWLOG QUIT RESET`, plus `COMMAND`, `CONFIG`, `CLIENT`, and
cluster-only `CLUSTER` subcommands `KEYSLOT`, `MYID`, `SLOTS`, `NODES`, `INFO`,
`COUNTKEYSINSLOT`, `GETKEYSINSLOT`, `SETCONFIG`, and `SETSLOT` (including KVD's `BATCH` admin form).

## Server introspection and client controls

`INFO [section ...]` supports Redis 7.4 section names and the `default`, `all`, and `everything`
selectors. It includes server, client, memory, persistence, stats, replication, CPU, cluster,
keyspace, command, and error statistics, as well as KVD-specific fields. `CLIENT LIST` and
`CLIENT INFO` expose the live connection registry; `CLIENT KILL` supports Redis address and
filter forms. `CLIENT SETINFO LIB-NAME|LIB-VER`, `NO-EVICT`, `REPLY`, and `UNBLOCK` are available.
`CLIENT NO-TOUCH` is not implemented and returns Redis's unknown-subcommand error.

`CLIENT PAUSE <milliseconds> WRITE` asynchronously gates writes while reads continue.
`CLIENT PAUSE <milliseconds> ALL` gates all client commands; `CLIENT UNPAUSE` releases a pause
early. Replication links continue independently. Before a manual failover, fence application
writers, pause new writes, confirm the replacement leader is ready, then unpause after routing has
been updated. See the [operations runbook](docs/runbook.md#client-introspection-and-pause) for
the full sequence.

`SLOWLOG GET|LEN|RESET` reports commands over the configured threshold. `CONFIG GET` accepts
multiple glob patterns; runtime `CONFIG SET` changes are limited to settings KVD can apply safely.
`CONFIG REWRITE` returns the Redis-compatible no-config-file error. Redis exporter and CLI
compatibility are checked by [`scripts/introspection_diff.py`](scripts/introspection_diff.py) and
the local CI gate.

The command-timing overhead check used five interleaved release-build runs against the base and
this revision, with AOF disabled and 128 shards:
`redis-benchmark -n 10000000 -c 50 -P 16 -d 32 -r 100000 -t set,get`.
Each cell shows median ops/s (median p50/p99 latency in ms).

| Command | Base | Introspection revision | Throughput delta |
|---|---:|---:|---:|
| `GET` | 845,094 (0.447 / 3.159) | 871,764 (0.447 / 1.959) | +3.16% |
| `SET` | 742,832 (0.487 / 5.127) | 842,815 (0.487 / 2.687) | +13.46% |

Neither command regressed in this sample, so command timing was not coarsened or sampled. Raw
per-run logs were retained with the verification evidence.

Set and scan workloads can be measured against Redis 7.4 with
[`scripts/sets_bench.py`](scripts/sets_bench.py); it covers SADD across many keys and a hot key,
SINTER over two 10k-member Sets, and a full keyspace SCAN.
Scripting commands include `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO`, and `SCRIPT LOAD|EXISTS|FLUSH|KILL`.
String, hash, set, list, and sorted-set growth respect the configured per-shard memory limit; reads and deletion
commands remain available after OOM. Each collection is one eviction victim, and wrong-type
accesses return Redis' `WRONGTYPE` error. Blocking list, zset, and stream reads use FIFO waiters
and are interrupted cleanly by server shutdown. `BLPOP`, `BRPOP`, `BLMOVE`, and `BZPOP*` timeouts
are floating-point seconds; `XREAD` and `XREADGROUP` `BLOCK` values are signed integer
milliseconds. A timeout of `0` waits forever. `XREADGROUP` delivery and PEL updates happen
atomically when a waiter is served.
Snapshots use `KVDSNAP6` with shard count, per-shard AOF watermarks, and string, hash, set, list,
zset, and stream tags; recovery also loads `KVDSNAP1` through `KVDSNAP5`. Replication full resync remains
a RESP stream, using per-shard `SYNCSHARD` markers, bounded collection chunks, exact stream group
and PEL state, and `PEXPIREAT` for TTL collections.
`XINFO STREAM` keeps Redis' reply fields, but `radix-tree-keys` and `radix-tree-nodes` are
representation-specific because KVD stores entries in an ordered map rather than Redis listpacks.

Optional cluster mode requires `--dir` and `--cluster-enabled`; use `kvd-cluster create`, `reshard`,
and `check` to maintain static slot maps. It supports `CLUSTER KEYSLOT`, `MYID`, `SLOTS`, `NODES`,
`INFO`, `COUNTKEYSINSLOT`, `GETKEYSINSLOT`, `ASKING`, `READONLY`, and `READWRITE`. KVD's
versioned/checksummed `DUMP` payload is internal to KVD and is not compatible with Redis RDB files.
`kvd-cluster reshard` uses KVD's administrative `CLUSTER SETSLOT BATCH` extension to persist each
phase's slot updates together; the Redis-compatible single-slot `SETSLOT` form remains available.
Standalone replication supports automatic failover through `kvd-sentinel`; cluster gossip and
per-partition-group DR/failover are not implemented.

`MULTI` queues commands and `EXEC` returns their replies as an array. `WATCH` provides optimistic
per-key concurrency control; runtime errors in an `EXEC` reply do not roll back other successful
commands. A nonempty transaction is one internal journal record, so AOF recovery and replication
apply its effects atomically. Lua scripts use the same transaction lock ordering: they hold the
shards containing declared `KEYS` for the whole script, and their buffered effects are journaled as
one `__TXN` record rather than replaying the script. In non-cluster mode, scripts may also access
undeclared keys on already-locked shards; cluster mode requires every accessed key to be declared
and routed to the local node.

Lua uses one lazily-created VM per blocking-pool worker thread with a 64 MiB default per-VM limit
and a 5000 ms time limit (`--lua-maxmemory` and `--lua-time-limit`). EVAL runs in a bounded blocking
pool and awaits its result asynchronously. Only the base, table, string, and math libraries are
exposed; `cjson`, `cmsgpack`, and `bit` are not supported. `SCRIPT KILL` can stop a long-running
script only before it has issued a write; after a write it returns `UNKILLABLE`. Scripts block only
the shards they lock.

## Security and ACLs

Without ACL configuration, the enabled `default` user remains passwordless with access to all
commands and keys. Set `--requirepass` to require authentication, or use `--aclfile` with Redis
`user` lines and `ACL SAVE`/`ACL LOAD` for persistent user management. ACLs support command
categories, read/write key patterns, Pub/Sub channel patterns, password hashes, and authorization
logs; users are node-local and are not replicated. Provision matching users on every cluster node.
Followers can authenticate to a leader with `--masteruser`/`--masterauth`; key migration supports
`MIGRATE ... AUTH2 user pass`. `kvd-cluster` accepts `--user` and `--pass`.

## Pub/Sub

`SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH` and `PUBSUB CHANNELS|NUMSUB|NUMPAT`
use RESP2 arrays or RESP3 push frames according to the connection protocol. RESP2 subscribed
clients may also use `PING`, `QUIT` and `RESET`; RESP3 clients can mix Pub/Sub with normal commands.
Lua scripts can publish with `redis.call('publish', ...)`. Each subscribed connection has a bounded queue
(`--pubsub-buffer`, default 1024 messages). A full queue disconnects that subscriber instead of
blocking publishers.

Pub/Sub messages and subscriptions are not journalled or replicated. Nothing is stored when there
are no subscribers, and `PUBLISH` takes an atomic fast path in that case.

## Docs

- [DESIGN.md](DESIGN.md) — connection model, store, expiry, persistence, replication, limits, shutdown
- [ADR-0011](docs/adr/0011-sorted-set-data-type.md) — sorted-set representation, memory, persistence, and replication
- [ADR-0012](docs/adr/0012-cluster-mode.md) — static cluster metadata, routing, resharding, and limits
- [ADR-0013](docs/adr/0013-streams.md) — stream entries, consumer groups, blocking reads, and durability
- [ADR-0007](docs/adr/0007-pubsub.md) — Pub/Sub delivery queues
- [ADR-0014](docs/adr/0014-acl.md) — node-local users, authorization caching, persistence, and replication authentication
- [ADR-0015](docs/adr/0015-lua-scripting.md) — Lua VM isolation, atomic key locking, and effect replication
- [ADR-0016](docs/adr/0016-resp3-client-tracking.md) — RESP3 negotiation and client-side caching
- [ADR-0017](docs/adr/0017-sentinel.md) — Sentinel monitoring, quorum failover, discovery, and write safety
- [ADR-0018](docs/adr/0018-sets-and-scan.md) — Sets, collection scans, and stable keyspace cursors
- [ADR-0020](docs/adr/0020-strings-bitmaps-hll.md) — String mutations, bit operations, and Redis-compatible HyperLogLogs
- [ADR-0021](docs/adr/0021-keyspace-notifications.md) — Redis-compatible keyspace notifications
- [ADR-0022](docs/adr/0022-command-coverage.md) — Redis 7.4 command coverage, atomicity, replay, and notifications
- [ADR-0023](docs/adr/0023-server-introspection.md) — Redis-compatible server introspection and client controls
- [ADRs](docs/adr) — lock striping vs shard-per-core, backpressure, lingering close, effect journal, replication, transactions, hashes, lists, sorted sets, streams, cluster, Pub/Sub, ACLs, Lua, RESP3/client tracking, Sentinel, Sets/SCAN, strings/bitmaps/HLL, and lint/supply-chain policy
- [Runbook](docs/runbook.md) — flags, metrics, alerts, persistence and failover operations

## CI

GitHub Actions minutes are unavailable on this account, so [`ci/local.sh`](ci/local.sh) is the
merge gate; the [workflow](.github/workflows/ci.yml) is manual-only and runs the same script.
The gate also runs Clippy and crates.io supply-chain checks; see
[ADR-0019](docs/adr/0019-lints-and-supply-chain.md) for the lint and dependency policy.
