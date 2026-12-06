# Design

## Goals

1. Use every core for a Redis-style workload without losing atomic multi-key commands.
2. Bounded memory and fair service under hostile clients (slow readers, huge frames, floods).
3. Clean shutdown: no executed command loses its reply.
4. Optional durability: an acknowledged write survives a crash of the process, and with
   `--appendfsync always` a crash of the machine.

5. Optional redundancy: followers hold a copy of the leader's keyspace, and an operator can
   promote one.

Out of scope: automatic failover (leader election), data types other than strings, RESP3, auth.

## Connection model ([server.rs](src/server.rs))

One tokio task per connection, alternating two phases:

```
loop {
    now = Instant::now()                     // one clock read per batch
    while let Some(cmd) = parse(rbuf):       // every complete command already buffered
        execute(cmd, now) -> wbuf
        if wbuf >= output_flush (64 KiB): break and flush, then continue parsing
    commit.wait(journal mark of this batch)  // only with --dir, see Persistence
    write_all(wbuf)                          // one syscall per batch, with write_timeout
    if stop requested: break                 // only checked between batches
    read_buf(rbuf)  | stop.changed()         // idle_timeout optional
}
lingering_close()                            // FIN, then drain input, bounded to 1 s
```

- **Pipelining for free**: a client that sends 100 commands in one packet gets 100 replies in one
  write.
- **Backpressure**: the task never reads while it has unwritten replies. A client that stops
  reading blocks only its own `write_all`; TCP flow control then stops it from sending. Server
  memory per connection is bounded by `max_query_buffer` + `output_flush` + one reply.
- **Zero-copy parsing**: a complete frame is split off the read buffer and frozen once; arguments
  are `Bytes` slices into it and become the stored key/value without copying.
- **Metrics without contention**: commands are counted locally and published once per batch.

## Store ([store.rs](src/store.rs))

`2^k` shards (default 16 × cores), each `#[repr(align(128))]` around a
`parking_lot::Mutex<{ HashMap<Bytes, Entry>, Vec<Bytes>, BinaryHeap<(deadline, key)> }>`. The
shard index comes from a fixed-seed FNV-1a hash, making recovery and replication shard selection
identical across processes. Each shard's inner `HashMap` keeps its randomized state: an attacker
may concentrate keys on one shard lock, causing contention, but cannot target its bucket layout.

- Single-key commands lock one shard for a few hundred ns. With 128 shards on 8 cores the chance
  that two random keys contend is under 1%.
- `MSET`, `MGET`, `DEL`, `EXISTS` compute the set of shards, sort it, and lock in ascending order.
  A global order means no deadlock; holding all locks means the operation is atomic (tested).
- Locks are never held across `.await`, so a slow client cannot hold a shard.

An entry stores a string, a hash (`HashMap<Bytes, Bytes>`), a list (`VecDeque<Bytes>`), or a sorted
set (a member dictionary and arena-backed skiplist). Each collection is one key for expiry, WATCH,
replication and eviction. Collection growth uses the shard-local budget and protected-key OOM path
as `SET`; replay and snapshot loading update accounting without evicting.

### Transactions and WATCH

`MULTI` queues commands on the connection. Arity, syntax, and unknown-command errors are returned
while queueing and dirty the transaction; `EXEC` then returns `EXECABORT`. At `EXEC`, a compact
command key-spec table gathers the complete lock set. Distinct shards are locked in ascending
order before any command runs; global operations such as `FLUSHALL`, `DBSIZE`, and `INFO` lock
every shard. Commands execute against those already-held locks, so other readers see the state
before or after the transaction, never an intermediate transfer.

Mutations buffer their journal effects. A nonempty `EXEC` writes the ordered effects as one
internal `__TXN` RESP record while the locks are still held; an empty/read-only transaction writes
nothing. AOF replay and replication parse the nested effects, acquire the same shard set, and apply
the record atomically. Runtime errors (for example, incrementing a non-integer value or OOM) are
individual array elements; earlier successful commands are not rolled back. `EXEC` waits for the
same journal durability point as an ordinary write.

`WATCH` holds a reference-counted version slot only for each watched key. Mutations bump that
key's version on writes, expiry, eviction, flush, replay, and replication apply. `EXEC` includes
watched-key shards in its lock set and compares versions before running the queue; a changed key
returns a null array, while an unrelated key in the same shard does not abort it. `EXEC`,
`DISCARD`, `UNWATCH`, and connection close release the watch references.

### Lists and blocking clients

Lists use `VecDeque<Bytes>` and account for key bytes, the entry allowance, and each element's
payload plus a 16-byte allowance. Empty lists are deleted. `LPUSH`/`RPUSH` growth follows the
ordinary per-shard eviction/OOM path; list journal replay never evicts. The digest hashes each list
element in sequence, so rotations and order changes affect it.

`BLPOP`, `BRPOP`, and `BLMOVE` wait through a oneshot inside the connection task, selected against
the server stop signal. A waiter is registered on each requested pop key while the relevant shard
locks are held, then the keys are rechecked before sleeping. Pushes and transaction writes collect
ready keys and call `serve_blocked` only after releasing their mutation locks. The serving path
locks all source/destination shards in ascending order, claims waiters atomically, and walks each
key's queue in FIFO order. If a timeout closes the receiver after an element was popped, the
element is restored to the same end under the lock. Shutdown cancels the wait and uses the normal
lingering-close path. Inside `MULTI`, blocking commands execute once without waiting; followers
reject list writes with `READONLY`. `kv_blocked_clients`, `kv_blocked_served_total`, and
`kv_blocked_timeouts_total` expose waiter activity.

### Sorted sets

Sorted sets use a member-to-score dictionary and an arena-backed skiplist with spans, so rank,
insert, and removal are O(log n). Ordering is `(score, member bytes)`; `-0` is normalized to `0`,
and NaN is rejected. The skiplist uses a per-key xorshift seed, maximum level 32, and p=1/4.
Zset memory accounts for the key, entry allowance, and 64 bytes plus member length for each member.
Growth is preflighted against the shard budget and zsets remain ordinary eviction candidates.
`BZPOPMIN`/`BZPOPMAX` reuse the per-key FIFO waiter queue and cancellation lifecycle of list pops.

### Streams and consumer groups

Streams store entries and consumer-group state in ordered maps for deterministic digests and
replay. Stream IDs are monotonic even when the clock moves backward; deleting or trimming the
last entry preserves the stream and its ID metadata. Consumer PEL membership is maintained as a
partition of each group's PEL, with entry, group, consumer, and pending-record memory included in
the shard's budget.

`XREAD` and `XREADGROUP` share the generic FIFO waiter queues. `$` is resolved to the current
stream ID while registering the waiter under the shard lock. For `XREADGROUP ... >`, delivery,
last-delivered advancement, and PEL creation happen together when the waiter is served, and the
result is journaled before it is returned. `BLOCK 0` waits indefinitely; blocking commands inside
`MULTI` execute once without waiting. XADD, deletion, type changes, and group destruction wake
matching waiters after releasing the mutation locks.

Stream journal records use explicit IDs and absolute PEL/consumer state so AOF replay and
replication reproduce deliveries deterministically. Snapshots use `KVDSNAP5`; stream DUMP payloads
preserve entries, groups, PELs, consumer timestamps, and stream metadata. The RESP bulk limit is
512 MiB, allowing large stream payloads to pass through DUMP/RESTORE and cluster MIGRATE.
`XINFO STREAM` keeps Redis' reply fields, but `radix-tree-keys` and `radix-tree-nodes` are
representation-specific because KVD stores entries in ordered maps rather than Redis listpacks.

### Cluster mode

Cluster mode is off by default. `--cluster-enabled` requires `--dir` and persists the local node ID,
epoch, node list, slot owners, and migration state in `nodes.json`. `kvd-cluster create` distributes
all 16,384 Redis CRC16/XMODEM slots; `reshard` marks slots importing/migrating, moves key batches
with `MIGRATE`, and installs the new owners; `check` verifies coverage and agreement. `CLUSTER
SETCONFIG` and `SETSLOT` are static administrative commands, not gossip. Restrict access to them to
a trusted network.

Cluster mode adds a per-shard `slot_keys` index maintained with store mutations, replay, expiry,
eviction, flush, replication, and restore. The index costs 32 logical bytes per key and is not
created in ordinary mode. Redis hash tags follow the first non-empty `{...}` pair. Keyed commands
return `MOVED`, `ASK`, `TRYAGAIN`, or `CLUSTERDOWN` before dispatch as appropriate; `ASKING` applies
to one command. `MULTI` tracks one slot and rechecks it at `EXEC`. Blocking commands require one
slot and are redirected if ownership changes while they wait. Followers redirect writes to their
configured leader unless the connection uses `READONLY`. Keyless global commands such as `DBSIZE`,
`FLUSHALL`, and `KEYS` remain node-local.

KVD `DUMP`/`RESTORE` use a versioned, checksummed KVD payload with absolute TTLs; it is not
Redis-RDB-compatible. `MIGRATE` performs network transfer without holding shard locks, waits for
target `RESTORE` acknowledgements, and rechecks the source key's WATCH version before deletion.
Changed keys are resent with bounded retries. Automatic cluster failover and the Redis cluster bus
are out of scope; operators use the existing replica promotion procedure and publish a higher
configuration epoch.

### Expiry

- **Lazy**: any access to an expired key deletes it first.
- **Active**: every `sweep_interval` (100 ms) a task pops up to `sweep_budget` due deadlines per
  shard, locking one shard at a time.
- Overwrites and `PERSIST` leave stale heap entries; a popped deadline only deletes the key if it
  still matches the entry's deadline. When stale entries exceed `2 × keys + 1024`, the heap is
  rebuilt from the map, so it cannot grow without bound (tested with 100k overwrites).
- `now` is a parameter of every store method, so TTL semantics are unit-tested without sleeping.

## Memory limit and eviction

`--maxmemory` is split evenly across shards: each shard enforces
`maxmemory / shard_count` while holding only its own lock. Zero maxmemory disables the limit.
Accounting is `key bytes + 64-byte entry allowance` for strings, and adds
`field bytes + value bytes + 48-byte field allowance` for every hash field. This is a stable
logical budget, not a measure of allocator-resident memory. Shards update it incrementally and
`check_invariants` recomputes it. Each shard maintains an O(1) random key index, exact accounting,
and its own sampled RNG state.

When a write exceeds its shard budget, `allkeys-lru` and `volatile-lru` merge two rounds of five
random candidates into a per-shard pool of the 16 oldest `(key, last_access)` entries, then evict
the oldest still-valid candidate. The pool drops missing, protected, already-selected, recently
accessed, and (for `volatile-lru`) non-expiring entries; FLUSHALL clears it. `allkeys-random`
evicts the first of five sampled keys. If sampling finds no candidate despite there being eligible
keys, the shard scans for a victim rather than returning a spurious OOM. GET, MGET, INCR and SET
update recency. With `noeviction`, or when a policy cannot find enough eligible victims, a
memory-requiring write returns OOM. Reads, deletion, expiry operations and FLUSHALL remain
available.

MSET locks every involved shard in ascending order, plans each shard's capacity and victims, then
applies the whole batch only if every shard can fit. This preserves atomic visibility and avoids
partially applying a batch after an OOM.

Eviction is part of the effect journal: under the affected shard lock, SET and INCRBY append one
`DEL` for their eviction batch before the write effect; MSET appends one `DEL` containing every
victim before its MSET effect. A failed write records neither eviction nor write effects. AOF and
replication replay and snapshot loading update the exact memory/index accounting but never enforce
maxmemory. Replicas therefore do not evict locally and may exceed a configured limit, matching
Redis `replica-ignore-maxmemory yes`; the leader's DEL effects keep them converged. Recovery warns
when loaded memory is above maxmemory, and the next memory-requiring write applies the configured
policy (eviction or OOM under `noeviction`).

The per-shard budget avoids a contended global counter or lock on the write path, but it can leave
memory unused when hashes are imbalanced: a full shard may evict while another shard has spare
capacity. Stable shard hashing distributes typical keyspaces, but a caller can deliberately
concentrate keys on one shard and create lock contention.

## Persistence ([journal.rs](src/journal.rs), [persist.rs](src/persist.rs))

Off unless `--dir` is given. Rationale and rejected alternatives:
[ADR-0005](docs/adr/0005-effect-journal.md).

### Journal

Every store method appends one record to the journal **while it still holds the shard lock(s)** of
the keys it changed. Journal order is therefore the order in which changes became visible, and a
multi-key command is one record. Records are effects, not client commands:

| Command | Record |
|---|---|
| `SET k v EX 10`, `SET k v KEEPTTL` | `SET k v PXAT <unix ms>` |
| `SET k v NX` that did not write, `DEL` of a missing key | nothing |
| `INCR`, `DECRBY`, ... | `SET k <result> [PXAT ..]` |
| `HSET`, `HSETNX`, `HINCRBY`, `HINCRBYFLOAT` | `HSET k field value ...` (`HINCR*` records the resulting value) |
| `HDEL` | `HDEL k field ...` for fields actually removed |
| `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LSET`, `LTRIM`, `LREM` | the same command and its deterministic arguments |
| `LMOVE`, `BLMOVE` | one `__TXN` with a source pop and value-bearing destination push |
| `ZADD`, `ZINCRBY` | `ZADD k score member ...` with absolute resulting scores |
| `ZREM`, `ZPOPMIN`, `ZPOPMAX`, sorted-set range removals | `ZREM k member ...` for members actually removed |
| `EXPIRE`, `PEXPIRE` | `PEXPIREAT k <unix ms>` |
| lazy or active expiry | `DEL k` |
| `MSET`, `DEL k1 k2`, `PERSIST`, `FLUSHALL` | themselves, once |
| nonempty `EXEC` | one internal `__TXN` record containing its ordered effects |

Every effect is appended while the locks for its keys are held. Destructive effects such as list
pops are not idempotent, so the snapshot records each shard's AOF position under that shard's
lock. Recovery filters each sub-effect by stable shard and record-start offset before applying it.
A transaction is one `__TXN` RESP record whose
length-delimited children are these same effects; its children are applied together under their
shard locks. Snapshots and recovery rely on the replay rule; property tests check it (real
commands with a moving clock; shard copies interleaved with writes). Ordinary records are Redis
commands, but logs containing `__TXN` records are internal to kvd and cannot be imported directly
with `redis-cli --pipe`.

The journal is one mutex-protected buffer. It is the only cross-shard contention point of a write
and costs nothing when persistence is off (one relaxed load).

### AOF and group commit

One writer thread takes everything buffered, issues one `write`, and fsyncs per `--appendfsync`
(`everysec` fsyncs from a second thread: with the fsync inline, the once-a-second flush stalled
every writer for its duration, p99.9 over 400 ms in the benchmark).
A connection holds its replies until the journal offset of its batch is committed:

| `--appendfsync` | Reply is sent after | Process crash loses | Machine crash loses |
|---|---|---|---|
| `always` | `write` + `fsync` | nothing acknowledged | nothing acknowledged |
| `everysec` (default) | `write` | nothing acknowledged | up to ~1 s |
| `no` | `write` | nothing acknowledged | whatever the kernel had not flushed |

While one `write`/`fsync` runs, every other connection's records accumulate and are committed by
the next one, so the cost of an fsync is shared by all batches that waited for it (see the
`always` rows in the [benchmark](README.md#results)). Waiting connections also bound the buffer.

A failed `write` (disk full) is retried from the byte where it stopped; writers stall, readers
continue. A failed `fsync` aborts the process: the kernel may have dropped the dirty pages and
would report success on a retry, so the only state that can be trusted is what recovery reads.

### Snapshots and rewrite

```
snapshot.<g>.kvs      every key plus shard watermarks, CRC32 over the whole file
appendonly.<g>.aof    records in generation g, with byte offsets
```

`BGSAVE`, `BGREWRITEAOF`, or the AOF reaching `--aof-rewrite-min-size` (and the size of the last
snapshot) starts a rewrite on a blocking thread:

1. the writer fsyncs `appendonly.<g>.aof` and switches to `appendonly.<g+1>.aof`;
2. the store is copied one shard at a time into `snapshot.<g+1>.kvs.tmp`; under each shard lock,
   the writer records the current AOF position alongside that shard's data. The header stores the
   source shard count and all marks, then the snapshot is fsynced, renamed, and its directory
   fsynced;
3. older generations are deleted.

Writes are never paused. Recovery reads each record's starting offset and filters every sub-effect
by the stable shard index and that shard's watermark. An effect before a shard's mark is already
in its snapshot; an effect at or after the mark is replayed. Multi-key records and `FLUSHALL` are
filtered per shard, and later generations replay unfiltered. Legacy v1/v2 snapshots use zero marks.
No fork, so no copy-on-write memory spike.

Snapshots use `KVDSNAP5`: the header stores the source shard count and each shard's AOF watermark;
each entry has a type tag (`0` for string, `1` for hash, `2` for list, `3` for sorted set, `4` for
stream). Stream entries include IDs and fields, group delivery metadata, the PEL, and consumer PEL
membership and timestamps.
Hash entries store a field count followed by length-delimited field/value pairs; list entries store
an element count and length-delimited elements in order; sorted-set scores are little-endian
IEEE-754 bits paired with length-delimited members. The loader also accepts `KVDSNAP1` through
`KVDSNAP4`; unknown type tags are corruption.

### Recovery

Before the first connection is accepted: load the newest snapshot `g`, then replay every
`appendonly.<n>.aof` with `n >= g` in order. A crash between any two rewrite steps leaves a
directory this rule reads correctly (tested at each step).

- An incomplete last record of the newest AOF is what a crash mid-`write` leaves: it is truncated
  and counted in `kv_recovery_truncated_bytes`.
- Anything else that does not decode (bad CRC, garbage or a non-journal command mid-file, a short
  snapshot) stops the start with the file and byte offset, and changes nothing on disk.
- Deadlines are stored as Unix milliseconds, so TTLs keep running while the server is down.

### What the tests prove, and what they do not

- `kill -9` under load, 6 and 8 rounds on one directory, the second with back-to-back rewrites:
  every acknowledged `INCR`/`SET PX` is present, no `MSET` is torn
  ([tests/persistence.rs](tests/persistence.rs)).
- `kill -9` keeps the page cache, so those tests cannot tell `always` from `everysec`. That the
  fsync precedes the acknowledgement is asserted separately on the commit mark. Power loss and
  lying disks are not simulated.

## Replication ([replication.rs](src/replication.rs))

Leader-follower, asynchronous, one writable node. A follower receives the leader's journal, the
same bytes the AOF gets, and applies them with the same code as recovery. See
[ADR-0006](docs/adr/0006-replication.md).

### Stream and offsets

The leader keeps the newest `--repl-backlog-size` bytes of its journal in a ring, from the moment
the first follower connects. A position is a byte offset in that journal and means something only
for one leader process, which a random id names. The leader never waits for a follower: a feeder
task per follower copies from the ring to the socket, and a follower that falls behind the ring is
disconnected and resyncs.

### Handshake

On the client port the follower sends `PSYNC <id> <offset>` (`PSYNC ? -1` with nothing to resume).

| Reply | When | Then |
|---|---|---|
| `+CONTINUE` | same leader id and the offset is still in the ring | journal records from that offset |
| `+FULLRESYNC <id> <offset>` | otherwise | `FLUSHALL`, `SET` strings, or `HSET`/`RPUSH`/`ZADD` chunks (up to 1024 entries), `PEXPIREAT` for TTL collections, `SYNCEND`, then journal records from `<offset>` |

A full resync notes the journal offset first and then copies one shard at a time while writes
continue. After each shard's RESP dump, the leader sends `SYNCSHARD` with its shard count, index,
and journal offset sampled under that shard lock. The follower flushes before the copy, loads the
dump, and filters streamed effects per key using those marks until the stream offset passes all of
them. No fork, no pause, no file. While a follower loads the copy it answers reads with `-LOADING`.

The follower answers every batch with `REPLCONF ACK <offset>` after applying it **and** committing
it under its own `--appendfsync` policy. A `__TXN` is one top-level RESP command in the same raw
stream, so a follower applies the entire transaction before acknowledging its offset. An idle
leader sends `PING` once a second, which is not a
journal record and does not move the offset; a follower that hears nothing for `--repl-timeout`
reconnects and asks to continue.

### Followers

- Reject writes with `-READONLY`.
- Never expire or evict on their own. An expired key is hidden from reads but stays until the
  leader's `DEL` arrives. Local expiry would diverge: a follower whose clock is ahead would drop
  a key that the leader then `PERSIST`s. The price is that such a follower may hide a key a few
  milliseconds before the leader does.
- Journal what they apply, so a follower has its own AOF and backlog, can be promoted, and can
  feed followers of its own.

### `WAIT` and what a failover keeps

`WAIT n ms` returns once `n` followers acknowledged everything journalled up to that point (a
superset of the caller's writes), or after the timeout, with the count. Replication is otherwise
asynchronous: a write that was not waited for can be lost when the leader dies.

Failover is manual: `REPLICAOF NO ONE` on a follower. Role changes and applying a batch exclude
each other, so once it returns nothing more from the old leader is applied. The promoted node
holds every write a `WAIT 1` confirmed for it. The old leader, restarted with `--replicaof`,
discards its own state in a full resync, including writes that never reached the new leader.

Nothing prevents two leaders: if the old leader is still reachable, clients still connected to it
keep writing, and those writes are lost when it is repointed. Fence it (stop it, or
`REPLICAOF` it) before promoting.

### Costs and limits

- Every restart is a full resync: a new leader process has a new id, and a follower does not
  persist its position. The follower's own AOF is still what it serves from until the copy ends.
- A full resync buffers nothing on the leader, but the follower must receive the copy before the
  ring wraps past the noted offset; otherwise it is dropped and starts over. Size the backlog
  above the bytes written during a copy.
- The protocol borrows Redis' command names but is not wire-compatible with Redis replication
  (no RDB transfer): a kvd follower needs a kvd leader.

### What the tests prove, and what they do not

- Four writers with overwrites, TTLs, `DEL`, `PERSIST` and `FLUSHALL`; one follower joins
  mid-load, another has its link cut and resumes from the backlog: all three nodes end with the
  same digest of keys, values and deadlines ([tests/replication.rs](tests/replication.rs)).
- The leader is killed with SIGKILL under `INCR` + `WAIT 1` load: after promotion every
  confirmed increment is there; the old leader rejoins and converges.
- With the test playing leader or follower, every acknowledgement and `WAIT` count is checked
  byte for byte.
- Not tested: a follower's clock ahead of the leader's across processes (only the store's
  behaviour is, in a unit test), network partitions other than a cut link, and the narrow race
  between `REPLICAOF NO ONE` and a batch being applied.

## Pub/Sub ([pubsub.rs](src/pubsub.rs))

Each server has an in-memory channel and glob-pattern registry. Messages are not journalled,
persisted, or replicated.

The connection enters a subscribed-mode loop after `SUBSCRIBE` or `PSUBSCRIBE`. It selects between
socket input, the connection's bounded message queue, and shutdown. In this mode only subscribe,
unsubscribe, `PING`, `QUIT` and `RESET` are accepted. RESP2 `PING` replies with a two-element
`pong` array.

The queue capacity is controlled by `--pubsub-buffer` (default 1024 messages). Publishers use
`try_send`; they never wait for a subscriber's socket. A full queue unregisters and disconnects
that subscriber. When no subscriptions exist, `PUBLISH` returns through an atomic check without
allocating an event or taking a registry lock. Gauges expose active channels and patterns;
counters track accepted deliveries and dropped subscribers.

## Limits

| Limit | Default | On violation |
|---|---|---|
| `max_clients` | 10 000 | `-ERR max number of clients reached`, close |
| `max_bulk` | 16 MiB | `-ERR Protocol error: invalid bulk length`, close |
| `max_args` | 1 Mi | `-ERR Protocol error: too many arguments`, close |
| `max_query_buffer` | 64 MiB | `-ERR Protocol error: query buffer limit exceeded`, close |
| header line | 24 B | `-ERR Protocol error: header line too long`, close |
| `write_timeout` | 30 s | close (client stopped reading) |
| `idle_timeout` | off | close |

Accept errors (e.g. `EMFILE`) back off 10 ms instead of spinning.

## Shutdown

SIGTERM/SIGINT → stop accepting (listener dropped) → broadcast stop → each connection finishes
its current batch, flushes and does a lingering close → after `shutdown_grace` remaining tasks are
aborted → the AOF is written and fsynced (or, with `--appendonly no`, a final snapshot is taken). Because stop is only observed between batches, *answered == executed* for every
connection; this is asserted while a client is mid-way through a 200k-command pipeline.

## Next steps

- Shard-per-core with message passing for `MSET` across cores (see [ADR-0001](docs/adr/0001-lock-striping.md)).
- Automatic failover (election), and persisting a follower's position so a restart can continue.
- Per-shard journal buffers if the single journal mutex shows up in write-heavy profiles.
