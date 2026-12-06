# Design

## Goals

1. Use every core for a Redis-style workload without losing atomic multi-key commands.
2. Bounded memory and fair service under hostile clients (slow readers, huge frames, floods).
3. Clean shutdown: no executed command loses its reply.

Out of scope: AOF, replication, data types other than strings, RESP3, auth.

## Connection model ([server.rs](src/server.rs))

One tokio task per connection, alternating two phases:

```
loop {
    now = Instant::now()                     // one clock read per batch
    while let Some(cmd) = parse(rbuf):       // every complete command already buffered
        execute(cmd, now) -> wbuf
        if wbuf >= output_flush (64 KiB): break and flush, then continue parsing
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
shard index comes from the high bits of a SipHash (`RandomState`, so keys cannot be crafted to
collide).

- Single-key commands lock one shard for a few hundred ns. With 128 shards on 8 cores the chance
  that two random keys contend is under 1%.
- `MSET`, `MGET`, `DEL`, `EXISTS` compute the set of shards, sort it, and lock in ascending order.
  A global order means no deadlock; holding all locks means the operation is atomic (tested).
- Locks are never held across `.await`, so a slow client cannot hold a shard.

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
Accounting sums key bytes, value bytes and a fixed 64-byte entry allowance; this is a stable
logical budget, not a measure of allocator-resident memory. Each shard maintains an O(1) random
key index, exact accounting, and its own sampled RNG state.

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

The per-shard budget avoids a contended global counter or lock on the write path, but it can leave
memory unused when hashes are imbalanced: a full shard may evict while another shard has spare
capacity. SipHash distribution makes that trade-off acceptable for the expected keyspace.

## Persistence

Persistence is opt-in with `--dir`; snapshots are stored as `dump.kvd`. `SAVE` waits for a
synchronous save, `BGSAVE` starts one background save, and `LASTSAVE` reports the last successful
save time. Periodic saves default to 60 seconds, run only when the dirty counter is nonzero, and
are disabled by `--save-interval 0`. Shutdown drains connections and background work before a
final save.

A snapshot is a global point-in-time view. The store locks every shard in ascending order, clones
the `Bytes` handles, skips expired entries, and captures the dirty count while all locks are held.
It then releases the locks before converting TTL deadlines and serializing on a blocking worker.
The pause is therefore the all-shard lock acquisition and clone time, not file I/O. Successful
saves subtract only the captured dirty count, so mutations during serialization remain dirty.

The writer creates `dump.kvd.tmp`, writes the versioned records and CRC32 trailer, calls
`sync_all`, atomically renames the temporary file, then fsyncs the directory. A single-save guard
prevents concurrent snapshots. Startup removes a stale temporary file and loads `dump.kvd`;
expired records are dropped, while a malformed file fails startup unless
`--ignore-corrupt-dump` quarantines it and starts empty. Loaded data bypasses eviction, and a
maxmemory overage is warned rather than treated as a load failure.

Fork/COW is intentionally not used. Forking a multithreaded Tokio process risks inheriting
mutexes/runtime state held by vanished threads, and COW makes memory use and pause behavior
dependent on later writes. Cloning immutable `Bytes` under ordered shard locks keeps the
consistency boundary explicit and moves encoding and disk I/O off the async runtime. An AOF is
deferred because it requires a separate ordered mutation log and replay/recovery semantics; the
current durability contract is periodic and explicit snapshots.

On the same host, three release runs with 1M keys (16-byte keys, 100-byte values) measured a
314,311 µs median shard-lock pause and 1.672 s median total save before snapshot clone
optimization. With pre-sized parallel cloning, the medians were 74,894 µs and 1.817 s,
respectively; pause ranged from 53.5 to 157.1 ms. The snapshot file was 133,000,029 bytes.
The P16 `kvbench` comparison was recorded before this optimization: its three-run medians were
2,337,786 ops/s without `--dir` and 2,279,078 ops/s with a one-second periodic save observed
in progress during each run. The corresponding median p99 latencies were 0.885 ms and 0.882 ms.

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
aborted. Because stop is only observed between batches, *answered == executed* for every
connection; this is asserted while a client is mid-way through a 200k-command pipeline.

## Next steps

- Shard-per-core with message passing for `MSET` across cores (see [ADR-0001](docs/adr/0001-lock-striping.md)).
