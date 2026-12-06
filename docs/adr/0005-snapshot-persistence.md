# ADR-0005: Crash-safe snapshot persistence

Status: accepted

## Context

The store is in-memory and sharded. Persistence must capture one globally consistent state
without holding shard locks during serialization or filesystem I/O, preserve TTL behavior across
restart, and leave either the previous complete snapshot or the new complete snapshot after a
crash.

## Decision

Snapshots are opt-in with `--dir` and stored as a versioned `dump.kvd` file. The writer locks all
shards in ascending order, clones live `Bytes` entries and captures the dirty count, then releases
the locks before encoding on a blocking worker. The on-disk records contain Unix-millisecond
expiry timestamps and end with a record count and CRC32/IEEE checksum.

Durability uses a temporary file in the same directory: write `dump.kvd.tmp`, `sync_all`, rename
to `dump.kvd`, then fsync the directory. Only one save may run at a time. Successful completion
subtracts only the dirty count captured with the snapshot. `SAVE` is synchronous, `BGSAVE` is
asynchronous, periodic saves default to 60 seconds and run only when dirty, and graceful shutdown
performs a final save.

Startup removes stale temporary files and loads the snapshot without applying eviction. Expired
keys are dropped. Invalid snapshots fail startup unless `--ignore-corrupt-dump` is set; in that
case the file is quarantined and the store starts empty.

## Consequences

- Cross-shard MSETs cannot be partially represented in a snapshot.
- The pause is bounded to acquiring all shard locks and cloning `Bytes` handles; encoding and
  disk I/O happen after release.
- Snapshot durability is simple and atomic at the file boundary, but changes since the last save
  are lost on a crash. An AOF remains a separate future design requiring ordered logging and
  replay semantics.
- Fork/COW is avoided because forking a multithreaded Tokio process can inherit unsafe runtime
  and lock state, while COW memory growth is workload-dependent.
- Snapshots require sufficient disk space for both the previous file and the new temporary file
  during a save.
