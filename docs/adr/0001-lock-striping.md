# ADR-0001: Lock-striped shared store instead of shard-per-core actors

Status: accepted

## Context
Options for using all cores: (a) shard-per-core, each core owns a keyspace partition and
connections forward commands over channels; (b) a shared store split into many mutex-protected
shards that any worker can lock.

## Decision
Lock striping with many more shards than cores, locks taken in ascending index order for
multi-key commands.

## Consequences
- Single-key commands are executed on the connection's own task: no channel hop, no wake-up of
  another core. Contention is low because shards ≫ cores.
- `MSET`/`MGET` across shards are atomic by holding all involved locks; with actors that needs a
  cross-core protocol.
- Hot keys serialise on one mutex (same as Redis, which serialises everything).
- A lock is never held across `.await`; the code enforces this by keeping all store access in
  synchronous methods.
