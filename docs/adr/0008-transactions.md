# ADR-0008: Atomic transactions and watched-key versions

Status: accepted

## Context

The server's shard locks make individual commands linearizable, but a transfer or optimistic
read-modify-write needs multiple commands to execute without exposing intermediate state. AOF and
replication must preserve that atomicity and `WATCH` must detect mutations without a global
write-path counter.

## Decision

- Each connection owns a `MULTI` queue. Syntax, arity, and unknown-command errors are returned
  while queueing and make the queue dirty. `EXEC` aborts a dirty queue; runtime errors are returned
  as individual array elements and do not roll back successful commands.
- `Store::txn` locks distinct involved shards in ascending order, or every shard for global
  operations. It exposes the same keyspace operations as `Store` without reacquiring locks.
- Mutations buffer journal effects while the locks are held. A nonempty transaction is appended
  as one internal RESP `__TXN` record; an empty transaction appends nothing. Replay and replication
  apply the child effects under the complete shard lock set and forward the same record.
- `EXEC` waits for the ordinary journal durability mark, so `appendfsync always` commits before
  the reply.
- A watched slot is stored only while it has references and tracks a key's mutation version.
  Mutations bump a slot only when that key is watched. `EXEC` locks watched-key shards, compares
  versions, then either returns a null array or executes while retaining those locks.

## Consequences

- Transactions are atomic to readers and replicated as one record, including across shards.
- The reserved `__TXN` RESP record is internal to kvd; AOF files containing it are not directly
  importable by Redis.
- Command queues are connection-local and are discarded on disconnect. Watch references are
  released on `EXEC`, `DISCARD`, `UNWATCH`, or disconnect.
- The lock set must cover every command key and watched key before execution; command key specs
  are therefore kept explicit and tested.
