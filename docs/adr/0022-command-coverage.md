# ADR-0022: Redis 7.4 command coverage

## Context

Redis compatibility depends on command replies, key access, notifications, and persistence behavior
agreeing across standalone, cluster, transaction, script, and replica execution paths. Multi-key
operations must be atomic across shard boundaries, while journal replay and full resync must remain
safe when effects are applied more than once.

## Decision

- Add the requested generic, list, hash, sorted-set, and sorting commands using Redis 7.4 as the
  protocol and error oracle. Keep Redis's RESP2/RESP3 reply shapes, numeric scores, errors, and
  command metadata.
- Route every multi-key operation through the existing ordered shard transaction path. SORT
  `BY`/`GET` patterns lock the keyspace atomically; cluster mode rejects patterns that may access
  different slots with Redis's command-specific errors.
- Journal `RENAME` as source deletion followed by a destination full-value overwrite with its
  remaining TTL. Store operations replace the destination as a whole or delete it for an empty
  result. `LINSERT` uses the list watermark to avoid duplicate insertion during replay.
- Reuse FIFO list and sorted-set blocking waiters for `BLMPOP` and `BZMPOP`, including count-based
  pops and key-deletion flags. Their notifications are emitted only after the operation succeeds.
- Emit the corresponding Redis keyspace events in command order. Recovery and replica effect
  application do not emit command notifications.
- Compare command replies against Redis 7.4 in RESP2 and RESP3. Random replies are checked for
  shape, count, uniqueness, and membership; `OBJECT IDLETIME` is compared approximately.

## Consequences

Command parsing, ACL metadata, cluster routing, key tracking, MULTI, and Lua all share the new
command key specifications. Blocking variants are dispatched through the blocking waiter path for
ordinary clients; calls from Lua execute without waiting, as Redis scripts do.

KVD remains single-database and uses database-zero keyspace notification channels. The pre-existing
RESP2 one-element `ZPOPMIN`/`ZPOPMAX` reply discrepancy is tracked separately and is not changed by
this decision.
