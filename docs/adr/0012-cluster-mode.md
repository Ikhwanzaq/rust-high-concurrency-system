# ADR-0012: Redis-compatible cluster mode

## Status

Accepted.

## Context

KVD's ordinary mode is a single Redis-compatible endpoint. Cluster clients need Redis hash slots,
slot ownership metadata, redirections, and an operator-driven reshard path without adding gossip or
a new leader-election protocol to the store.

## Decision

Cluster mode is explicitly enabled with `--cluster-enabled` and requires `--dir` so the local
40-hex node ID, configuration epoch, node endpoints, slot owners, and migrating/importing state in
`nodes.json` survive restart. `CLUSTER SETCONFIG` accepts only a strictly increasing epoch and
replaces the complete static map. `CLUSTER SETSLOT` manages one-slot migration state; `NODE` also
advances the local epoch. KVD additionally accepts `CLUSTER SETSLOT BATCH <action> <node-id>
<slot...>` for the reshard tool; a batch is persisted once and advances the epoch once per `NODE`
slot, matching the final state of the equivalent single-slot updates. The reshard tool pipelines
slot scans and per-slot `MIGRATE` commands, while repeating scans until every moving slot is empty.
These updates avoid a durable file-and-directory fsync for every slot. Both forms are accepted from
any client; deployments must restrict cluster administration to a trusted network or proxy.

Slots use Redis CRC16/XMODEM and hash tags: the first non-empty `{...}` substring is hashed, falling
back to the full key when the first brace pair is empty or unclosed. Ordinary mode does not compute
slots. Cluster mode keeps a per-shard slot-to-key index and charges 32 logical bytes per indexed
key so `COUNTKEYSINSLOT` and bounded `GETKEYSINSLOT` do not scan unrelated keys.

Shard selection uses a fixed FNV-1a hash so recovery and full-resync markers map keys to the same
shard in every process. Inner shard maps retain randomized hash state, preserving bucket-collision
HashDoS protection. A caller can still concentrate keys on one shard lock, which is a contention
risk rather than a hash-table collision attack.

Keyed commands are checked before execution. Ownership changes return `MOVED`; an importing node
accepts a command only after one-command `ASKING`; a migrating source serves existing keys and
returns `ASK` for missing keys. Multi-key commands must hash to one slot. Transactions record one
slot while queueing and recheck ownership at `EXEC`. Blocking commands require one slot; when a
slot's owner changes, blocked clients are rechecked and redirected with `MOVED`.

Pub/Sub commands are keyless and are not redirected or forwarded: each cluster node delivers
published messages only to its own subscribers. Keyless global commands such as `DBSIZE`,
`FLUSHALL`, and `KEYS` are also node-local.

`DUMP` uses a KVD-specific versioned payload with a checksum and absolute expiry milliseconds.
`RESTORE` verifies the payload before changing the store. These payloads are not Redis RDB values.
`MIGRATE` transfers values with `RESTORE`, waits for target acknowledgements, then checks the source
key's WATCH version under its shard lock before deletion. If the key changed in flight it is
transferred again; this fits the store's per-shard locking without holding a lock across network I/O.

`kvd-cluster create`, `reshard`, and `check` perform explicit static-map operations. Followers
continue using KVD's existing replication; cluster clients redirect writes to the configured
leader, and `READONLY` permits local replica reads. Automatic failover and gossip are out of scope:
operators promote a replica using the existing failover procedure and then publish a higher-epoch
cluster map.

## Consequences

This provides Redis Cluster's slot routing and online key migration without pretending that KVD
has Redis's cluster bus or automatic failure detection. A lost owner remains unavailable until an
operator changes the map. The slot index adds fixed accounting and memory overhead only when
cluster mode is enabled. Static configuration is simple to persist and validate, but every node
must receive the same map and epoch through the administration tool.
