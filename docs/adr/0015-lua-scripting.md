# ADR-0015: Lua scripting

## Status

Accepted.

## Context

Clients need Redis-compatible `EVAL`, `EVALSHA`, and script-cache commands while preserving KVD's
sharded concurrency model, ACL checks, and effect-based persistence and replication.

## Decision

KVD embeds vendored Lua 5.1 with one VM created lazily per blocking-pool worker thread. EVAL
commands run in a bounded Tokio blocking pool; the connection awaits a oneshot result, and the
worker acquires and releases the script transaction locks itself. The VM exposes base, table,
string, and math only; it removes file, OS, package, debug, coroutine, and dynamic loading
facilities. `cjson`, `cmsgpack`, and `bit` are unsupported. Script source is cached globally by
lowercase SHA-1; each worker caches its compiled function and invalidates local functions after
`SCRIPT FLUSH`.

`EVAL`, `EVALSHA`, their read-only forms, and `SCRIPT LOAD|EXISTS|FLUSH|KILL` share Redis reply
conversions. `redis.call` and `redis.pcall` invoke the same transaction command executor used by
`EXEC`; each nested command is validated and checked against the invoking user's ACL.
`redis.setresp(3)` is accepted like Redis 7.4, but RESP3-specific wire encodings are not
implemented; replies remain RESP2.

A script holds the sorted, deduplicated shard locks for its declared `KEYS` for the full execution.
Its effects are buffered in one transaction and journaled as one `__TXN` record; followers apply
those effects and never replay the Lua source. On a follower, read-only scripts remain available,
while a write call returns `READONLY`. Blocking commands invoked from scripts use the transaction
executor and therefore do not wait.

In cluster mode, the declared keys are routed and checked for `CROSSSLOT` and ownership before
execution, and every nested keyed command must reference a declared key. In non-cluster mode, a
script may access an undeclared key only when its shard is already locked by a declared key. This
conservative rule avoids adding locks after script execution begins.

`--lua-time-limit` defaults to 5000 ms and `--lua-maxmemory` defaults to 64 MiB per VM. The
blocking pool bounds concurrent script VMs by the host's available parallelism (minimum two). A
script continues running after its time limit and keeps its declared shard locks. Client commands
touching those shards wait asynchronously and return Redis's `BUSY` error after the limit; commands
on unrelated shards remain available. The sweeper and metrics renderer skip contended shards.
`SCRIPT KILL` requests cancellation through an instruction hook checked every 1000 Lua
instructions. The kill path accesses only the active-script registry and atomics, not shard locks.
A state transition prevents an accepted kill from racing with a later write. Once a script has
issued a write command, KILL returns Redis-compatible `UNKILLABLE`.

## Consequences

Scripts are atomic over declared key shards and share transaction journaling. Commands targeting
those shards await asynchronously and receive `BUSY` after the configured time limit; unrelated
shards remain available. Unlike Redis's single-threaded execution, non-cluster scripts can run
concurrently when their locked shard sets are disjoint. Accessing an undeclared key on an unlocked
shard is rejected even in non-cluster mode; this restriction keeps lock acquisition deterministic.
The supported Lua library surface does not include Redis modules such as `cjson`, `cmsgpack`, or
`bit`.
