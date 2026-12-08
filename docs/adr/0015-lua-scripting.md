# ADR-0015: Lua scripting

## Status

Accepted.

## Context

Clients need Redis-compatible `EVAL`, `EVALSHA`, and script-cache commands while preserving KVD's
sharded concurrency model, ACL checks, and effect-based persistence and replication.

## Decision

KVD embeds vendored Lua 5.1 with one warm VM per dedicated Lua worker thread. EVAL commands are
submitted to a fixed pool and the connection awaits a oneshot result; the worker acquires and
releases the script transaction locks itself. `--lua-threads` sets the pool size and defaults to
twice the Tokio runtime worker count. The VM exposes base, table, string, and math only; it removes
file, OS, package, debug, coroutine, and dynamic loading facilities. `cjson`, `cmsgpack`, and `bit`
are unsupported. Script source is cached globally by lowercase SHA-1; each worker caches its
compiled function and invalidates local functions after `SCRIPT FLUSH`.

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

`--lua-time-limit` defaults to 5000 ms and `--lua-maxmemory` defaults to 64 MiB per VM. The fixed
pool bounds concurrent scripts to the configured worker count. A script continues running after
its time limit and keeps its declared shard locks. Client commands touching those shards wait
asynchronously and return Redis's `BUSY` error after the limit; commands on unrelated shards remain
available. The sweeper and metrics renderer skip contended shards. `SCRIPT KILL` requests
cancellation through an instruction hook checked every 1000 Lua instructions. The kill path
accesses only the active-script registry and atomics, not shard locks. A state transition prevents
an accepted kill from racing with a later write. Once a script has issued a write command, KILL
returns Redis-compatible `UNKILLABLE`.

In a 2M-request EVALSHA benchmark with 50 connections, pipeline 16, and 100k random keys, KVD
measured about 145k ops/s with 8 Lua threads and 193k ops/s with 16; Redis 7.4 measured 443k ops/s.
The default of 16 threads on an 8-worker runtime reflects the better KVD result. Profiling found
about 57 µs in outer dispatch/queueing, compared with about 7 µs waiting in the Lua pool, 9 µs in
Lua setup, and 18 µs running the script. Outer dispatch/queueing remains a known performance gap;
the dedicated pool improves throughput but does not approach Redis's result.

## Consequences

Scripts are atomic over declared key shards and share transaction journaling. Commands targeting
those shards await asynchronously and receive `BUSY` after the configured time limit; unrelated
shards remain available. Unlike Redis's single-threaded execution, non-cluster scripts can run
concurrently when their locked shard sets are disjoint. Accessing an undeclared key on an unlocked
shard is rejected even in non-cluster mode; this restriction keeps lock acquisition deterministic.
The supported Lua library surface does not include Redis modules such as `cjson`, `cmsgpack`, or
`bit`.
