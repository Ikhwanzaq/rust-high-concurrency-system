# ADR-0016: RESP3 and client-side tracking

## Status

Accepted.

## Context

KVD's RESP2-only reply path prevents RESP3 clients from receiving native maps, doubles, nulls, and
pushes. Client-side caches also need reliable invalidation across concurrent writes, transactions,
Lua scripts, expiry, eviction, persistence replay, and follower-applied effects.

## Decision

Connections remain RESP2 until `HELLO 3`; `HELLO 2` switches back. A protocol-aware reply writer
encodes maps, sets, nulls, doubles, booleans, pushes, and verbatim strings. RESP2 maps flatten to
key/value arrays, doubles use the existing score formatter, and null uses the command's RESP2 null
form. Command logic is shared between protocols. Supported shape changes include `HGETALL` and
`CONFIG GET` maps, `ZSCORE`/`ZINCRBY` doubles, `ZRANGE WITHSCORES` member/double pairs, and `XREAD`
and `XINFO` maps. Lua `redis.setresp(3)` maps RESP3 values to Lua wrapper tables (`{map={}}`,
`{set={}}`, `{double=n}`), booleans to Lua booleans, null to nil, and back to RESP3 replies.

`CLIENT TRACKING` is available only on RESP3 connections. Default mode records each client's read
keys in bounded per-shard tables; `BCAST` uses prefixes without per-key registration.
`OPTIN`/`OPTOUT`, one-command `CLIENT CACHING YES|NO`, and `NOLOOP` follow Redis tracking
semantics. `CLIENT ID`, `GETREDIR`, and `TRACKINGINFO` are supported. `REDIRECT` returns
`ERR REDIRECT is not supported yet`; Pub/Sub channel `#6` is not implemented.

Shard mutations collect changed keys while locked and enqueue invalidations only after releasing
the shard locks. Transaction and script changes are batched at completion. A flush-all push uses a
null key array. Reads on followers register locally, and follower-applied writes invalidate those
registrations. The per-client push queue is bounded; overflow disconnects that client and increments
`client_tracking_disconnects_total`. `--tracking-table-max-keys` defaults to 1,000,000; table
capacity is divided across shards, and evicted entries are invalidated before the client can
continue relying on them. With no tracking clients, mutation hot paths use a relaxed active-client
check to skip tracking work.

## Consequences

RESP2 remains wire-compatible by default, while RESP3 clients get protocol-native types and tracking
pushes. Tracking consumes memory proportional to retained key/client relationships and can evict
registrations when its configured bound is reached. The exported
`client_tracking_tracked_keys` and `client_tracking_table_bytes` metrics report table count and an
approximate memory estimate; allocator and hash-table slack are not included. Slow readers are
disconnected rather than allowing unbounded push queues.
