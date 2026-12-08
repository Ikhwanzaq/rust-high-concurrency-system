# ADR-0021: Redis-compatible keyspace notifications

## Context

KVD has node-local Pub/Sub but does not retain executed commands as replayable effects. Notifications
must therefore be produced by successful command handlers, while expiry and eviction notifications
must be attached to the existing Store accounting paths.

## Decision

- Add Redis 7.4 `notify-keyspace-events` flags, with an empty default and runtime `CONFIG GET/SET`.
  KVD has one keyspace, database 0, so channels use `@0`.
- Emit command events in command execution order, including within `MULTI/EXEC` and Lua. Emit lazy
  and active expiry events and eviction events from Store counter sites.
- Publish through the existing bounded, nonblocking Pub/Sub queues. Do not block while holding shard
  locks or format channels unless the event class, delivery mode, and active subscriptions match.
- Keep notifications local to the node. Journal application, replica writes, and AOF/snapshot
  recovery do not generate command events.

## Redis 7.4 observations

The differential suite is the compatibility oracle. It retains Redis event names and behavior even
where shorthand command mappings would suggest otherwise: PFADD and PFMERGE publish `pfadd`;
XGROUP SETID publishes `xgroup-setid`; XCLAIM and XAUTOCLAIM publish
`xgroup-createconsumer` only when they create a consumer. `A` enables all data classes, including
HyperLogLog's string-class events, but excludes `m` and `n`. Redis 7.4's canonical CONFIG value omits
an explicitly enabled `n` when `A` is also set, while that `n` flag still produces `new` events.

KVD does not currently implement Redis's `LINSERT` command, so it is excluded from the notification
differential corpus; this feature does not add command support.
KVD also does not implement `ZUNIONSTORE`, `ZINTERSTORE`, `ZDIFFSTORE`, or `ZRANGESTORE`; these
Redis zset write commands are likewise outside the supported-command notification corpus.

The notification differential compares CONFIG/subscription replies and ordered event frames, not
general command replies. One pre-existing RESP2 difference is that KVD encodes a one-element
`ZPOPMIN`/`ZPOPMAX` result as a nested member/score array, while Redis 7.4 returns a flat pair.

KVD's existing `XREAD`/`XREADGROUP BLOCK` parser treats timeout values as seconds; Redis 7.4 treats
them as milliseconds. The differential uses `BLOCK 1` to exercise consumer-creation notifications
without treating timeout duration as part of this notification comparison.

After `CONFIG SET KEAmn`, Redis 7.4 returns the same canonical CONFIG GET value after an invalid
`CONFIG SET Q` but no longer emits `new`; KVD validates invalid values atomically and retains the
explicit `n` flag. The differential reapplies each valid configuration before comparing events,
so it checks invalid-command replies without emulating this Redis error-path side effect.
