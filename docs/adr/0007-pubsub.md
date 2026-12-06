# ADR-0007: Pub/Sub delivery queues

## Status

Accepted

## Context

Redis-compatible channels and patterns need to deliver messages without adding latency to normal
key-value writes or blocking publishers behind clients that stop reading.

## Decision

Keep channel and pattern subscriptions in an in-memory registry local to each server. Every
subscribed connection gets a bounded Tokio message queue, controlled by `--pubsub-buffer`. `PUBLISH`
uses nonblocking `try_send`; a full queue disconnects that subscriber and increments
`kv_pubsub_dropped_clients_total`. Messages and subscriptions are not journalled or replicated.

When no subscription exists, the publish path checks an atomic count and returns without allocating
an event or locking the registry. Subscribed connections use a dedicated read/write loop and only
accept subscribe, unsubscribe, `PING`, `QUIT` and `RESET`.

## Consequences

- A slow subscriber cannot block a publisher; it is disconnected when its bounded queue fills.
- A restarted node loses all subscriptions.
- Operators can observe active channel/pattern gauges and delivery/drop counters.
