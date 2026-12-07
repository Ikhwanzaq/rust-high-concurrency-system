# ADR-0017: Sentinel failover for standalone replication

**Status: Accepted**

## Context

KVD already accepts remote `REPLICAOF NO ONE`, tracks the offset acknowledged by each replica
through `REPLCONF ACK`, and reports replica addresses and offsets in `INFO replication`. ACK
offsets need no protocol change. Followers announce their reachable listener port with
`REPLCONF listening-port` so the leader reports a dialable endpoint instead of the replication
connection's ephemeral source port.

Manual failover otherwise requires an operator to fence the old leader, select a follower, and
repoint clients and replicas. A coordinator also needs a way to prevent an isolated old leader from
continuing to accept writes.

## Decision

Add a separate `kvd-sentinel` binary. It monitors configured masters with authenticated `PING` and
`INFO replication` requests, discovers replicas from the leader's `INFO` output, and exposes the
Redis Sentinel discovery and control commands needed by clients and operators.

Sentinels configured as peers exchange direct `SENTINEL HELLO` commands on their Sentinel ports.
This deliberately replaces Redis' `__sentinel__:hello` Pub/Sub channel because KVD does not have a
Pub/Sub transport on this branch. A Sentinel may report objective-down only after its configured
quorum has reported subjective-down. A failover leader additionally needs a first-come vote in its
epoch from a majority of all known Sentinels; the monitor quorum does not replace that majority.
The current epoch, per-monitor config epoch and last vote, and known replicas and peers are
preserved by atomic config-file rewrite.

Replica candidates must be reachable or within the configured disconnection tolerance and have
nonzero priority. Selection order is lowest priority, highest acknowledged replication offset, then
lexicographically smallest run ID. Promotion uses remote `REPLICAOF NO ONE`, waits for master role,
and sequentially reconfigures remaining replicas. A returning old master is demoted to the current
master. `parallel-syncs` is accepted in configuration, while KVD performs one reconfiguration at a
time.

KVD adds `--min-replicas-to-write` and `--min-replicas-max-lag`. A leader rejects data writes with
Redis' `NOREPLICAS Not enough good replicas to write.` error unless enough connected replicas have
sent a recent `REPLCONF ACK`. The default threshold is disabled; operators enabling Sentinel
failover should configure the threshold on every potential leader.

## Compatibility and limits

Sentinel speaks RESP2 and implements `get-master-addr-by-name`, `masters`, `master`, `replicas`,
`sentinels`, `ckquorum`, forced `failover`, and `reset`. Replies follow Redis Sentinel's array and
field-name conventions for the supported fields. Redis clients can discover KVD masters through
the Sentinel API, but KVD-specific peer hello and config persistence directives are not intended
to be loaded by Redis Sentinel.

This is standalone replication failover, not Redis Cluster failover. DR per partition group is out
of scope. Deploy Sentinels across independent failure domains, firewall their command ports, and
use `WAIT 1 <ms>` when an acknowledged write must survive promotion. Asynchronous writes without a
successful `WAIT` may be lost.

## Consequences

- No replication protocol change is required; per-replica offsets already arrive in `REPLCONF ACK`.
- Configured direct peer addresses replace Redis Sentinel Pub/Sub discovery and must be maintained.
- Sentinel clients can follow a promoted master, and connected replicas are reconfigured
  automatically.
- `min-replicas-to-write` limits old-leader divergence but does not make asynchronous replication
  synchronous or replace fencing outside the Sentinel quorum.
