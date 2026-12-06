# ADR-0006: Replicate the effect journal; fail over by hand

Status: accepted

## Context
A single kvd is one disk and one process away from an outage. The journal of
[ADR-0005](0005-effect-journal.md) already is a total order of deterministic effects written under
the shard locks, including destructive list operations. Replication needs to decide what is sent,
how a follower that is behind or new catches up, who expires keys, and who decides which node
leads.

## Decision
- **The stream is the journal.** A follower applies the same records as crash recovery, through
  the same function. Followers never see `INCR`, relative TTLs or conditional writes.
- **Positions are journal byte offsets** of one leader process, named by a random id. The leader
  keeps a bounded ring of recent journal bytes; a reconnecting follower inside it continues,
  anyone else gets a full copy.
- **A full copy is a live shard-by-shard dump** preceded by noting the journal offset. Each shard
  dump has a `SYNCSHARD` marker with the source shard count and the journal offset sampled while
  that shard is locked. The follower filters streamed effects per key until the stream passes all
  marks; destructive effects are therefore safe without a global consistent cut.
- **The leader never waits for a follower** unless a client asks with `WAIT`. A follower that
  falls out of the ring is disconnected.
- **Only the leader expires and evicts**; followers hide expired keys and wait for the `DEL`.
- **A follower acknowledges after its own commit**, so `WAIT` means "applied, and as durable as
  that follower is configured to be".
- **Roles change only by `REPLICAOF`.** There is no election.

## Alternatives rejected
- **Forward client commands**: nondeterministic (`INCR` order across shards, TTL clocks), and the
  follower would need the leader's interleaving to reach the same state.
- **Ship snapshot files for a full sync** (Redis' RDB transfer): needs a rewrite per joining
  follower or a shared one with bookkeeping for which journal suffix belongs to it; the live dump
  reuses what exists and holds no extra memory on the leader.
- **Followers expire by their own clock**: fewer `DEL`s on the wire, but clocks differ, and a key
  expired on a follower can still be `PERSIST`ed on the leader.
- **Persist the follower's position and the leader's id across restarts**: turns restarts into
  partial resyncs, but the position must be written atomically with the AOF it describes, and a
  leader that lost unsynced writes in a crash must not keep its id. Left out until restarts of
  large nodes hurt.
- **Synchronous replication by default**: every write would pay a round trip to a follower and
  block when it is down. `WAIT` gives it to the writes that need it.
- **Built-in election (Raft, Sentinel-style)**: needs quorum, terms and fencing to be safe; a
  wrong one loses more data than no failover. An external supervisor can drive `REPLICAOF`.

## Consequences
- Acknowledged writes can be lost in a failover unless the client used `WAIT`.
- Two nodes can accept writes if the operator promotes without fencing the old leader; the old
  leader's divergent writes are discarded when it is repointed.
- Restarting either side costs a full copy, bounded by keyspace size, during which the follower
  answers `-LOADING`.
- The backlog bounds how long a follower may be disconnected and how many bytes may be written
  during a full copy.
- Eviction ([PR #2](https://github.com/Ikhwanzaq/rust-high-concurrency-system/pull/2)) must
  journal its `DEL`s and must not run on a follower.
