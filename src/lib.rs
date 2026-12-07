//! A sharded, Redis-compatible (RESP2 subset) in-memory key-value server.
//!
//! * [`resp`]: zero-copy incremental RESP parser and reply encoder.
//! * [`store`]: lock-striped keyspace with TTLs and atomic multi-key ops.
//! * [`cmd`]: command dispatch.
//! * [`server`]: accept loop, per-connection pipelining, limits, graceful shutdown.
//! * [`metrics`]: counters and a minimal Prometheus endpoint.

pub mod acl;
pub mod cluster;
pub mod cmd;
pub mod journal;
pub mod metrics;
pub mod persist;
pub mod pubsub;
pub mod replication;
pub mod resp;
pub mod scripting;
pub mod sentinel;
pub mod server;
pub mod store;
pub mod stream;
pub mod tracking;
pub mod zset;
