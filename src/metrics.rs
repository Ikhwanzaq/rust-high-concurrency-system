//! Process-wide counters and a Prometheus text renderer.
//!
//! Connections count commands and bytes locally and publish once per pipeline
//! batch, so the shared atomics see one `fetch_add` per batch rather than one
//! per command.

use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use crate::persist::Persistence;
use crate::store::Store;

#[derive(Default)]
pub struct Metrics {
    pub connections_active: AtomicU64,
    pub connections_total: AtomicU64,
    pub connections_rejected: AtomicU64,
    pub commands_total: AtomicU64,
    pub command_errors_total: AtomicU64,
    pub protocol_errors_total: AtomicU64,
    pub bytes_read_total: AtomicU64,
    pub bytes_written_total: AtomicU64,
    pub batches_total: AtomicU64,
}

impl Metrics {
    pub fn render(&self, store: &Store, persistence: &Persistence) -> String {
        let mut out = String::with_capacity(2048);
        let mut put = |name: &str, kind: &str, help: &str, v: u64| {
            let _ = writeln!(
                out,
                "# HELP kv_{name} {help}\n# TYPE kv_{name} {kind}\nkv_{name} {v}"
            );
        };
        let g = |a: &AtomicU64| a.load(Relaxed);
        put(
            "connections_active",
            "gauge",
            "Open client connections.",
            g(&self.connections_active),
        );
        put(
            "connections_total",
            "counter",
            "Accepted client connections.",
            g(&self.connections_total),
        );
        put(
            "connections_rejected_total",
            "counter",
            "Connections refused by max-clients.",
            g(&self.connections_rejected),
        );
        put(
            "commands_total",
            "counter",
            "Executed commands.",
            g(&self.commands_total),
        );
        put(
            "command_errors_total",
            "counter",
            "Commands answered with an error.",
            g(&self.command_errors_total),
        );
        put(
            "protocol_errors_total",
            "counter",
            "Connections closed for malformed input.",
            g(&self.protocol_errors_total),
        );
        put(
            "bytes_read_total",
            "counter",
            "Bytes read from clients.",
            g(&self.bytes_read_total),
        );
        put(
            "bytes_written_total",
            "counter",
            "Bytes written to clients.",
            g(&self.bytes_written_total),
        );
        put(
            "batches_total",
            "counter",
            "Pipeline batches (one write syscall each).",
            g(&self.batches_total),
        );
        put(
            "keys",
            "gauge",
            "Stored keys, including expired keys not yet reclaimed.",
            store.len() as u64,
        );
        put(
            "used_memory_bytes",
            "gauge",
            "Bytes used by stored key/value entries.",
            store.used_memory() as u64,
        );
        put(
            "maxmemory_bytes",
            "gauge",
            "Configured maximum store memory in bytes; zero means unlimited.",
            store.maxmemory() as u64,
        );
        put(
            "evicted_keys_total",
            "counter",
            "Keys removed by maxmemory eviction.",
            store.evicted_total(),
        );
        put(
            "expired_keys_total",
            "counter",
            "Keys removed by expiry.",
            store.expired_total(),
        );
        put(
            "shards",
            "gauge",
            "Keyspace shards.",
            store.shard_count() as u64,
        );
        put(
            "snapshot_in_progress",
            "gauge",
            "Whether a snapshot save is currently running.",
            persistence.in_progress() as u64,
        );
        put(
            "snapshot_last_success_unixtime",
            "gauge",
            "Unix time of the last successful snapshot.",
            persistence.last_save_time(),
        );
        put(
            "snapshot_last_bytes",
            "gauge",
            "Bytes in the last successfully written snapshot.",
            persistence.last_bytes(),
        );
        put(
            "snapshot_failures_total",
            "counter",
            "Failed snapshot save attempts.",
            persistence.failures_total(),
        );
        put(
            "changes_since_last_save",
            "gauge",
            "Successful mutations since the last completed snapshot.",
            store.changes_since_last_save(),
        );
        drop(put);
        let _ = writeln!(
            out,
            "# HELP kv_snapshot_last_duration_seconds Duration of the last snapshot save.\n\
             # TYPE kv_snapshot_last_duration_seconds gauge\n\
             kv_snapshot_last_duration_seconds {:.6}",
            persistence.last_duration_seconds()
        );
        let _ = writeln!(
            out,
            "# HELP kv_snapshot_last_pause_seconds Time shard locks were held for the last snapshot.\n\
             # TYPE kv_snapshot_last_pause_seconds gauge\n\
             kv_snapshot_last_pause_seconds {:.6}",
            persistence.last_pause_seconds()
        );
        out
    }
}
