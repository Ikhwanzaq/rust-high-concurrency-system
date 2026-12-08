//! Process-wide counters and a Prometheus text renderer.
//!
//! Connections count commands and bytes locally and publish once per pipeline
//! batch, so the shared atomics see one `fetch_add` per batch rather than one
//! per command.

use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

use crate::introspection::Introspection;
use crate::persist::PersistStats;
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
    pub persist: Arc<PersistStats>,
    pub repl: Arc<crate::replication::ReplStats>,
    pub introspection: Arc<Introspection>,
}

impl Metrics {
    pub fn render(&self, store: &Store) -> String {
        let (keys, used_memory) = store.try_keyspace_stats();
        self.render_with_keyspace(store, keys, used_memory)
    }

    pub fn render_with_keyspace(&self, store: &Store, keys: usize, used_memory: usize) -> String {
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
            keys as u64,
        );
        put(
            "used_memory_bytes",
            "gauge",
            "Bytes used by stored key/value entries.",
            used_memory as u64,
        );
        put(
            "scan_cursor_bytes",
            "gauge",
            "Bytes retained by collection scan cursor snapshots.",
            store.scan_cursor_bytes() as u64,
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
            "keyspace_notifications_total",
            "counter",
            "Keyspace notification events generated.",
            store.keyspace_notifications_total(),
        );
        put(
            "client_tracking_disconnects_total",
            "counter",
            "Tracked clients disconnected after overflowing their push queue.",
            store.tracking_disconnects_total(),
        );
        put(
            "client_tracking_tracked_keys",
            "gauge",
            "Distinct keys retained by client-side tracking.",
            store.tracking_table_entries() as u64,
        );
        put(
            "client_tracking_table_bytes",
            "gauge",
            "Estimated bytes used by client-side tracking tables.",
            store.tracking_table_memory_bytes() as u64,
        );
        put(
            "blocked_clients",
            "gauge",
            "Clients waiting on blocking list commands.",
            store.blocked_clients(),
        );
        put(
            "blocked_served_total",
            "counter",
            "Blocking list commands served by a write.",
            store.blocked_served_total(),
        );
        put(
            "blocked_timeouts_total",
            "counter",
            "Blocking list commands that timed out.",
            store.blocked_timeouts_total(),
        );
        put(
            "shards",
            "gauge",
            "Keyspace shards.",
            store.shard_count() as u64,
        );
        let r = &self.repl;
        put(
            "repl_is_replica",
            "gauge",
            "1 while this server follows a leader.",
            g(&r.is_replica),
        );
        put(
            "repl_link_up",
            "gauge",
            "1 while a replica is connected to its leader and past the initial sync.",
            g(&r.link_up),
        );
        put(
            "repl_link_drops_total",
            "counter",
            "Times a replica lost an established link to its leader.",
            g(&r.link_drops),
        );
        put(
            "repl_leader_offset",
            "gauge",
            "Leader journal offset a replica has applied.",
            g(&r.leader_offset),
        );
        put(
            "repl_connected_replicas",
            "gauge",
            "Replicas currently fed by this server.",
            g(&r.replicas),
        );
        put(
            "repl_full_syncs_total",
            "counter",
            "Full resyncs served to replicas.",
            g(&r.full_syncs),
        );
        put(
            "repl_partial_syncs_total",
            "counter",
            "Partial resyncs served from the backlog.",
            g(&r.partial_syncs),
        );
        let p = &self.persist;
        if g(&p.enabled) == 1 {
            put(
                "aof_size_bytes",
                "gauge",
                "Size of the current append-only file.",
                g(&p.aof_size),
            );
            put(
                "aof_fsyncs_total",
                "counter",
                "fsync calls on the append-only file.",
                g(&p.aof_fsyncs),
            );
            put(
                "aof_write_errors_total",
                "counter",
                "Failed writes to the append-only file (retried).",
                g(&p.aof_write_errors),
            );
            put(
                "snapshot_size_bytes",
                "gauge",
                "Size of the newest snapshot.",
                g(&p.snapshot_size),
            );
            put(
                "rewrites_total",
                "counter",
                "Completed snapshots / AOF rewrites.",
                g(&p.rewrites),
            );
            put(
                "rewrite_failures_total",
                "counter",
                "Failed snapshots / AOF rewrites.",
                g(&p.rewrite_failures),
            );
            put(
                "last_save_timestamp_seconds",
                "gauge",
                "Unix time of the last completed snapshot (0 = none since start).",
                g(&p.last_save_unix),
            );
            put(
                "recovery_snapshot_keys",
                "gauge",
                "Keys loaded from the snapshot at startup.",
                g(&p.loaded_keys),
            );
            put(
                "recovery_aof_records",
                "gauge",
                "AOF records replayed at startup.",
                g(&p.replayed_records),
            );
            put(
                "recovery_truncated_bytes",
                "gauge",
                "Bytes of an incomplete last AOF record dropped at startup.",
                g(&p.truncated_bytes),
            );
        }
        out
    }
}
