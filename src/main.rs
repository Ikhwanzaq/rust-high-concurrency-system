use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use rhcs::acl::AclConfig;
use rhcs::persist::{Fsync, PersistConfig};
use rhcs::replication::ReplConfig;
use rhcs::resp::Limits;
use rhcs::server::{Config, Server};
use rhcs::store::Eviction;
use tracing_subscriber::EnvFilter;

/// Sharded, Redis-compatible in-memory KV server.
#[derive(Parser, Debug)]
#[command(version)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:6379")]
    bind: SocketAddr,
    /// Prometheus endpoint (`/metrics`, `/healthz`); empty to disable.
    #[arg(long, default_value = "127.0.0.1:9121")]
    metrics: String,
    /// Keyspace shards (rounded up to a power of two); default 16 x cores.
    #[arg(long)]
    shards: Option<usize>,
    /// Maximum keyspace memory: bytes or a kb/mb/gb suffix (0 = unlimited).
    #[arg(long, default_value = "0", value_parser = parse_maxmemory)]
    maxmemory: usize,
    /// Maximum tracked keys retained for client-side caching.
    #[arg(long, default_value_t = 1_000_000)]
    tracking_table_max_keys: usize,
    /// Eviction policy used when the per-shard memory budget is reached.
    #[arg(long = "maxmemory-policy", value_enum, default_value_t = Eviction::NoEviction)]
    maxmemory_policy: Eviction,
    /// Runtime worker threads; default one per core (minimum 2).
    #[arg(long)]
    threads: Option<usize>,
    #[arg(long, default_value_t = 10_000)]
    max_clients: usize,
    /// Largest accepted value or argument, bytes.
    #[arg(long, default_value_t = 512 << 20)]
    max_bulk: usize,
    /// Close idle connections after this many seconds (0 = never).
    #[arg(long, default_value_t = 0)]
    idle_timeout: u64,
    /// Seconds to wait for connections to drain on SIGTERM/SIGINT.
    #[arg(long, default_value_t = 5)]
    shutdown_grace: u64,
    /// Data directory. Enables persistence: the keyspace is recovered from it
    /// at startup. Without it everything is in memory only.
    #[arg(long)]
    dir: Option<PathBuf>,
    /// Log every write to an append-only file in --dir. With `no`, only
    /// snapshots are written (--snapshot-interval, BGSAVE, shutdown).
    #[arg(long, default_value = "yes", value_parser = yes_no, action = clap::ArgAction::Set)]
    appendonly: bool,
    /// When the append-only file is fsynced. `always`: before replying.
    #[arg(long, value_enum, default_value = "everysec")]
    appendfsync: Fsync,
    /// Rewrite the append-only file into a snapshot once it reaches this many
    /// bytes and is at least as large as the previous snapshot (0 = never).
    #[arg(long, default_value_t = 64 << 20)]
    aof_rewrite_min_size: u64,
    /// With --appendonly no: seconds between snapshots (0 = only on BGSAVE
    /// and shutdown).
    #[arg(long, default_value_t = 60)]
    snapshot_interval: u64,
    /// Start as a read-only replica of this leader (`host:port`). Change at
    /// runtime with REPLICAOF host port / REPLICAOF NO ONE.
    #[arg(long, value_parser = host_port)]
    replicaof: Option<(String, u16)>,
    /// Authenticate the replica connection to its leader.
    #[arg(long)]
    masteruser: Option<String>,
    #[arg(long)]
    masterauth: Option<String>,
    /// Password for the implicit default user.
    #[arg(long)]
    requirepass: Option<String>,
    /// Redis-compatible ACL file.
    #[arg(long)]
    aclfile: Option<PathBuf>,
    /// Bytes of recent writes a leader keeps so that a replica that
    /// reconnects can continue instead of copying everything again.
    #[arg(long, default_value_t = 16 << 20)]
    repl_backlog_size: usize,
    /// Enable Redis Cluster slot routing and persistent node metadata.
    #[arg(long)]
    cluster_enabled: bool,
    /// Maximum time before a running Lua script may be killed.
    #[arg(long, default_value_t = 5000)]
    lua_time_limit: u64,
    /// Memory budget for each worker's Lua VM.
    #[arg(long, default_value = "64mb", value_parser = parse_maxmemory)]
    lua_maxmemory: usize,
    /// Dedicated Lua execution threads; defaults to twice the runtime workers.
    #[arg(long)]
    lua_threads: Option<usize>,
    /// Seconds without a byte from the leader before a replica reconnects.
    #[arg(long, default_value_t = 5)]
    repl_timeout: u64,
    /// Maximum queued Pub/Sub messages per subscribed client.
    #[arg(long, default_value_t = 1024)]
    pubsub_buffer: usize,
    #[arg(long, default_value = "")]
    notify_keyspace_events: String,
    /// Number of recently acknowledged replicas required before writes.
    #[arg(long, default_value_t = 0)]
    min_replicas_to_write: usize,
    /// Maximum age of a replica acknowledgement for write safety.
    #[arg(long, default_value_t = 10)]
    min_replicas_max_lag: u64,
    /// Sentinel promotion priority (0 disables promotion).
    #[arg(long, default_value_t = 100)]
    replica_priority: u32,
    /// Port to advertise to Sentinel and other replica discovery clients.
    #[arg(long)]
    replica_announce_port: Option<u16>,
}

fn host_port(s: &str) -> Result<(String, u16), String> {
    let (host, port) = s.rsplit_once(':').ok_or("expected host:port")?;
    let port = port.parse().map_err(|_| "invalid port")?;
    Ok((host.to_string(), port))
}

fn yes_no(s: &str) -> Result<bool, String> {
    match s {
        "yes" => Ok(true),
        "no" => Ok(false),
        _ => Err("expected yes or no".into()),
    }
}

fn lua_thread_count(override_count: Option<usize>, runtime_workers: usize) -> usize {
    override_count
        .unwrap_or_else(|| runtime_workers.saturating_mul(2))
        .max(1)
}

fn main() -> std::io::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let a = Args::parse();
    let mut rt = tokio::runtime::Builder::new_multi_thread();
    let threads = a
        .threads
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()))
        .max(2);
    let lua_threads = lua_thread_count(a.lua_threads, threads);
    rt.worker_threads(threads);
    rt.enable_all().build()?.block_on(async move {
        let mut cfg = Config {
            addr: a.bind,
            max_clients: a.max_clients,
            maxmemory: a.maxmemory,
            eviction: a.maxmemory_policy,
            tracking_table_max_keys: a.tracking_table_max_keys,
            limits: Limits {
                max_bulk: a.max_bulk,
                ..Limits::default()
            },
            idle_timeout: (a.idle_timeout > 0).then(|| Duration::from_secs(a.idle_timeout)),
            shutdown_grace: Duration::from_secs(a.shutdown_grace),
            pubsub_buffer: a.pubsub_buffer,
            notify_keyspace_events: a.notify_keyspace_events,
            lua_time_limit: Duration::from_millis(a.lua_time_limit),
            lua_maxmemory: a.lua_maxmemory.max(1),
            lua_threads,
            ..Config::default()
        };
        if let Some(dir) = a.dir {
            cfg.persist = Some(PersistConfig {
                appendonly: a.appendonly,
                fsync: a.appendfsync,
                rewrite_min_size: match a.aof_rewrite_min_size {
                    0 => u64::MAX,
                    n => n,
                },
                snapshot_interval: (a.snapshot_interval > 0)
                    .then(|| Duration::from_secs(a.snapshot_interval)),
                ..PersistConfig::new(dir)
            });
        }
        cfg.repl = ReplConfig {
            backlog: a.repl_backlog_size,
            replicaof: a.replicaof,
            timeout: Duration::from_secs(a.repl_timeout.max(1)),
            masteruser: a.masteruser,
            masterauth: a.masterauth,
            replica_priority: a.replica_priority,
            replica_announce_port: a.replica_announce_port,
            min_replicas_to_write: a.min_replicas_to_write,
            min_replicas_max_lag: Duration::from_secs(a.min_replicas_max_lag.max(1)),
        };
        cfg.acl = AclConfig {
            requirepass: a.requirepass,
            aclfile: a.aclfile,
        };
        cfg.cluster_enabled = a.cluster_enabled;
        if let Some(s) = a.shards {
            cfg.shards = s;
        }
        if !a.metrics.is_empty() {
            cfg.metrics_addr = Some(a.metrics.parse().map_err(std::io::Error::other)?);
        }
        Server::bind(cfg).await?.run(shutdown_signal()).await
    })
}

fn parse_maxmemory(value: &str) -> Result<usize, String> {
    let value = value.trim();
    let lower = value.to_ascii_lowercase();
    for (suffix, multiplier) in [
        ("gb", 1usize << 30),
        ("mb", 1usize << 20),
        ("kb", 1usize << 10),
    ] {
        if let Some(number) = lower.strip_suffix(suffix) {
            let number = number
                .parse::<usize>()
                .map_err(|_| format!("invalid maxmemory value: {value}"))?;
            return number
                .checked_mul(multiplier)
                .ok_or_else(|| format!("maxmemory value overflows usize: {value}"));
        }
    }
    value
        .parse::<usize>()
        .map_err(|_| format!("invalid maxmemory value: {value}"))
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_maxmemory_sizes() {
        assert_eq!(parse_maxmemory("0"), Ok(0));
        assert_eq!(parse_maxmemory("123"), Ok(123));
        assert_eq!(parse_maxmemory("2KB"), Ok(2 << 10));
        assert_eq!(parse_maxmemory("3mB"), Ok(3 << 20));
        assert_eq!(parse_maxmemory("4Gb"), Ok(4 << 30));
        assert!(parse_maxmemory("18446744073709551615gb").is_err());
        assert!(parse_maxmemory("5tb").is_err());
    }

    #[test]
    fn parses_maxmemory_policy_cli_name() {
        let args = Args::try_parse_from([
            "kvd",
            "--maxmemory",
            "2MB",
            "--maxmemory-policy",
            "volatile-lru",
        ])
        .unwrap();
        assert_eq!(args.maxmemory, 2 << 20);
        assert_eq!(args.maxmemory_policy, Eviction::VolatileLru);
    }

    #[test]
    fn parses_lua_threads_cli_override() {
        let args = Args::try_parse_from(["kvd", "--lua-threads", "16"]).unwrap();
        assert_eq!(args.lua_threads, Some(16));
    }

    #[test]
    fn defaults_lua_threads_to_twice_the_runtime_workers() {
        assert_eq!(lua_thread_count(None, 8), 16);
        assert_eq!(lua_thread_count(Some(12), 8), 12);
        assert_eq!(lua_thread_count(Some(0), 8), 1);
    }
}
