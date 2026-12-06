use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use rhcs::persist::{Fsync, PersistConfig};
use rhcs::replication::ReplConfig;
use rhcs::resp::Limits;
use rhcs::server::{Config, Server};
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
    /// Runtime worker threads; default one per core.
    #[arg(long)]
    threads: Option<usize>,
    #[arg(long, default_value_t = 10_000)]
    max_clients: usize,
    /// Largest accepted value or argument, bytes.
    #[arg(long, default_value_t = 16 << 20)]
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
    /// Bytes of recent writes a leader keeps so that a replica that
    /// reconnects can continue instead of copying everything again.
    #[arg(long, default_value_t = 16 << 20)]
    repl_backlog_size: usize,
    /// Seconds without a byte from the leader before a replica reconnects.
    #[arg(long, default_value_t = 5)]
    repl_timeout: u64,
    /// Maximum queued Pub/Sub messages per subscribed client.
    #[arg(long, default_value_t = 1024)]
    pubsub_buffer: usize,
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

fn main() -> std::io::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let a = Args::parse();
    let mut rt = tokio::runtime::Builder::new_multi_thread();
    if let Some(n) = a.threads {
        rt.worker_threads(n);
    }
    rt.enable_all().build()?.block_on(async move {
        let mut cfg = Config {
            addr: a.bind,
            max_clients: a.max_clients,
            limits: Limits {
                max_bulk: a.max_bulk,
                ..Limits::default()
            },
            idle_timeout: (a.idle_timeout > 0).then(|| Duration::from_secs(a.idle_timeout)),
            shutdown_grace: Duration::from_secs(a.shutdown_grace),
            pubsub_buffer: a.pubsub_buffer,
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
        };
        if let Some(s) = a.shards {
            cfg.shards = s;
        }
        if !a.metrics.is_empty() {
            cfg.metrics_addr = Some(a.metrics.parse().map_err(std::io::Error::other)?);
        }
        Server::bind(cfg).await?.run(shutdown_signal()).await
    })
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
