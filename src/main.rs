use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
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
    /// Eviction policy used when the per-shard memory budget is reached.
    #[arg(long = "maxmemory-policy", value_enum, default_value_t = Eviction::NoEviction)]
    maxmemory_policy: Eviction,
    /// Directory containing dump.kvd; persistence is disabled when omitted.
    #[arg(long)]
    dir: Option<PathBuf>,
    /// Periodic snapshot interval in seconds (0 disables periodic saves).
    #[arg(long, default_value_t = 60)]
    save_interval: u64,
    /// Start with an empty store and quarantine an invalid dump.
    #[arg(long)]
    ignore_corrupt_dump: bool,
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
            maxmemory: a.maxmemory,
            eviction: a.maxmemory_policy,
            dir: a.dir,
            save_interval: Duration::from_secs(a.save_interval),
            ignore_corrupt_dump: a.ignore_corrupt_dump,
            limits: Limits {
                max_bulk: a.max_bulk,
                ..Limits::default()
            },
            idle_timeout: (a.idle_timeout > 0).then(|| Duration::from_secs(a.idle_timeout)),
            shutdown_grace: Duration::from_secs(a.shutdown_grace),
            ..Config::default()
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
    fn parses_persistence_flags() {
        let args = Args::try_parse_from([
            "kvd",
            "--dir",
            "/data",
            "--save-interval",
            "0",
            "--ignore-corrupt-dump",
        ])
        .unwrap();
        assert_eq!(args.dir, Some(PathBuf::from("/data")));
        assert_eq!(args.save_interval, 0);
        assert!(args.ignore_corrupt_dump);
    }
}
