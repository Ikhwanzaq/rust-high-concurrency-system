use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;
use rhcs::sentinel::{Endpoint, MonitorConfig, Sentinel, SentinelConfig};
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(version, about = "Monitor KVD replicas and coordinate failover")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:26379")]
    bind: SocketAddr,
    #[arg(long)]
    announce_ip: Option<String>,
    #[arg(long)]
    config: Option<PathBuf>,
    #[arg(long, value_delimiter = ',')]
    peers: Vec<String>,
    #[arg(
        long = "monitor",
        value_name = "NAME,HOST,PORT,QUORUM",
        value_delimiter = ';'
    )]
    monitors: Vec<String>,
    #[arg(long)]
    down_after_ms: Option<u64>,
    #[arg(long)]
    failover_timeout_ms: Option<u64>,
    #[arg(long)]
    auth_user: Option<String>,
    #[arg(long)]
    auth_pass: Option<String>,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    if let Err(error) = run().await {
        eprintln!("kvd-sentinel: {error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    let args = Args::parse();
    let mut config = match args.config.as_ref() {
        Some(path) if path.exists() => SentinelConfig::load(path)?,
        Some(path) => SentinelConfig {
            config_file: Some(path.clone()),
            ..SentinelConfig::default()
        },
        None => SentinelConfig::default(),
    };
    config.bind = args.bind;
    if args.announce_ip.is_some() {
        config.announce_ip = args.announce_ip;
    }
    for monitor in &mut config.monitors {
        if let Some(down_after) = args.down_after_ms {
            monitor.down_after_ms = down_after.max(1);
        }
        if let Some(timeout) = args.failover_timeout_ms {
            monitor.failover_timeout_ms = timeout.max(1);
        }
        if let Some(user) = args.auth_user.as_ref() {
            monitor.auth_user = Some(user.clone());
        }
        if let Some(password) = args.auth_pass.as_ref() {
            monitor.auth_pass = Some(password.clone());
        }
    }
    for peer in args.peers {
        config.peers.push(peer.parse::<Endpoint>()?);
    }
    for monitor in args.monitors {
        let fields = monitor.split(',').collect::<Vec<_>>();
        if fields.len() != 4 {
            return Err("--monitor expects NAME,HOST,PORT,QUORUM".into());
        }
        let port = fields[2]
            .parse::<u16>()
            .map_err(|_| "invalid --monitor port".to_string())?;
        let quorum = fields[3]
            .parse::<usize>()
            .map_err(|_| "invalid --monitor quorum".to_string())?;
        if quorum == 0 {
            return Err("--monitor quorum must be positive".into());
        }
        if config.monitors.iter().any(|known| known.name == fields[0]) {
            continue;
        }
        let mut monitor = MonitorConfig::new(fields[0], Endpoint::new(fields[1], port), quorum);
        if let Some(down_after) = args.down_after_ms {
            monitor.down_after_ms = down_after.max(1);
        }
        if let Some(timeout) = args.failover_timeout_ms {
            monitor.failover_timeout_ms = timeout.max(1);
        }
        monitor.auth_user = args.auth_user.clone();
        monitor.auth_pass = args.auth_pass.clone();
        config.monitors.push(monitor);
    }
    if config.monitors.is_empty() {
        return Err("provide --config with a monitor or pass --monitor".into());
    }
    let sentinel = Sentinel::bind(config)
        .await
        .map_err(|error| error.to_string())?;
    let (_stop, stop_rx) = watch::channel(false);
    tokio::select! {
        result = sentinel.run(stop_rx) => result.map_err(|error| error.to_string()),
        signal = tokio::signal::ctrl_c() => {
            signal.map_err(|error| error.to_string())?;
            Ok(())
        }
    }
}
