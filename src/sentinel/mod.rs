//! Sentinel-style monitoring and failover for standalone KVD replication.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::{interval, timeout};
use tracing::{info, warn};

use crate::resp::{self, Limits, Reply};

const CONNECT_TIMEOUT: Duration = Duration::from_millis(300);
const COMMAND_TIMEOUT: Duration = Duration::from_millis(500);
const MONITOR_TICK: Duration = Duration::from_millis(250);

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Endpoint {
    pub host: String,
    pub port: u16,
}

impl Endpoint {
    pub fn new(host: impl Into<String>, port: u16) -> Endpoint {
        Endpoint {
            host: host.into(),
            port,
        }
    }
}

impl std::fmt::Display for Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.host.contains(':') && !self.host.starts_with('[') {
            write!(f, "[{}]:{}", self.host, self.port)
        } else {
            write!(f, "{}:{}", self.host, self.port)
        }
    }
}

impl FromStr for Endpoint {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if let Ok(address) = value.parse::<SocketAddr>() {
            return Ok(Endpoint::new(address.ip().to_string(), address.port()));
        }
        let (host, port) = value
            .rsplit_once(':')
            .ok_or_else(|| format!("expected host:port, got {value}"))?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let port = port
            .parse::<u16>()
            .map_err(|_| format!("invalid port in {value}"))?;
        if host.is_empty() || port == 0 {
            return Err(format!("invalid endpoint {value}"));
        }
        Ok(Endpoint::new(host, port))
    }
}

#[derive(Clone, Debug)]
pub struct MonitorConfig {
    pub name: String,
    pub master: Endpoint,
    pub quorum: usize,
    pub down_after_ms: u64,
    pub failover_timeout_ms: u64,
    pub parallel_syncs: usize,
    pub auth_user: Option<String>,
    pub auth_pass: Option<String>,
    pub config_epoch: u64,
    pub last_vote_epoch: u64,
    pub last_vote_run_id: String,
    pub known_replicas: Vec<Endpoint>,
}

impl MonitorConfig {
    pub fn new(name: impl Into<String>, master: Endpoint, quorum: usize) -> MonitorConfig {
        MonitorConfig {
            name: name.into(),
            master,
            quorum,
            down_after_ms: 5_000,
            failover_timeout_ms: 60_000,
            parallel_syncs: 1,
            auth_user: None,
            auth_pass: None,
            config_epoch: 0,
            last_vote_epoch: 0,
            last_vote_run_id: String::new(),
            known_replicas: Vec::new(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct SentinelConfig {
    pub bind: SocketAddr,
    pub announce_ip: Option<String>,
    pub config_file: Option<PathBuf>,
    pub current_epoch: u64,
    pub peers: Vec<Endpoint>,
    pub peer_run_ids: BTreeMap<Endpoint, String>,
    pub monitors: Vec<MonitorConfig>,
}

impl Default for SentinelConfig {
    fn default() -> SentinelConfig {
        SentinelConfig {
            bind: ([127, 0, 0, 1], 26_379).into(),
            announce_ip: None,
            config_file: None,
            current_epoch: 0,
            peers: Vec::new(),
            peer_run_ids: BTreeMap::new(),
            monitors: Vec::new(),
        }
    }
}

impl SentinelConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<SentinelConfig, String> {
        let path = path.as_ref();
        let text = fs::read_to_string(path)
            .map_err(|error| format!("read sentinel config {}: {error}", path.display()))?;
        let mut config = SentinelConfig {
            config_file: Some(path.to_path_buf()),
            ..SentinelConfig::default()
        };
        let mut monitors = BTreeMap::<String, MonitorConfig>::new();
        let mut peers = BTreeMap::<Endpoint, String>::new();
        for (line_number, line) in text.lines().enumerate() {
            let line = line.split('#').next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            let fields = line.split_whitespace().collect::<Vec<_>>();
            if fields.first() != Some(&"sentinel") || fields.len() < 3 {
                return Err(format!("invalid sentinel config line {}", line_number + 1));
            }
            match fields[1] {
                "monitor" if fields.len() == 6 => {
                    let port = parse_port(fields[4], line_number)?;
                    let quorum = fields[5]
                        .parse::<usize>()
                        .map_err(|_| format!("invalid quorum on line {}", line_number + 1))?;
                    if quorum == 0 {
                        return Err(format!(
                            "quorum must be positive on line {}",
                            line_number + 1
                        ));
                    }
                    monitors.insert(
                        fields[2].to_string(),
                        MonitorConfig::new(fields[2], Endpoint::new(fields[3], port), quorum),
                    );
                }
                "down-after-milliseconds" if fields.len() == 4 => {
                    let monitor = config_monitor(&mut monitors, fields[2])?;
                    monitor.down_after_ms = parse_nonzero(fields[3], line_number)?;
                }
                "failover-timeout" if fields.len() == 4 => {
                    let monitor = config_monitor(&mut monitors, fields[2])?;
                    monitor.failover_timeout_ms = parse_nonzero(fields[3], line_number)?;
                }
                "parallel-syncs" if fields.len() == 4 => {
                    let monitor = config_monitor(&mut monitors, fields[2])?;
                    monitor.parallel_syncs = fields[3]
                        .parse::<usize>()
                        .map_err(|_| format!("invalid parallel-syncs on line {}", line_number + 1))?
                        .max(1);
                }
                "auth-user" if fields.len() == 4 => {
                    config_monitor(&mut monitors, fields[2])?.auth_user =
                        Some(fields[3].to_string());
                }
                "auth-pass" if fields.len() == 4 => {
                    config_monitor(&mut monitors, fields[2])?.auth_pass =
                        Some(fields[3].to_string());
                }
                "config-epoch" if fields.len() == 4 => {
                    config_monitor(&mut monitors, fields[2])?.config_epoch = fields[3]
                        .parse()
                        .map_err(|_| format!("invalid config epoch on line {}", line_number + 1))?;
                }
                "last-vote" if fields.len() == 5 => {
                    let monitor = config_monitor(&mut monitors, fields[2])?;
                    monitor.last_vote_epoch = fields[3]
                        .parse()
                        .map_err(|_| format!("invalid vote epoch on line {}", line_number + 1))?;
                    monitor.last_vote_run_id = if fields[4] == "-" {
                        String::new()
                    } else {
                        fields[4].to_string()
                    };
                }
                "known-replica" if fields.len() == 5 => {
                    let port = parse_port(fields[4], line_number)?;
                    config_monitor(&mut monitors, fields[2])?
                        .known_replicas
                        .push(Endpoint::new(fields[3], port));
                }
                "known-sentinel" if fields.len() == 6 => {
                    peers.insert(
                        Endpoint::new(fields[3], parse_port(fields[4], line_number)?),
                        if fields[5] == "-" {
                            String::new()
                        } else {
                            fields[5].to_string()
                        },
                    );
                }
                "current-epoch" if fields.len() == 3 => {
                    config.current_epoch = fields[2].parse::<u64>().map_err(|_| {
                        format!("invalid current epoch on line {}", line_number + 1)
                    })?;
                }
                "announce-ip" if fields.len() == 3 => {
                    config.announce_ip = Some(fields[2].to_string());
                }
                _ => {
                    return Err(format!(
                        "unsupported sentinel directive on line {}",
                        line_number + 1
                    ));
                }
            }
        }
        config.peers = peers.keys().cloned().collect();
        config.peer_run_ids = peers;
        config.monitors = monitors.into_values().collect();
        Ok(config)
    }
}

fn config_monitor<'a>(
    monitors: &'a mut BTreeMap<String, MonitorConfig>,
    name: &str,
) -> Result<&'a mut MonitorConfig, String> {
    monitors
        .get_mut(name)
        .ok_or_else(|| format!("sentinel monitor {name} must precede its options"))
}

fn parse_port(value: &str, line: usize) -> Result<u16, String> {
    let port = value
        .parse::<u16>()
        .map_err(|_| format!("invalid port on line {}", line + 1))?;
    if port == 0 {
        return Err(format!("invalid port on line {}", line + 1));
    }
    Ok(port)
}

fn parse_nonzero(value: &str, line: usize) -> Result<u64, String> {
    let number = value
        .parse::<u64>()
        .map_err(|_| format!("invalid duration on line {}", line + 1))?;
    if number == 0 {
        return Err(format!("duration must be positive on line {}", line + 1));
    }
    Ok(number)
}

#[derive(Clone)]
struct ReplicaState {
    endpoint: Endpoint,
    run_id: String,
    priority: i64,
    offset: i64,
    last_seen: Instant,
    reachable: bool,
    master_link_status: String,
}

#[derive(Clone)]
struct MonitorRuntime {
    config_epoch: u64,
    current_epoch: u64,
    last_vote_epoch: u64,
    last_vote_run_id: String,
    down_since: Option<Instant>,
    last_ok_ping: Option<Instant>,
    last_ping: Option<Instant>,
    info_refresh: Option<Instant>,
    sdown: bool,
    odown: bool,
    forced: bool,
    failover_state: String,
    last_failover_attempt: Option<Instant>,
    last_failover: Option<Instant>,
    replicas: BTreeMap<Endpoint, ReplicaState>,
    known_sentinels: BTreeMap<Endpoint, String>,
    old_masters: BTreeSet<Endpoint>,
    master_run_id: String,
}

#[derive(Clone, Copy)]
struct DownReport {
    sdown: bool,
    received_at: Instant,
}

#[derive(Clone)]
struct Monitor {
    config: MonitorConfig,
    runtime: MonitorRuntime,
}

struct Inner {
    bind: SocketAddr,
    announce_ip: String,
    run_id: String,
    config_file: Option<PathBuf>,
    monitors: RwLock<BTreeMap<String, Monitor>>,
    peers: RwLock<BTreeMap<Endpoint, String>>,
    persist_lock: Mutex<()>,
}

pub struct Sentinel {
    listener: TcpListener,
    inner: Arc<Inner>,
}

impl Sentinel {
    pub async fn bind(config: SentinelConfig) -> io::Result<Sentinel> {
        if config.monitors.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "at least one sentinel monitor is required",
            ));
        }
        let listener = TcpListener::bind(config.bind).await?;
        let bind = listener.local_addr()?;
        let announce_ip = config.announce_ip.unwrap_or_else(|| bind.ip().to_string());
        let run_id = make_run_id();
        let current_epoch = config.current_epoch;
        let peer_run_ids = config.peer_run_ids;
        let peers = config
            .peers
            .into_iter()
            .map(|endpoint| {
                let run_id = peer_run_ids.get(&endpoint).cloned().unwrap_or_default();
                (endpoint, run_id)
            })
            .collect::<BTreeMap<_, _>>();
        let monitors = config
            .monitors
            .into_iter()
            .map(|config| {
                let mut runtime = initial_runtime(&config, &peers);
                runtime.current_epoch = runtime.current_epoch.max(current_epoch);
                (config.name.clone(), Monitor { config, runtime })
            })
            .collect::<BTreeMap<_, _>>();
        let inner = Arc::new(Inner {
            bind,
            announce_ip,
            run_id,
            config_file: config.config_file,
            monitors: RwLock::new(monitors),
            peers: RwLock::new(peers),
            persist_lock: Mutex::new(()),
        });
        persist_config(&inner)?;
        Ok(Sentinel { listener, inner })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub async fn run(self, mut stop: watch::Receiver<bool>) -> io::Result<()> {
        let inner = self.inner.clone();
        let monitor_stop = stop.clone();
        let monitor_task = tokio::spawn(async move { monitor_loop(inner, monitor_stop).await });
        let mut clients = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                changed = stop.changed() => {
                    if changed.is_err() || *stop.borrow() {
                        break;
                    }
                }
                accepted = self.listener.accept() => {
                    let (stream, _) = accepted?;
                    clients.spawn(handle_client(stream, self.inner.clone(), stop.clone()));
                }
                Some(_) = clients.join_next(), if !clients.is_empty() => {}
            }
        }
        clients.abort_all();
        monitor_task.abort();
        Ok(())
    }
}

#[derive(Clone)]
struct NodeInfo {
    role: String,
    master_host: String,
    master_port: u16,
    master_link_status: String,
    replica_priority: i64,
    replication_offset: i64,
    master_run_id: String,
    replicas: Vec<(Endpoint, i64)>,
}

impl NodeInfo {
    fn from_info(text: &[u8]) -> NodeInfo {
        let mut fields = BTreeMap::<String, String>::new();
        for line in String::from_utf8_lossy(text).lines() {
            if let Some((key, value)) = line.split_once(':') {
                if !key.starts_with('#') {
                    fields.insert(key.to_string(), value.to_string());
                }
            }
        }
        let mut replicas = Vec::new();
        for (key, value) in &fields {
            if !key
                .strip_prefix("slave")
                .is_some_and(|suffix| suffix.parse::<usize>().is_ok())
            {
                continue;
            }
            let parts = value
                .split(',')
                .filter_map(|part| part.split_once('='))
                .collect::<BTreeMap<_, _>>();
            if let (Some(host), Some(port)) = (parts.get("ip"), parts.get("port")) {
                if let Ok(port) = port.parse::<u16>() {
                    replicas.push((
                        Endpoint::new(*host, port),
                        parts
                            .get("offset")
                            .and_then(|offset| offset.parse::<i64>().ok())
                            .unwrap_or(0),
                    ));
                }
            }
        }
        let get_num = |key: &str, default: i64| {
            fields
                .get(key)
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(default)
        };
        NodeInfo {
            role: fields.get("role").cloned().unwrap_or_default(),
            master_host: fields.get("master_host").cloned().unwrap_or_default(),
            master_port: get_num("master_port", 0).clamp(0, u16::MAX as i64) as u16,
            master_link_status: fields
                .get("master_link_status")
                .cloned()
                .unwrap_or_default(),
            replica_priority: get_num("slave_priority", get_num("replica_priority", 100)),
            replication_offset: get_num("slave_repl_offset", get_num("master_repl_offset", 0)),
            master_run_id: fields.get("master_replid").cloned().unwrap_or_default(),
            replicas,
        }
    }
}

async fn monitor_loop(inner: Arc<Inner>, mut stop: watch::Receiver<bool>) {
    let mut ticker = interval(MONITOR_TICK);
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let names = inner.monitors.read().keys().cloned().collect::<Vec<_>>();
                for name in names {
                    if let Err(error) = monitor_once(&inner, &name).await {
                        warn!(%error, monitor = %name, "sentinel monitor tick failed");
                    }
                }
            }
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow() {
                    return;
                }
            }
        }
    }
}

async fn monitor_once(inner: &Arc<Inner>, name: &str) -> Result<(), String> {
    let Some(snapshot) = inner.monitors.read().get(name).cloned() else {
        return Ok(());
    };
    let result = probe(
        &snapshot.config.master,
        snapshot.config.auth_user.as_deref(),
        snapshot.config.auth_pass.as_deref(),
    )
    .await;
    let now = Instant::now();
    {
        let mut monitors = inner.monitors.write();
        let Some(monitor) = monitors.get_mut(name) else {
            return Ok(());
        };
        record_probe_state(
            &mut monitor.runtime,
            result.is_ok(),
            now,
            monitor.config.down_after_ms,
        );
        if let Ok(info) = &result {
            monitor.runtime.info_refresh = Some(now);
            monitor.runtime.master_run_id = info.master_run_id.clone();
            for (endpoint, offset) in &info.replicas {
                let replica = monitor
                    .runtime
                    .replicas
                    .entry(endpoint.clone())
                    .or_insert_with(|| ReplicaState {
                        endpoint: endpoint.clone(),
                        run_id: endpoint.to_string(),
                        priority: 100,
                        offset: *offset,
                        last_seen: now,
                        reachable: false,
                        master_link_status: String::new(),
                    });
                replica.offset = *offset;
            }
        }
    }
    refresh_replicas(inner, name).await;
    repair_old_masters(inner, name).await;
    send_hellos(inner, name).await;
    let (sdown, forced, quorum, current_epoch, master, peers) = {
        let monitors = inner.monitors.read();
        let monitor = monitors.get(name).expect("monitor exists");
        (
            monitor.runtime.sdown,
            monitor.runtime.forced,
            monitor.config.quorum,
            monitor.runtime.current_epoch,
            monitor.config.master.clone(),
            known_peers(inner, monitor),
        )
    };
    if sdown || forced {
        let mut peer_reports = Vec::with_capacity(peers.len());
        for peer in &peers {
            if let Ok(reply) = sentinel_command(
                peer,
                &[
                    b"SENTINEL",
                    b"IS-MASTER-DOWN-BY-ADDR",
                    master.host.as_bytes(),
                    master.port.to_string().as_bytes(),
                    current_epoch.to_string().as_bytes(),
                    b"",
                ],
            )
            .await
            {
                if let Some(items) = reply_array(&reply) {
                    peer_reports.push(DownReport {
                        sdown: reply_int(items.first()) == Some(1),
                        received_at: Instant::now(),
                    });
                }
            }
        }
        let report_validity = sdown_report_validity(snapshot.config.down_after_ms);
        let odown = forced
            || odown_from_reports(
                sdown,
                &peer_reports,
                quorum,
                Instant::now(),
                report_validity,
            );
        if let Some(monitor) = inner.monitors.write().get_mut(name) {
            monitor.runtime.odown = odown;
        }
        if odown {
            attempt_failover(inner, name).await?;
        }
    }
    Ok(())
}

fn record_probe_state(
    runtime: &mut MonitorRuntime,
    succeeded: bool,
    now: Instant,
    down_after_ms: u64,
) {
    runtime.last_ping = Some(now);
    if succeeded {
        runtime.last_ok_ping = Some(now);
        runtime.down_since = None;
        runtime.sdown = false;
        runtime.odown = false;
    } else {
        if runtime.down_since.is_none() {
            runtime.down_since = Some(now);
        }
        runtime.sdown = runtime
            .down_since
            .is_some_and(|since| now.duration_since(since).as_millis() >= down_after_ms.into());
    }
}

fn odown_from_reports(
    local_sdown: bool,
    peer_reports: &[DownReport],
    quorum: usize,
    now: Instant,
    validity: Duration,
) -> bool {
    let peer_sdown_count = peer_reports
        .iter()
        .filter(|report| {
            report.sdown && now.saturating_duration_since(report.received_at) <= validity
        })
        .count();
    usize::from(local_sdown) + peer_sdown_count >= quorum
}

fn sdown_report_is_fresh(
    sdown: bool,
    last_ping: Option<Instant>,
    now: Instant,
    validity: Duration,
) -> bool {
    sdown
        && last_ping
            .is_some_and(|reported_at| now.saturating_duration_since(reported_at) <= validity)
}

fn sdown_report_validity(down_after_ms: u64) -> Duration {
    Duration::from_millis(down_after_ms.saturating_mul(2))
}

async fn refresh_replicas(inner: &Arc<Inner>, name: &str) {
    let Some(snapshot) = inner.monitors.read().get(name).cloned() else {
        return;
    };
    let endpoints = snapshot
        .runtime
        .replicas
        .keys()
        .filter(|endpoint| **endpoint != snapshot.config.master)
        .cloned()
        .collect::<Vec<_>>();
    for endpoint in endpoints {
        let result = probe(
            &endpoint,
            snapshot.config.auth_user.as_deref(),
            snapshot.config.auth_pass.as_deref(),
        )
        .await;
        let mut monitors = inner.monitors.write();
        let Some(replica) = monitors
            .get_mut(name)
            .and_then(|monitor| monitor.runtime.replicas.get_mut(&endpoint))
        else {
            continue;
        };
        match result {
            Ok(info) => {
                replica.last_seen = Instant::now();
                replica.reachable = true;
                replica.priority = info.replica_priority;
                replica.offset = info.replication_offset;
                replica.master_link_status = info.master_link_status;
                if !info.master_run_id.is_empty() {
                    replica.run_id = info.master_run_id;
                }
            }
            Err(_) => replica.reachable = false,
        }
    }
}

async fn repair_old_masters(inner: &Arc<Inner>, name: &str) {
    let Some(snapshot) = inner.monitors.read().get(name).cloned() else {
        return;
    };
    for old in snapshot.runtime.old_masters {
        if old == snapshot.config.master {
            continue;
        }
        let auth_user = snapshot.config.auth_user.as_deref();
        let auth_pass = snapshot.config.auth_pass.as_deref();
        if let Ok(info) = probe(&old, auth_user, auth_pass).await {
            let follows = info.role == "slave"
                && info.master_host == snapshot.config.master.host
                && info.master_port == snapshot.config.master.port;
            if !follows {
                let _ = redis_command(
                    &old,
                    auth_user,
                    auth_pass,
                    &[
                        b"REPLICAOF",
                        snapshot.config.master.host.as_bytes(),
                        snapshot.config.master.port.to_string().as_bytes(),
                    ],
                )
                .await;
            }
        }
    }
}

async fn send_hellos(inner: &Arc<Inner>, name: &str) {
    let Some(snapshot) = inner.monitors.read().get(name).cloned() else {
        return;
    };
    let peers = known_peers(inner, &snapshot);
    let local = Endpoint::new(inner.announce_ip.clone(), inner.bind.port());
    for peer in peers {
        let _ = sentinel_command(
            &peer,
            &[
                b"SENTINEL",
                b"HELLO",
                local.host.as_bytes(),
                local.port.to_string().as_bytes(),
                inner.run_id.as_bytes(),
                snapshot.runtime.current_epoch.to_string().as_bytes(),
                name.as_bytes(),
                snapshot.config.master.host.as_bytes(),
                snapshot.config.master.port.to_string().as_bytes(),
                snapshot.runtime.config_epoch.to_string().as_bytes(),
            ],
        )
        .await;
    }
}

async fn attempt_failover(inner: &Arc<Inner>, name: &str) -> Result<(), String> {
    let election_delay = failover_election_delay(inner, name);
    if !election_delay.is_zero() {
        tokio::time::sleep(election_delay).await;
    }
    let now = Instant::now();
    let (snapshot, old_master, epoch) = {
        let mut monitors = inner.monitors.write();
        let Some(monitor) = monitors.get_mut(name) else {
            return Ok(());
        };
        let retry_after = Duration::from_millis(
            monitor
                .config
                .failover_timeout_ms
                .saturating_div(4)
                .max(250),
        );
        if monitor
            .runtime
            .last_failover_attempt
            .is_some_and(|last| now.saturating_duration_since(last) < retry_after)
            || (!monitor.runtime.odown && !monitor.runtime.forced)
        {
            return Ok(());
        }
        let epoch = monitor.runtime.current_epoch.saturating_add(1);
        if monitor.runtime.last_vote_epoch >= epoch
            && monitor.runtime.last_vote_run_id != inner.run_id
        {
            return Ok(());
        }
        let old_master = monitor.config.master.clone();
        monitor.runtime.current_epoch = epoch;
        monitor.runtime.last_vote_epoch = epoch;
        monitor.runtime.last_vote_run_id = inner.run_id.clone();
        monitor.runtime.last_failover_attempt = Some(now);
        monitor.runtime.failover_state = "wait_start".into();
        monitor.runtime.forced = false;
        (monitor.clone(), old_master, epoch)
    };
    persist_config(inner).map_err(|error| error.to_string())?;

    let peers = known_peers(inner, &snapshot);
    let known_sentinels = peers.len() + 1;
    let majority = known_sentinels / 2 + 1;
    let mut votes = 1usize;
    for peer in &peers {
        let reply = sentinel_command(
            peer,
            &[
                b"SENTINEL",
                b"IS-MASTER-DOWN-BY-ADDR",
                old_master.host.as_bytes(),
                old_master.port.to_string().as_bytes(),
                epoch.to_string().as_bytes(),
                inner.run_id.as_bytes(),
            ],
        )
        .await;
        if let Ok(reply) = reply {
            if let Some(items) = reply_array(&reply) {
                let voter = reply_string(items.get(1)).unwrap_or_default();
                let vote_epoch = reply_int(items.get(2)).unwrap_or_default().max(0) as u64;
                if voter == inner.run_id && vote_epoch == epoch {
                    votes += 1;
                }
            }
        }
    }
    if votes < majority {
        if let Some(monitor) = inner.monitors.write().get_mut(name) {
            monitor.runtime.failover_state = "no_quorum".into();
        }
        return Ok(());
    }

    let elapsed_down = snapshot
        .runtime
        .down_since
        .map(|since| now.duration_since(since))
        .unwrap_or_default();
    let candidate = select_replica(
        snapshot.runtime.replicas.values(),
        now,
        Duration::from_millis(snapshot.config.down_after_ms),
        elapsed_down,
    )
    .cloned();
    let Some(candidate) = candidate else {
        if let Some(monitor) = inner.monitors.write().get_mut(name) {
            monitor.runtime.failover_state = "no_good_replica".into();
        }
        return Ok(());
    };
    if let Some(monitor) = inner.monitors.write().get_mut(name) {
        monitor.runtime.failover_state = "select_slave".into();
    }
    let auth_user = snapshot.config.auth_user.as_deref();
    let auth_pass = snapshot.config.auth_pass.as_deref();
    redis_command(
        &candidate.endpoint,
        auth_user,
        auth_pass,
        &[b"REPLICAOF", b"NO", b"ONE"],
    )
    .await
    .map_err(|error| format!("promoting {} failed: {error}", candidate.endpoint))?;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(info) = probe(&candidate.endpoint, auth_user, auth_pass).await {
            if info.role == "master" {
                break;
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "promoted replica {} did not report master",
                candidate.endpoint
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    {
        let mut monitors = inner.monitors.write();
        let monitor = monitors.get_mut(name).expect("monitor exists");
        monitor.runtime.old_masters.insert(old_master);
        monitor.config.master = candidate.endpoint.clone();
        monitor.config.config_epoch = epoch;
        monitor.runtime.config_epoch = epoch;
        monitor.runtime.current_epoch = epoch;
        monitor.runtime.sdown = false;
        monitor.runtime.odown = false;
        monitor.runtime.down_since = None;
        monitor.runtime.last_failover = Some(Instant::now());
        monitor.runtime.failover_state = "reconf-slaves".into();
        monitor.runtime.replicas.remove(&candidate.endpoint);
    }
    persist_config(inner).map_err(|error| error.to_string())?;
    let replicas = inner
        .monitors
        .read()
        .get(name)
        .map(|monitor| monitor.runtime.replicas.keys().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    for replica in replicas {
        let _ = redis_command(
            &replica,
            auth_user,
            auth_pass,
            &[
                b"REPLICAOF",
                candidate.endpoint.host.as_bytes(),
                candidate.endpoint.port.to_string().as_bytes(),
            ],
        )
        .await;
    }
    if let Some(monitor) = inner.monitors.write().get_mut(name) {
        monitor.runtime.failover_state = "reconf-done".into();
    }
    info!(
        monitor = name,
        new_master = %candidate.endpoint,
        epoch,
        "sentinel failover completed"
    );
    Ok(())
}

fn failover_election_delay(inner: &Inner, name: &str) -> Duration {
    let Some(monitor) = inner.monitors.read().get(name).cloned() else {
        return Duration::ZERO;
    };
    let local = Endpoint::new(inner.announce_ip.clone(), inner.bind.port());
    let mut sentinels = known_peers(inner, &monitor);
    sentinels.push(local.clone());
    sentinels.sort();
    sentinels.dedup();
    let rank = sentinels
        .iter()
        .position(|sentinel| sentinel == &local)
        .unwrap_or(0);
    let jitter = inner.run_id.bytes().fold(0u64, |value, byte| {
        value.wrapping_mul(33).wrapping_add(byte as u64)
    }) % 100;
    let rank = u64::try_from(rank).unwrap_or(0);
    Duration::from_millis(rank.saturating_mul(250).saturating_add(jitter))
}

fn select_replica<'a>(
    replicas: impl Iterator<Item = &'a ReplicaState>,
    now: Instant,
    down_after: Duration,
    elapsed_down: Duration,
) -> Option<&'a ReplicaState> {
    let tolerance = down_after.saturating_mul(10).saturating_add(elapsed_down);
    replicas
        .filter(|replica| {
            replica.priority > 0
                && (replica.reachable || now.duration_since(replica.last_seen) <= tolerance)
        })
        .min_by(|a, b| {
            b.reachable
                .cmp(&a.reachable)
                .then_with(|| a.priority.cmp(&b.priority))
                .then_with(|| b.offset.cmp(&a.offset))
                .then_with(|| a.run_id.cmp(&b.run_id))
        })
}

async fn probe(
    endpoint: &Endpoint,
    auth_user: Option<&str>,
    auth_pass: Option<&str>,
) -> Result<NodeInfo, String> {
    let ping = redis_command(endpoint, auth_user, auth_pass, &[b"PING"]).await?;
    if !matches!(ping, Reply::Simple(ref value) if value == "PONG") {
        return Err(format!("{endpoint} did not return PONG"));
    }
    let info = redis_command(endpoint, auth_user, auth_pass, &[b"INFO", b"replication"]).await?;
    match info {
        Reply::Bulk(Some(text)) => Ok(NodeInfo::from_info(&text)),
        other => Err(format!("{endpoint} returned invalid INFO: {other:?}")),
    }
}

async fn redis_command(
    endpoint: &Endpoint,
    auth_user: Option<&str>,
    auth_pass: Option<&str>,
    args: &[&[u8]],
) -> Result<Reply, String> {
    let address = (endpoint.host.as_str(), endpoint.port);
    let mut stream = timeout(CONNECT_TIMEOUT, TcpStream::connect(address))
        .await
        .map_err(|_| format!("connection to {endpoint} timed out"))?
        .map_err(|error| format!("connection to {endpoint} failed: {error}"))?;
    if let Some(password) = auth_pass {
        let auth = if let Some(username) = auth_user {
            vec![b"AUTH".as_slice(), username.as_bytes(), password.as_bytes()]
        } else {
            vec![b"AUTH".as_slice(), password.as_bytes()]
        };
        let reply = command_on_stream(&mut stream, &auth).await?;
        if !matches!(reply, Reply::Simple(ref value) if value == "OK") {
            return Err(format!("authentication to {endpoint} failed"));
        }
    }
    command_on_stream(&mut stream, args).await
}

async fn sentinel_command(endpoint: &Endpoint, args: &[&[u8]]) -> Result<Reply, String> {
    redis_command(endpoint, None, None, args).await
}

async fn command_on_stream(stream: &mut TcpStream, args: &[&[u8]]) -> Result<Reply, String> {
    let mut request = BytesMut::new();
    resp::encode_command(&mut request, args);
    timeout(COMMAND_TIMEOUT, stream.write_all(&request))
        .await
        .map_err(|_| "sentinel command write timed out".to_string())?
        .map_err(|error| error.to_string())?;
    let mut buffer = BytesMut::new();
    loop {
        if let Some(reply) = resp::parse_reply(&mut buffer).map_err(|error| error.to_string())? {
            return Ok(reply);
        }
        let count = timeout(COMMAND_TIMEOUT, stream.read_buf(&mut buffer))
            .await
            .map_err(|_| "sentinel command read timed out".to_string())?
            .map_err(|error| error.to_string())?;
        if count == 0 {
            return Err("sentinel peer closed the connection".into());
        }
    }
}

fn known_peers(inner: &Inner, monitor: &Monitor) -> Vec<Endpoint> {
    let mut peers = inner.peers.read().keys().cloned().collect::<BTreeSet<_>>();
    peers.extend(monitor.runtime.known_sentinels.keys().cloned());
    peers.retain(|peer| peer.host != inner.announce_ip || peer.port != inner.bind.port());
    peers.into_iter().collect()
}

fn make_run_id() -> String {
    let mut bytes = [0u8; 20];
    if std::fs::File::open("/dev/urandom")
        .and_then(|mut file| std::io::Read::read_exact(&mut file, &mut bytes))
        .is_err()
    {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        bytes[..16].copy_from_slice(&now.to_be_bytes());
        bytes[16..].copy_from_slice(&(std::process::id() as u32).to_be_bytes());
    }
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn persist_config(inner: &Inner) -> io::Result<()> {
    let Some(path) = &inner.config_file else {
        return Ok(());
    };
    let _guard = inner.persist_lock.lock();
    let monitors = inner.monitors.read();
    let mut text = String::new();
    let current_epoch = monitors
        .values()
        .map(|monitor| monitor.runtime.current_epoch)
        .max()
        .unwrap_or(0);
    text.push_str(&format!("sentinel current-epoch {current_epoch}\n"));
    for monitor in monitors.values() {
        text.push_str(&format!(
            "sentinel monitor {} {} {} {}\n",
            monitor.config.name,
            monitor.config.master.host,
            monitor.config.master.port,
            monitor.config.quorum
        ));
        text.push_str(&format!(
            "sentinel down-after-milliseconds {} {}\n",
            monitor.config.name, monitor.config.down_after_ms
        ));
        text.push_str(&format!(
            "sentinel failover-timeout {} {}\n",
            monitor.config.name, monitor.config.failover_timeout_ms
        ));
        text.push_str(&format!(
            "sentinel parallel-syncs {} {}\n",
            monitor.config.name, monitor.config.parallel_syncs
        ));
        if let Some(user) = &monitor.config.auth_user {
            text.push_str(&format!(
                "sentinel auth-user {} {}\n",
                monitor.config.name, user
            ));
        }
        if let Some(password) = &monitor.config.auth_pass {
            text.push_str(&format!(
                "sentinel auth-pass {} {}\n",
                monitor.config.name, password
            ));
        }
        text.push_str(&format!(
            "sentinel config-epoch {} {}\n",
            monitor.config.name, monitor.runtime.config_epoch
        ));
        text.push_str(&format!(
            "sentinel last-vote {} {} {}\n",
            monitor.config.name,
            monitor.runtime.last_vote_epoch,
            if monitor.runtime.last_vote_run_id.is_empty() {
                "-"
            } else {
                &monitor.runtime.last_vote_run_id
            }
        ));
        for replica in &monitor.runtime.replicas {
            text.push_str(&format!(
                "sentinel known-replica {} {} {}\n",
                monitor.config.name, replica.0.host, replica.0.port
            ));
        }
        for (peer, run_id) in &monitor.runtime.known_sentinels {
            text.push_str(&format!(
                "sentinel known-sentinel {} {} {} {}\n",
                monitor.config.name,
                peer.host,
                peer.port,
                if run_id.is_empty() { "-" } else { run_id }
            ));
        }
    }
    if !inner.announce_ip.is_empty() {
        text.push_str(&format!("sentinel announce-ip {}\n", inner.announce_ip));
    }
    let tmp = path.with_extension("tmp");
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&tmp)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    fs::rename(&tmp, path)?;
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        OpenOptions::new().read(true).open(parent)?.sync_all()?;
    }
    Ok(())
}

fn reply_array(reply: &Reply) -> Option<&[Reply]> {
    match reply {
        Reply::Array(Some(items)) => Some(items),
        _ => None,
    }
}

fn reply_int(reply: Option<&Reply>) -> Option<i64> {
    match reply? {
        Reply::Int(value) => Some(*value),
        Reply::Bulk(Some(value)) => std::str::from_utf8(value).ok()?.parse().ok(),
        Reply::Simple(value) => value.parse().ok(),
        _ => None,
    }
}

fn reply_string(reply: Option<&Reply>) -> Option<String> {
    match reply? {
        Reply::Bulk(Some(value)) => Some(String::from_utf8_lossy(value).into_owned()),
        Reply::Simple(value) => Some(value.clone()),
        _ => None,
    }
}

fn monotonic_ms(value: Option<Instant>) -> i64 {
    value
        .map(|instant| {
            Instant::now()
                .saturating_duration_since(instant)
                .as_millis() as i64
        })
        .unwrap_or(-1)
}

fn wall_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn fields(out: &mut BytesMut, values: &[(&str, String)]) {
    resp::array_len(out, values.len() * 2);
    for (name, value) in values {
        resp::bulk(out, name.as_bytes());
        resp::bulk(out, value.as_bytes());
    }
}

async fn handle_client(mut stream: TcpStream, inner: Arc<Inner>, mut stop: watch::Receiver<bool>) {
    let mut buffer = BytesMut::with_capacity(1024);
    let mut output = BytesMut::with_capacity(1024);
    let limits = Limits::default();
    loop {
        tokio::select! {
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow() {
                    return;
                }
            }
            read = stream.read_buf(&mut buffer) => {
                match read {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {}
                }
            }
        }
        while let Some(args) = match resp::parse_command(&mut buffer, &limits) {
            Ok(args) => args,
            Err(_) => return,
        } {
            output.clear();
            let close = dispatch(&inner, &args, &mut output).await;
            if stream.write_all(&output).await.is_err() || close {
                return;
            }
        }
    }
}

async fn dispatch(inner: &Arc<Inner>, args: &[Bytes], out: &mut BytesMut) -> bool {
    let Some(command) = args.first().map(|value| value.to_ascii_uppercase()) else {
        resp::error(out, "ERR empty command");
        return false;
    };
    match command.as_slice() {
        b"PING" => {
            resp::simple(out, "PONG");
            false
        }
        b"INFO" => {
            let mut text = format!(
                "# Sentinel\r\nsentinel_masters:{}\r\n",
                inner.monitors.read().len()
            );
            text.push_str(&format!("run_id:{}\r\n", inner.run_id));
            resp::bulk(out, text.as_bytes());
            false
        }
        b"SENTINEL" => {
            if args.len() < 2 {
                resp::error(out, "ERR wrong number of arguments for 'sentinel' command");
                return false;
            }
            dispatch_sentinel(inner, args, out).await
        }
        b"QUIT" => {
            resp::simple(out, "OK");
            true
        }
        _ => {
            resp::error(
                out,
                &format!(
                    "ERR unknown command '{}'",
                    String::from_utf8_lossy(&command).to_ascii_lowercase()
                ),
            );
            false
        }
    }
}

async fn dispatch_sentinel(inner: &Arc<Inner>, args: &[Bytes], out: &mut BytesMut) -> bool {
    let sub = args[1].to_ascii_uppercase();
    match sub.as_slice() {
        b"GET-MASTER-ADDR-BY-NAME" if args.len() == 3 => {
            if let Some(monitor) = inner
                .monitors
                .read()
                .get(std::str::from_utf8(&args[2]).unwrap_or(""))
            {
                resp::array_len(out, 2);
                resp::bulk(out, monitor.config.master.host.as_bytes());
                resp::bulk(out, monitor.config.master.port.to_string().as_bytes());
            } else {
                resp::null_array(out);
            }
        }
        b"MASTERS" if args.len() == 2 => {
            let monitors = inner.monitors.read().values().cloned().collect::<Vec<_>>();
            resp::array_len(out, monitors.len());
            for monitor in &monitors {
                write_master_fields(out, monitor, inner);
            }
        }
        b"MASTER" if args.len() == 3 => {
            let name = std::str::from_utf8(&args[2]).unwrap_or("");
            if let Some(monitor) = inner.monitors.read().get(name) {
                write_master_fields(out, monitor, inner);
            } else {
                resp::null_array(out);
            }
        }
        b"REPLICAS" | b"SLAVES" if args.len() == 3 => {
            let name = std::str::from_utf8(&args[2]).unwrap_or("");
            if let Some(monitor) = inner.monitors.read().get(name) {
                let replicas = monitor
                    .runtime
                    .replicas
                    .values()
                    .cloned()
                    .collect::<Vec<_>>();
                resp::array_len(out, replicas.len());
                for replica in &replicas {
                    write_replica_fields(out, monitor, replica);
                }
            } else {
                resp::error(out, "ERR No such master with that name");
            }
        }
        b"SENTINELS" if args.len() == 3 => {
            let name = std::str::from_utf8(&args[2]).unwrap_or("");
            if let Some(monitor) = inner.monitors.read().get(name) {
                let peers = known_peers(inner, monitor);
                resp::array_len(out, peers.len());
                for peer in &peers {
                    write_sentinel_fields(out, monitor, peer);
                }
            } else {
                resp::error(out, "ERR No such master with that name");
            }
        }
        b"CKQUORUM" if args.len() == 3 => {
            let name = std::str::from_utf8(&args[2]).unwrap_or("");
            let monitor = { inner.monitors.read().get(name).cloned() };
            if let Some(monitor) = monitor {
                let peers = known_peers(inner, &monitor);
                let mut reachable = 1usize;
                for peer in &peers {
                    if matches!(
                        sentinel_command(peer, &[b"PING"]).await,
                        Ok(Reply::Simple(ref value)) if value == "PONG"
                    ) {
                        reachable += 1;
                    }
                }
                let known = peers.len() + 1;
                let required = monitor.config.quorum.max(known / 2 + 1);
                if reachable >= required {
                    resp::simple(
                        out,
                        &format!(
                            "OK {reachable} usable Sentinels. Quorum and failover authorization can be reached"
                        ),
                    );
                } else {
                    resp::error(
                        out,
                        &format!(
                            "NOGOODQUORUM Not enough good sentinels to reach the majority of votes (needed {required}, usable {reachable})"
                        ),
                    );
                }
            } else {
                resp::error(out, "ERR No such master with that name");
            }
        }
        b"FAILOVER" if args.len() == 3 => {
            let name = std::str::from_utf8(&args[2]).unwrap_or("");
            if let Some(monitor) = inner.monitors.write().get_mut(name) {
                monitor.runtime.forced = true;
                resp::simple(out, "OK");
            } else {
                resp::error(out, "ERR No such master with that name");
            }
        }
        b"RESET" if args.len() == 3 => {
            let pattern = std::str::from_utf8(&args[2]).unwrap_or("");
            let mut count = 0;
            let mut monitors = inner.monitors.write();
            for monitor in monitors.values_mut() {
                if pattern == "*" || pattern == monitor.config.name {
                    monitor.runtime.sdown = false;
                    monitor.runtime.odown = false;
                    monitor.runtime.down_since = None;
                    monitor.runtime.forced = false;
                    monitor.runtime.failover_state.clear();
                    count += 1;
                }
            }
            resp::int(out, count);
        }
        b"SET" if args.len() == 5 => {
            let name = std::str::from_utf8(&args[2]).unwrap_or("");
            let option = args[3].to_ascii_lowercase();
            let value = String::from_utf8_lossy(&args[4]).into_owned();
            let mut monitors = inner.monitors.write();
            if let Some(monitor) = monitors.get_mut(name) {
                let result = match option.as_slice() {
                    b"down-after-milliseconds" => value
                        .parse::<u64>()
                        .ok()
                        .filter(|value| *value > 0)
                        .map(|value| monitor.config.down_after_ms = value),
                    b"failover-timeout" => value
                        .parse::<u64>()
                        .ok()
                        .filter(|value| *value > 0)
                        .map(|value| monitor.config.failover_timeout_ms = value),
                    b"parallel-syncs" => value
                        .parse::<usize>()
                        .ok()
                        .filter(|value| *value > 0)
                        .map(|value| monitor.config.parallel_syncs = value),
                    b"auth-user" => {
                        monitor.config.auth_user = Some(value.clone());
                        Some(())
                    }
                    b"auth-pass" => {
                        monitor.config.auth_pass = Some(value.clone());
                        Some(())
                    }
                    _ => None,
                };
                if result.is_some() {
                    drop(monitors);
                    match persist_config(inner) {
                        Ok(()) => resp::simple(out, "OK"),
                        Err(error) => {
                            resp::error(out, &format!("ERR config rewrite failed: {error}"))
                        }
                    }
                } else {
                    resp::error(out, "ERR Invalid argument");
                }
            } else {
                resp::error(out, "ERR No such master with that name");
            }
        }
        b"MONITOR" if args.len() == 6 => {
            let name = String::from_utf8_lossy(&args[2]).into_owned();
            let host = String::from_utf8_lossy(&args[3]).into_owned();
            let port = std::str::from_utf8(&args[4])
                .ok()
                .and_then(|p| p.parse().ok());
            let quorum = std::str::from_utf8(&args[5])
                .ok()
                .and_then(|q| q.parse().ok());
            match (port, quorum) {
                (Some(port), Some(quorum)) if port > 0 && quorum > 0 => {
                    let config =
                        MonitorConfig::new(name.clone(), Endpoint::new(host, port), quorum);
                    let runtime = initial_runtime(&config, &inner.peers.read());
                    let mut monitors = inner.monitors.write();
                    if let std::collections::btree_map::Entry::Vacant(entry) = monitors.entry(name)
                    {
                        entry.insert(Monitor { config, runtime });
                        drop(monitors);
                        match persist_config(inner) {
                            Ok(()) => resp::simple(out, "OK"),
                            Err(error) => {
                                resp::error(out, &format!("ERR config rewrite failed: {error}"))
                            }
                        }
                    } else {
                        resp::error(out, "ERR such master already exists");
                    }
                }
                _ => resp::error(out, "ERR Invalid master address or quorum"),
            }
        }
        b"REMOVE" if args.len() == 3 => {
            let name = std::str::from_utf8(&args[2]).unwrap_or("");
            if inner.monitors.write().remove(name).is_some() {
                match persist_config(inner) {
                    Ok(()) => resp::simple(out, "OK"),
                    Err(error) => resp::error(out, &format!("ERR config rewrite failed: {error}")),
                }
            } else {
                resp::error(out, "ERR No such master with that name");
            }
        }
        b"IS-MASTER-DOWN-BY-ADDR" if args.len() == 6 => {
            handle_is_master_down(inner, args, out);
        }
        b"HELLO" if args.len() == 10 => {
            handle_hello(inner, args, out);
        }
        _ => resp::error(
            out,
            "ERR Unknown sentinel subcommand or wrong number of arguments",
        ),
    }
    false
}

fn initial_runtime(config: &MonitorConfig, peers: &BTreeMap<Endpoint, String>) -> MonitorRuntime {
    let now = Instant::now();
    let stale = now
        .checked_sub(Duration::from_millis(
            config.down_after_ms.saturating_mul(11),
        ))
        .unwrap_or(now);
    MonitorRuntime {
        config_epoch: config.config_epoch,
        current_epoch: config.config_epoch,
        last_vote_epoch: config.last_vote_epoch,
        last_vote_run_id: config.last_vote_run_id.clone(),
        down_since: None,
        last_ok_ping: None,
        last_ping: None,
        info_refresh: None,
        sdown: false,
        odown: false,
        forced: false,
        failover_state: String::new(),
        last_failover_attempt: None,
        last_failover: None,
        replicas: config
            .known_replicas
            .iter()
            .cloned()
            .map(|endpoint| {
                (
                    endpoint.clone(),
                    ReplicaState {
                        run_id: endpoint.to_string(),
                        endpoint,
                        priority: 100,
                        offset: 0,
                        last_seen: stale,
                        reachable: false,
                        master_link_status: String::new(),
                    },
                )
            })
            .collect(),
        known_sentinels: peers.clone(),
        old_masters: BTreeSet::new(),
        master_run_id: String::new(),
    }
}

fn handle_is_master_down(inner: &Inner, args: &[Bytes], out: &mut BytesMut) {
    let host = String::from_utf8_lossy(&args[2]).into_owned();
    let port = std::str::from_utf8(&args[3])
        .ok()
        .and_then(|value| value.parse::<u16>().ok());
    let epoch = std::str::from_utf8(&args[4])
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    let candidate = String::from_utf8_lossy(&args[5]).into_owned();
    let mut down = false;
    let mut vote_epoch = 0u64;
    let mut vote_run_id = String::new();
    let mut changed = false;
    {
        let mut monitors = inner.monitors.write();
        for monitor in monitors.values_mut() {
            if monitor.config.master.host == host && Some(monitor.config.master.port) == port {
                down = sdown_report_is_fresh(
                    monitor.runtime.sdown,
                    monitor.runtime.last_ping,
                    Instant::now(),
                    sdown_report_validity(monitor.config.down_after_ms),
                );
                vote_epoch = monitor.runtime.last_vote_epoch;
                vote_run_id = monitor.runtime.last_vote_run_id.clone();
                if !candidate.is_empty()
                    && (epoch > monitor.runtime.last_vote_epoch
                        || (epoch == monitor.runtime.last_vote_epoch
                            && (monitor.runtime.last_vote_run_id.is_empty()
                                || monitor.runtime.last_vote_run_id == candidate)))
                {
                    monitor.runtime.current_epoch = monitor.runtime.current_epoch.max(epoch);
                    monitor.runtime.last_vote_epoch = epoch;
                    monitor.runtime.last_vote_run_id = candidate.clone();
                    monitor.runtime.last_failover_attempt = Some(Instant::now());
                    vote_epoch = epoch;
                    vote_run_id = candidate.clone();
                    changed = true;
                }
                break;
            }
        }
    }
    resp::array_len(out, 3);
    resp::int(out, i64::from(down));
    resp::bulk(out, vote_run_id.as_bytes());
    resp::int(out, vote_epoch as i64);
    if changed {
        let _ = persist_config(inner);
    }
}

fn handle_hello(inner: &Inner, args: &[Bytes], out: &mut BytesMut) {
    let host = String::from_utf8_lossy(&args[2]).into_owned();
    let port = std::str::from_utf8(&args[3])
        .ok()
        .and_then(|value| value.parse::<u16>().ok());
    let run_id = String::from_utf8_lossy(&args[4]).into_owned();
    let current_epoch = std::str::from_utf8(&args[5])
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    let name = String::from_utf8_lossy(&args[6]).into_owned();
    let master_host = String::from_utf8_lossy(&args[7]).into_owned();
    let master_port = std::str::from_utf8(&args[8])
        .ok()
        .and_then(|value| value.parse::<u16>().ok());
    let config_epoch = std::str::from_utf8(&args[9])
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    let mut changed = false;
    if let Some(port) = port {
        let peer = Endpoint::new(host, port);
        let previous = inner.peers.write().insert(peer.clone(), run_id.clone());
        if previous.as_deref() != Some(run_id.as_str()) {
            changed = true;
        }
        if let Some(monitor) = inner.monitors.write().get_mut(&name) {
            let previous = monitor.runtime.known_sentinels.insert(peer, run_id.clone());
            if previous.as_deref() != Some(run_id.as_str()) {
                changed = true;
            }
            if current_epoch > monitor.runtime.current_epoch {
                changed = true;
            }
            monitor.runtime.current_epoch = monitor.runtime.current_epoch.max(current_epoch);
            if config_epoch > monitor.runtime.config_epoch {
                monitor
                    .runtime
                    .old_masters
                    .insert(monitor.config.master.clone());
                if let Some(master_port) = master_port {
                    monitor.config.master = Endpoint::new(master_host, master_port);
                    monitor.runtime.config_epoch = config_epoch;
                    monitor.config.config_epoch = config_epoch;
                    monitor.runtime.sdown = false;
                    monitor.runtime.odown = false;
                    monitor.runtime.down_since = None;
                    changed = true;
                }
            }
        }
    }
    resp::simple(out, "OK");
    if changed {
        let _ = persist_config(inner);
    }
}

fn flags(monitor: &Monitor) -> String {
    let mut values = vec!["master"];
    if monitor.runtime.sdown {
        values.push("s_down");
    }
    if monitor.runtime.odown {
        values.push("o_down");
    }
    if !monitor.runtime.failover_state.is_empty() && monitor.runtime.failover_state != "reconf-done"
    {
        values.push("failover_in_progress");
    }
    values.join(",")
}

fn write_master_fields(out: &mut BytesMut, monitor: &Monitor, inner: &Inner) {
    let peers = known_peers(inner, monitor);
    let values = vec![
        ("name", monitor.config.name.clone()),
        ("ip", monitor.config.master.host.clone()),
        ("port", monitor.config.master.port.to_string()),
        ("runid", monitor.runtime.master_run_id.clone()),
        ("flags", flags(monitor)),
        ("pending-commands", "0".into()),
        (
            "last-ok-ping-reply",
            monotonic_ms(monitor.runtime.last_ok_ping)
                .max(0)
                .to_string(),
        ),
        (
            "last-ping-reply",
            monotonic_ms(monitor.runtime.last_ping).max(0).to_string(),
        ),
        (
            "down-after-milliseconds",
            monitor.config.down_after_ms.to_string(),
        ),
        (
            "info-refresh",
            monotonic_ms(monitor.runtime.info_refresh)
                .max(0)
                .to_string(),
        ),
        ("role-reported", "master".into()),
        ("role-reported-time", wall_ms().to_string()),
        ("config-epoch", monitor.runtime.config_epoch.to_string()),
        ("num-slaves", monitor.runtime.replicas.len().to_string()),
        ("num-other-sentinels", peers.len().to_string()),
        ("quorum", monitor.config.quorum.to_string()),
        (
            "failover-timeout",
            monitor.config.failover_timeout_ms.to_string(),
        ),
        ("parallel-syncs", monitor.config.parallel_syncs.to_string()),
    ];
    fields(out, &values);
}

fn write_replica_fields(out: &mut BytesMut, monitor: &Monitor, replica: &ReplicaState) {
    let state = if replica.reachable { "slave" } else { "s_down" };
    let values = vec![
        ("name", replica.endpoint.to_string()),
        ("ip", replica.endpoint.host.clone()),
        ("port", replica.endpoint.port.to_string()),
        ("runid", replica.run_id.clone()),
        ("flags", state.into()),
        ("pending-commands", "0".into()),
        (
            "last-ok-ping-reply",
            monotonic_ms(Some(replica.last_seen)).max(0).to_string(),
        ),
        ("last-ping-reply", "0".into()),
        (
            "down-after-milliseconds",
            monitor.config.down_after_ms.to_string(),
        ),
        (
            "info-refresh",
            monotonic_ms(Some(replica.last_seen)).max(0).to_string(),
        ),
        ("role-reported", "slave".into()),
        ("role-reported-time", wall_ms().to_string()),
        ("master-link-down-time", "0".into()),
        ("master-link-status", replica.master_link_status.clone()),
        ("master-link-up-time", "0".into()),
        ("slave-priority", replica.priority.to_string()),
        ("slave-repl-offset", replica.offset.to_string()),
    ];
    fields(out, &values);
}

fn write_sentinel_fields(out: &mut BytesMut, monitor: &Monitor, peer: &Endpoint) {
    let run_id = monitor
        .runtime
        .known_sentinels
        .get(peer)
        .cloned()
        .unwrap_or_default();
    let values = vec![
        ("name", peer.to_string()),
        ("ip", peer.host.clone()),
        ("port", peer.port.to_string()),
        ("runid", run_id),
        ("flags", "sentinel".into()),
        ("pending-commands", "0".into()),
        ("last-ok-ping-reply", "0".into()),
        ("last-ping-reply", "0".into()),
        (
            "down-after-milliseconds",
            monitor.config.down_after_ms.to_string(),
        ),
    ];
    fields(out, &values);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replica(
        endpoint: &str,
        run_id: &str,
        priority: i64,
        offset: i64,
        last_seen: Instant,
        reachable: bool,
    ) -> ReplicaState {
        ReplicaState {
            endpoint: endpoint.parse().unwrap(),
            run_id: run_id.into(),
            priority,
            offset,
            last_seen,
            reachable,
            master_link_status: "up".into(),
        }
    }

    #[test]
    fn replica_selection_uses_priority_offset_and_run_id() {
        let now = Instant::now();
        let replicas = [
            replica("127.0.0.1:7001", "z", 10, 1000, now, true),
            replica("127.0.0.1:7002", "b", 5, 900, now, true),
            replica("127.0.0.1:7003", "c", 5, 1100, now, true),
            replica("127.0.0.1:7004", "a", 5, 1100, now, true),
            replica("127.0.0.1:7005", "0-priority", 0, 5000, now, true),
            replica(
                "127.0.0.1:7006",
                "stale",
                1,
                9000,
                now - Duration::from_secs(20),
                false,
            ),
        ];
        let selected =
            select_replica(replicas.iter(), now, Duration::from_secs(1), Duration::ZERO).unwrap();
        assert_eq!(selected.run_id, "a");
    }

    #[test]
    fn replica_selection_prefers_reachable_over_recently_unreachable() {
        let now = Instant::now();
        let replicas = [
            replica(
                "127.0.0.1:7001",
                "127.0.0.1:7001",
                100,
                0,
                now - Duration::from_millis(263),
                false,
            ),
            replica("127.0.0.1:7002", "b", 100, 0, now, true),
        ];
        let selected = select_replica(
            replicas.iter(),
            now,
            Duration::from_millis(500),
            Duration::ZERO,
        )
        .unwrap();
        assert_eq!(selected.endpoint, "127.0.0.1:7002".parse().unwrap());
    }

    #[test]
    fn odown_requires_quorum_of_fresh_reports_and_recovery_clears_sdown() {
        let now = Instant::now();
        let validity = Duration::from_secs(1);
        assert!(!odown_from_reports(true, &[], 2, now, validity));
        assert!(odown_from_reports(
            true,
            &[DownReport {
                sdown: true,
                received_at: now,
            }],
            2,
            now,
            validity
        ));
        assert!(!odown_from_reports(
            true,
            &[DownReport {
                sdown: true,
                received_at: now - Duration::from_secs(2),
            }],
            2,
            now,
            validity
        ));
        assert!(!sdown_report_is_fresh(
            true,
            Some(now - Duration::from_secs(2)),
            now,
            validity
        ));

        let mut config = MonitorConfig::new("mymaster", Endpoint::new("127.0.0.1", 6379), 2);
        config.down_after_ms = 500;
        let mut runtime = initial_runtime(&config, &BTreeMap::new());
        runtime.down_since = Some(now - Duration::from_secs(2));
        runtime.sdown = true;
        runtime.odown = true;
        record_probe_state(&mut runtime, true, now, config.down_after_ms);
        assert!(!runtime.sdown);
        assert!(!runtime.odown);
        assert_eq!(runtime.down_since, None);

        let mut stale_runtime = initial_runtime(&config, &BTreeMap::new());
        stale_runtime.sdown = true;
        stale_runtime.last_ping = Some(now - Duration::from_secs(2));
        let inner = Inner {
            bind: "127.0.0.1:26379".parse().unwrap(),
            announce_ip: "127.0.0.1".into(),
            run_id: "local-sentinel".into(),
            config_file: None,
            monitors: RwLock::new(BTreeMap::from([(
                config.name.clone(),
                Monitor {
                    config,
                    runtime: stale_runtime,
                },
            )])),
            peers: RwLock::new(BTreeMap::new()),
            persist_lock: Mutex::new(()),
        };
        let args = [
            Bytes::from_static(b"SENTINEL"),
            Bytes::from_static(b"IS-MASTER-DOWN-BY-ADDR"),
            Bytes::from_static(b"127.0.0.1"),
            Bytes::from_static(b"6379"),
            Bytes::from_static(b"0"),
            Bytes::new(),
        ];
        let mut out = BytesMut::new();
        handle_is_master_down(&inner, &args, &mut out);
        let reply = resp::parse_reply(&mut out).unwrap().unwrap();
        assert_eq!(
            reply_array(&reply).and_then(|items| reply_int(items.first())),
            Some(0)
        );
    }

    #[test]
    fn sentinel_votes_are_first_come_per_epoch() {
        let monitor_config = MonitorConfig::new("mymaster", Endpoint::new("127.0.0.1", 6379), 2);
        let monitor = Monitor {
            runtime: initial_runtime(&monitor_config, &BTreeMap::new()),
            config: monitor_config,
        };
        let inner = Inner {
            bind: "127.0.0.1:26379".parse().unwrap(),
            announce_ip: "127.0.0.1".into(),
            run_id: "local-sentinel".into(),
            config_file: None,
            monitors: RwLock::new(BTreeMap::from([("mymaster".into(), monitor)])),
            peers: RwLock::new(BTreeMap::new()),
            persist_lock: Mutex::new(()),
        };
        let vote = |epoch: &str, candidate: &str| {
            let args = [
                Bytes::from_static(b"SENTINEL"),
                Bytes::from_static(b"IS-MASTER-DOWN-BY-ADDR"),
                Bytes::from_static(b"127.0.0.1"),
                Bytes::from_static(b"6379"),
                Bytes::copy_from_slice(epoch.as_bytes()),
                Bytes::copy_from_slice(candidate.as_bytes()),
            ];
            handle_is_master_down(&inner, &args, &mut BytesMut::new());
            let monitors = inner.monitors.read();
            let monitor = monitors.get("mymaster").unwrap();
            (
                monitor.runtime.last_vote_epoch,
                monitor.runtime.last_vote_run_id.clone(),
            )
        };

        assert_eq!(vote("1", "first"), (1, "first".into()));
        assert_eq!(vote("1", "second"), (1, "first".into()));
        assert_eq!(vote("2", "second"), (2, "second".into()));
    }

    #[test]
    fn config_rewrite_preserves_epochs_and_discovered_nodes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sentinel.conf");
        let peer = Endpoint::new("127.0.0.1", 26380);
        let replica = Endpoint::new("127.0.0.1", 6380);
        let mut config = MonitorConfig::new("mymaster", Endpoint::new("127.0.0.1", 6379), 2);
        config.config_epoch = 8;
        config.last_vote_epoch = 9;
        config.last_vote_run_id = "voted-for".into();
        config.known_replicas.push(replica.clone());
        let peers = BTreeMap::from([(peer.clone(), "peer-run-id".into())]);
        let mut runtime = initial_runtime(&config, &peers);
        runtime.current_epoch = 10;
        let inner = Inner {
            bind: "127.0.0.1:26379".parse().unwrap(),
            announce_ip: "127.0.0.1".into(),
            run_id: "local-sentinel".into(),
            config_file: Some(path.clone()),
            monitors: RwLock::new(BTreeMap::from([(
                config.name.clone(),
                Monitor { config, runtime },
            )])),
            peers: RwLock::new(peers),
            persist_lock: Mutex::new(()),
        };

        persist_config(&inner).unwrap();
        let restored = SentinelConfig::load(&path).unwrap();
        let monitor = &restored.monitors[0];
        assert_eq!(restored.current_epoch, 10);
        assert_eq!(monitor.config_epoch, 8);
        assert_eq!(monitor.last_vote_epoch, 9);
        assert_eq!(monitor.last_vote_run_id, "voted-for");
        assert_eq!(monitor.known_replicas, vec![replica]);
        assert_eq!(restored.peers, vec![peer.clone()]);
        assert_eq!(restored.peer_run_ids[&peer], "peer-run-id");
    }
}
