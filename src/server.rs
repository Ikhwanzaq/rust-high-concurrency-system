//! Accept loop, per-connection pipelining, limits and graceful shutdown.
//!
//! Each connection is one task that alternates between two phases:
//!
//! 1. **execute**: parse and run every complete command already buffered,
//!    appending replies to one output buffer (flushed early past
//!    `output_flush` bytes);
//! 2. **io**: write the replies with one `write_all`, then read more input.
//!
//! The task never reads while it has unwritten replies, so a client that stops
//! reading stalls only its own task and TCP flow control pushes back on it;
//! server memory per connection stays bounded by `max_query_buffer` plus one
//! batch of output. Shutdown is checked only between phases, so every command
//! that was executed has had its reply written.
//!
//! With persistence a third step sits between the two: after executing, the
//! task waits until the AOF has caught up with the batch's journal records
//! (fsynced under `appendfsync always`) before it writes the replies.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::{debug, info, warn};

use crate::acl::{Acl, AclConfig};
use crate::cluster::ClusterState;
use crate::cmd::{
    execute, execute_blocking, execute_script_offloaded, is_blocking_command, ConnectionState, Ctx,
    Outcome, Tally,
};
use crate::introspection::{Introspection, PauseMode};
use crate::journal::{self, Journal};
use crate::metrics::Metrics;
use crate::persist::{PersistConfig, Persistence};
use crate::pubsub::{PubSub, Session};
use crate::replication::{self, ReplConfig, Replication};
use crate::resp::{self, Limits};
use crate::store::{Eviction, Store};

#[derive(Debug, Clone)]
pub struct Config {
    pub addr: SocketAddr,
    pub metrics_addr: Option<SocketAddr>,
    pub shards: usize,
    pub maxmemory: usize,
    pub eviction: Eviction,
    pub tracking_table_max_keys: usize,
    pub max_clients: usize,
    pub limits: Limits,
    /// Unparsed input allowed per connection before it is closed.
    pub max_query_buffer: usize,
    /// Output bytes buffered before replies are flushed mid-batch.
    pub output_flush: usize,
    pub idle_timeout: Option<Duration>,
    pub write_timeout: Duration,
    /// How long shutdown waits for connections before aborting them.
    pub shutdown_grace: Duration,
    pub sweep_interval: Duration,
    /// Max keys the active expiry sweep removes per shard per tick.
    pub sweep_budget: usize,
    /// Maximum queued Pub/Sub messages per subscribed connection.
    pub pubsub_buffer: usize,
    pub notify_keyspace_events: String,
    /// Data directory and durability policy; `None` keeps everything in memory.
    pub persist: Option<PersistConfig>,
    pub repl: ReplConfig,
    pub cluster_enabled: bool,
    pub acl: AclConfig,
    pub lua_time_limit: Duration,
    pub lua_maxmemory: usize,
    pub lua_threads: usize,
}

impl Default for Config {
    fn default() -> Self {
        let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
        let runtime_workers = std::thread::available_parallelism()
            .map_or(1, |n| n.get())
            .max(2);
        Config {
            addr: ([127, 0, 0, 1], 6379).into(),
            metrics_addr: None,
            shards: (cores * 16).next_power_of_two(),
            maxmemory: 0,
            eviction: Eviction::NoEviction,
            tracking_table_max_keys: 1_000_000,
            max_clients: 10_000,
            limits: Limits::default(),
            max_query_buffer: 64 << 20,
            output_flush: 64 << 10,
            idle_timeout: None,
            write_timeout: Duration::from_secs(30),
            shutdown_grace: Duration::from_secs(5),
            sweep_interval: Duration::from_millis(100),
            sweep_budget: 256,
            pubsub_buffer: 1024,
            notify_keyspace_events: String::new(),
            persist: None,
            repl: ReplConfig::default(),
            cluster_enabled: false,
            acl: AclConfig::default(),
            lua_time_limit: Duration::from_millis(5000),
            lua_maxmemory: 64 << 20,
            lua_threads: runtime_workers.saturating_mul(2),
        }
    }
}

pub struct Shared {
    pub store: Store,
    pub metrics: Metrics,
    pub journal: Arc<Journal>,
    pub persist: Option<Persistence>,
    pub repl: Replication,
    pub cluster: Option<Arc<ClusterState>>,
    pub pubsub: PubSub,
    pub acl: Acl,
    pub lua_threads: usize,
}

pub struct Server {
    listener: TcpListener,
    metrics_listener: Option<TcpListener>,
    shared: Arc<Shared>,
    cfg: Arc<Config>,
}

impl Server {
    pub async fn bind(cfg: Config) -> io::Result<Server> {
        if cfg.pubsub_buffer == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "pubsub buffer must be nonzero",
            ));
        }
        // std's default backlog of 128 overflows when a few hundred clients
        // connect at once; each dropped SYN costs that client a 1 s retry.
        let sock = match cfg.addr {
            SocketAddr::V4(_) => TcpSocket::new_v4()?,
            SocketAddr::V6(_) => TcpSocket::new_v6()?,
        };
        sock.set_reuseaddr(true)?;
        sock.bind(cfg.addr)?;
        let listener = sock.listen(4096)?;
        let bound_addr = listener.local_addr()?;
        let metrics_listener = match cfg.metrics_addr {
            Some(a) => Some(TcpListener::bind(a).await?),
            None => None,
        };
        let cluster = if cfg.cluster_enabled {
            let persist = cfg.persist.as_ref().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cluster mode requires --dir for persistent nodes.json",
                )
            })?;
            Some(ClusterState::open(
                &persist.dir,
                bound_addr.ip().to_string(),
                bound_addr.port(),
            )?)
        } else {
            None
        };
        let journal = Arc::new(Journal::new());
        let mut store = Store::with_journal_and_tracking_limit(
            cfg.shards,
            journal.clone(),
            cfg.maxmemory,
            cfg.eviction,
            cfg.tracking_table_max_keys,
        );
        let notify_flags =
            crate::notify::KeyspaceEvents::parse_flags(cfg.notify_keyspace_events.as_bytes())
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        store.keyspace_events().set_flags(notify_flags);
        if cluster.is_some() {
            store.enable_cluster_index();
        }
        let metrics = Metrics::default();
        metrics.introspection.configure(
            bound_addr.port(),
            cfg.addr.ip().to_string(),
            cluster.is_some(),
            cfg.max_clients,
            cfg.idle_timeout,
        );
        // Recovery finishes before the first connection is accepted; clients
        // that connect meanwhile wait in the listen backlog.
        let (store, persist) = match cfg.persist.clone() {
            Some(p) => {
                let (j, stats) = (journal.clone(), metrics.persist.clone());
                tokio::task::spawn_blocking(move || {
                    Persistence::open(p, &store, j, stats).map(|p| (store, Some(p)))
                })
                .await
                .map_err(io::Error::other)??
            }
            None => (store, None),
        };
        if cfg.maxmemory > 0 {
            let used = store.used_memory();
            if used > cfg.maxmemory {
                warn!(
                    used_memory = used,
                    maxmemory = cfg.maxmemory,
                    "recovered keyspace exceeds maxmemory; the configured policy will apply on the next write"
                );
            }
        }
        let mut repl_config = cfg.repl.clone();
        if repl_config.replica_announce_port.is_none() {
            repl_config.replica_announce_port = Some(bound_addr.port());
        }
        let repl = Replication::new(repl_config, &store, metrics.repl.clone());
        let pubsub = PubSub::new(cfg.pubsub_buffer);
        store.keyspace_events().attach_pubsub(pubsub.clone());
        let acl = Acl::new(cfg.acl.clone())?;
        let shared = Arc::new(Shared {
            repl,
            store,
            metrics,
            journal,
            persist,
            cluster,
            pubsub,
            acl,
            lua_threads: cfg.lua_threads,
        });
        Ok(Server {
            listener,
            metrics_listener,
            shared,
            cfg: Arc::new(cfg),
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_listener
            .as_ref()
            .and_then(|l| l.local_addr().ok())
    }

    pub fn shared(&self) -> Arc<Shared> {
        self.shared.clone()
    }

    /// Serves until `shutdown` resolves, then stops accepting, lets every
    /// connection finish its current batch and close, and returns. Connections
    /// still busy after `shutdown_grace` are aborted.
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> io::Result<()> {
        let Server {
            listener,
            metrics_listener,
            shared,
            cfg,
        } = self;
        let (stop_tx, stop_rx) = watch::channel(false);
        let mut conns = JoinSet::new();
        let mut background = JoinSet::new();
        background.spawn(sweeper(shared.clone(), cfg.clone(), stop_rx.clone()));
        if shared.persist.is_some() {
            background.spawn(persister(shared.clone(), stop_rx.clone()));
        }
        background.spawn(replication::follower(
            shared.clone(),
            cfg.limits,
            stop_rx.clone(),
        ));
        if let Some(l) = metrics_listener {
            background.spawn(serve_metrics(l, shared.clone(), stop_rx.clone()));
        }
        info!(addr = %listener.local_addr()?, shards = shared.store.shard_count(), "listening");

        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                Some(_) = conns.join_next(), if !conns.is_empty() => {}
                accepted = listener.accept() => match accepted {
                    Ok((sock, peer)) => {
                        let max_clients = shared.metrics.introspection.max_clients.load(Relaxed) as u64;
                        let mut active = shared.metrics.connections_active.load(Relaxed);
                        let reserved = loop {
                            if active >= max_clients {
                                break false;
                            }
                            match shared.metrics.connections_active.compare_exchange_weak(
                                active,
                                active + 1,
                                Relaxed,
                                Relaxed,
                            ) {
                                Ok(_) => break true,
                                Err(observed) => active = observed,
                            }
                        };
                        if reserved {
                            shared.metrics.connections_total.fetch_add(1, Relaxed);
                            let (sh, cfg, stop) = (shared.clone(), cfg.clone(), stop_rx.clone());
                            let active = Gauge(sh.clone());
                            conns.spawn(async move {
                                connection(sock, sh, &cfg, stop, active).await;
                            });
                        } else {
                            shared.metrics.connections_rejected.fetch_add(1, Relaxed);
                            debug!(%peer, "max clients reached");
                            tokio::spawn(reject(sock));
                        }
                    }
                    Err(e) => {
                        // EMFILE and friends: back off instead of spinning.
                        warn!(error = %e, "accept failed");
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                },
            }
        }

        drop(listener);
        let open = conns.len();
        info!(open, "shutting down");
        let _ = stop_tx.send(true);
        let drained = timeout(cfg.shutdown_grace, async {
            while conns.join_next().await.is_some() {}
        })
        .await;
        if drained.is_err() {
            warn!(
                remaining = conns.len(),
                "grace period over, aborting connections"
            );
            conns.shutdown().await;
        }
        while background.join_next().await.is_some() {}
        // Nothing writes any more: flush and fsync what is buffered.
        let sh = shared.clone();
        tokio::task::spawn_blocking(move || match &sh.persist {
            Some(p) => p.shutdown(&sh.store),
            None => Ok(()),
        })
        .await
        .map_err(io::Error::other)??;
        info!("shutdown complete");
        Ok(())
    }
}

async fn reject(mut sock: TcpStream) {
    let _ = timeout(
        Duration::from_secs(1),
        sock.write_all(b"-ERR max number of clients reached\r\n"),
    )
    .await;
}

struct Gauge(Arc<Shared>);

impl Drop for Gauge {
    fn drop(&mut self) {
        self.0.metrics.connections_active.fetch_sub(1, Relaxed);
    }
}

struct ClientRegistration {
    introspection: Arc<Introspection>,
    id: u64,
}

impl Drop for ClientRegistration {
    fn drop(&mut self) {
        self.introspection.unregister_client(self.id);
    }
}

#[cfg(unix)]
fn socket_fd(sock: &TcpStream) -> i64 {
    use std::os::fd::AsRawFd;
    sock.as_raw_fd() as i64
}

#[cfg(not(unix))]
fn socket_fd(_: &TcpStream) -> i64 {
    -1
}

const SCRIPT_BUSY_RESPONSE: &str =
    "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.";

async fn connection(
    mut sock: TcpStream,
    sh: Arc<Shared>,
    cfg: &Config,
    mut stop: watch::Receiver<bool>,
    _active: Gauge,
) {
    let shared = sh.clone();
    let sh = &*sh;
    let _ = sock.set_nodelay(true);
    let m = &sh.metrics;
    let mut rbuf = BytesMut::with_capacity(16 << 10);
    let mut wbuf = BytesMut::with_capacity(16 << 10);
    let mut commit = sh.persist.as_ref().map(|p| p.commit());
    let mut client = ConnectionState::new(&sh.store, &sh.acl);
    let peer = sock
        .peer_addr()
        .map(|addr| addr.to_string())
        .unwrap_or_else(|_| "unknown:0".to_owned());
    let local = sock
        .local_addr()
        .map(|addr| addr.to_string())
        .unwrap_or_else(|_| "unknown:0".to_owned());
    let entry =
        m.introspection
            .register_client(client.client_id(), peer.clone(), local, socket_fd(&sock));
    client.attach_client_entry(entry);
    let _registration = ClientRegistration {
        introspection: m.introspection.clone(),
        id: client.client_id(),
    };
    let mut kill = client
        .kill_receiver()
        .expect("registered client has kill handle");
    if *kill.borrow() {
        return;
    }
    let mut pubsub_session = sh.pubsub.session_with_id(client.client_id());
    let (mut tracking_pushes, mut tracking_disconnect) = client.take_tracking_receivers();
    let client_info = format!("addr={peer}");
    client.set_acl_client_info(client_info);
    let mut acl_changes = sh.acl.subscribe();

    loop {
        let mut cx = Ctx {
            store: &sh.store,
            metrics: m,
            now: Instant::now(),
            persist: sh.persist.as_ref(),
            repl: &sh.repl,
            journal: &sh.journal,
            cluster: sh.cluster.as_deref(),
            pubsub: &sh.pubsub,
            session: &mut pubsub_session,
            lua_time_limit: cfg.lua_time_limit,
            lua_maxmemory: cfg.lua_maxmemory,
        };
        // `WAIT` and `PSYNC` end the batch: both need the connection itself.
        let mut wait = None;
        let mut psync = None;
        let mut tally = Tally::default();
        let (mut close, mut more, mut enter_pubsub) = (false, false, false);
        loop {
            if *kill.borrow() {
                close = true;
                break;
            }
            match resp::parse_command(&mut rbuf, &cfg.limits) {
                Ok(Some(args)) if args.is_empty() => {}
                Ok(Some(args)) if args[0].eq_ignore_ascii_case(b"WAIT") && !client.in_multi() => {
                    if !command_gate(
                        &sh.metrics.introspection,
                        &args,
                        &client,
                        &mut stop,
                        &mut kill,
                    )
                    .await
                    {
                        close = true;
                        break;
                    }
                    tally.commands += 1;
                    if let Err(error) = crate::cmd::authorize_acl(&args, &mut client, "toplevel") {
                        tally.errors += 1;
                        resp::error(&mut wbuf, &error);
                        continue;
                    }
                    match wait_args(&args) {
                        Ok(w) => {
                            wait = Some(w);
                            more = true;
                        }
                        Err(e) => {
                            tally.errors += 1;
                            resp::error(&mut wbuf, e);
                            continue;
                        }
                    }
                    break;
                }
                Ok(Some(args)) if args[0].eq_ignore_ascii_case(b"PSYNC") && !client.in_multi() => {
                    tally.commands += 1;
                    if let Err(error) = crate::cmd::authorize_acl(&args, &mut client, "toplevel") {
                        tally.errors += 1;
                        resp::error(&mut wbuf, &error);
                        continue;
                    }
                    client.set_client_role_flag(Some('S'));
                    psync = Some(args);
                    break;
                }
                Ok(Some(args)) if is_blocking_command(&args) && !client.in_multi() => {
                    if !command_gate(
                        &sh.metrics.introspection,
                        &args,
                        &client,
                        &mut stop,
                        &mut kill,
                    )
                    .await
                    {
                        close = true;
                        break;
                    }
                    let plan = crate::cmd::script_wait_plan(&args, &client);
                    if sh.store.script_plan_is_busy(&plan) {
                        let result = tokio::select! {
                            _ = stop.changed() => None,
                            _ = kill.changed() => None,
                            result = sh.store.wait_for_script_plan(plan, || {
                                crate::cmd::authorize_before_script_wait(
                                    &args,
                                    &mut client,
                                    "toplevel",
                                )
                            }) => Some(result),
                        };
                        let Some(result) = result else {
                            close = true;
                            break;
                        };
                        match result {
                            Err(crate::store::ScriptWaitError::Busy) => {
                                tally.commands += 1;
                                tally.errors += 1;
                                resp::error(&mut wbuf, SCRIPT_BUSY_RESPONSE);
                                more = true;
                                break;
                            }
                            Err(crate::store::ScriptWaitError::PreflightFailed) | Ok(()) => {}
                        }
                    }
                    loop {
                        let event = {
                            let mut writer =
                                resp::ProtocolWriter::new(&mut wbuf, client.protocol());
                            if args[0].eq_ignore_ascii_case(b"MIGRATE") {
                                tokio::select! {
                                    _ = stop.changed() => 0,
                                    _ = kill.changed() => 0,
                                    _ = execute_blocking(&args, &cx, &mut writer, &mut tally, &mut client) => 2,
                                }
                            } else {
                                tokio::select! {
                                    _ = stop.changed() => 0,
                                    _ = kill.changed() => 0,
                                    _ = acl_changes.changed() => 1,
                                    _ = execute_blocking(&args, &cx, &mut writer, &mut tally, &mut client) => 2,
                                }
                            }
                        };
                        match event {
                            0 => {
                                close = true;
                                break;
                            }
                            1 => {
                                acl_changes.borrow_and_update();
                                if let Err(error) =
                                    crate::cmd::authorize_acl(&args, &mut client, "toplevel")
                                {
                                    tally.errors += 1;
                                    resp::error(&mut wbuf, &error);
                                    more = true;
                                    break;
                                }
                            }
                            _ => {
                                more = true;
                                break;
                            }
                        }
                    }
                    break;
                }
                Ok(Some(args)) => {
                    if !command_gate(
                        &sh.metrics.introspection,
                        &args,
                        &client,
                        &mut stop,
                        &mut kill,
                    )
                    .await
                    {
                        close = true;
                        break;
                    }
                    let reply_start = wbuf.len();
                    let reply_was_enabled = client.reply_enabled();
                    let skip_reply = client.consume_reply_skip();
                    let reply_on = args.len() == 3
                        && args[0].eq_ignore_ascii_case(b"CLIENT")
                        && args[1].eq_ignore_ascii_case(b"REPLY")
                        && args[2].eq_ignore_ascii_case(b"ON");
                    cx.session.set_protocol(client.protocol());
                    let plan = crate::cmd::script_wait_plan(&args, &client);
                    if sh.store.script_plan_is_busy(&plan) {
                        let context = if client.in_multi() {
                            "multi"
                        } else {
                            "toplevel"
                        };
                        let result = tokio::select! {
                            _ = stop.changed() => None,
                            _ = kill.changed() => None,
                            result = sh.store.wait_for_script_plan(plan, || {
                                crate::cmd::authorize_before_script_wait(
                                    &args,
                                    &mut client,
                                    context,
                                )
                            }) => Some(result),
                        };
                        let Some(result) = result else {
                            close = true;
                            break;
                        };
                        match result {
                            Err(crate::store::ScriptWaitError::Busy) => {
                                tally.commands += 1;
                                tally.errors += 1;
                                resp::error(&mut wbuf, SCRIPT_BUSY_RESPONSE);
                                continue;
                            }
                            Err(crate::store::ScriptWaitError::PreflightFailed) | Ok(()) => {}
                        }
                    }
                    let outcome = if !client.in_multi() && is_eval_command(&args) {
                        let mut writer = resp::ProtocolWriter::new(&mut wbuf, client.protocol());
                        tokio::select! {
                            _ = kill.changed() => Outcome::Close,
                            outcome = execute_script_offloaded(
                                args,
                                shared.clone(),
                                cfg.lua_time_limit,
                                cfg.lua_maxmemory,
                                &mut writer,
                                &mut tally,
                                &mut client,
                            ) => outcome,
                        }
                    } else {
                        let mut writer = resp::ProtocolWriter::new(&mut wbuf, client.protocol());
                        cx.session.set_protocol(client.protocol());
                        execute(&args, &mut cx, &mut writer, &mut tally, &mut client)
                    };
                    match outcome {
                        Outcome::Close => {
                            close = true;
                            break;
                        }
                        Outcome::EnterPubSub if client.protocol() == resp::Protocol::Resp2 => {
                            enter_pubsub = true;
                            break;
                        }
                        Outcome::EnterPubSub | Outcome::Continue => {}
                    }
                    if skip_reply
                        || (!reply_was_enabled && !reply_on)
                        || (reply_was_enabled && !client.reply_enabled())
                    {
                        wbuf.truncate(reply_start);
                    }
                    if wbuf.len() >= cfg.output_flush {
                        more = true;
                        break;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    m.protocol_errors_total.fetch_add(1, Relaxed);
                    resp::error(&mut wbuf, &format!("ERR {e}"));
                    close = true;
                    break;
                }
            }
        }
        if !close && !more && rbuf.len() >= cfg.max_query_buffer {
            m.protocol_errors_total.fetch_add(1, Relaxed);
            resp::error(&mut wbuf, "ERR Protocol error: query buffer limit exceeded");
            close = true;
        }
        m.commands_total.fetch_add(tally.commands, Relaxed);
        m.command_errors_total.fetch_add(tally.errors, Relaxed);

        // Nothing above yields, so the mark is this batch's last record.
        if let Some(mark) = journal::take_mark() {
            sh.journal.kick();
            if let Some(c) = &mut commit {
                c.wait(mark).await;
            }
        }
        if let Some((want, limit)) = wait {
            // Everything journalled so far, which includes this connection's
            // writes; stricter than Redis' "this client's last write".
            let target = sh.journal.offset();
            let n = tokio::select! {
                n = sh.repl.wait_acks(target, want, limit) => n,
                _ = stop.changed() => break,
                _ = kill.changed() => break,
            };
            resp::int(&mut wbuf, n as i64);
        }

        if !wbuf.is_empty() {
            m.batches_total.fetch_add(1, Relaxed);
            m.bytes_written_total.fetch_add(wbuf.len() as u64, Relaxed);
            let result = tokio::select! {
                _ = kill.changed() => return,
                result = timeout(cfg.write_timeout, sock.write_all(&wbuf)) => result,
            };
            match result {
                Ok(Ok(())) => {}
                _ => return,
            }
            wbuf.clear();
            if wbuf.capacity() > 4 << 20 {
                wbuf = BytesMut::with_capacity(16 << 10);
            }
        }
        if let Some(args) = psync {
            if let Err(e) = replication::serve_replica(sock, rbuf, sh, &args, stop, kill).await {
                debug!(error = %e, "replica link closed");
            }
            return;
        }
        if enter_pubsub {
            let end = {
                let mut signals = ConnectionSignals {
                    stop: &mut stop,
                    kill: &mut kill,
                };
                subscribed_connection(
                    sock,
                    rbuf,
                    sh,
                    cfg,
                    &mut signals,
                    &mut pubsub_session,
                    &mut client,
                )
                .await
            };
            match end {
                PubSubEnd::Resume(s, b) => {
                    sock = s;
                    rbuf = b;
                    continue;
                }
                PubSubEnd::Closed => return,
            }
        }
        if close {
            break;
        }
        if more {
            continue;
        }
        if *stop.borrow() {
            break;
        }

        if rbuf.capacity() - rbuf.len() < 4096 {
            rbuf.reserve(16 << 10);
        }
        let read = tokio::select! {
            biased;
            _ = stop.changed() => break,
            _ = kill.changed() => break,
            changed = tracking_disconnect.changed() => {
                if changed.is_ok() && *tracking_disconnect.borrow() {
                    break;
                }
                continue;
            }
            Some(message) = pubsub_session.recv() => {
                m.batches_total.fetch_add(1, Relaxed);
                m.bytes_written_total.fetch_add(message.len() as u64, Relaxed);
                match timeout(cfg.write_timeout, sock.write_all(&message)).await {
                    Ok(Ok(())) => {}
                    _ => break,
                }
                continue;
            }
            Some(push) = tracking_pushes.recv() => {
                if let Some(client_id) = push.redirect {
                    sh.pubsub.publish_invalidation_to(client_id, &push.keys, push.all);
                    continue;
                }
                let mut writer = resp::ProtocolWriter::new(&mut wbuf, client.protocol());
                resp::push(&mut writer, 2);
                resp::bulk(&mut writer, b"invalidate");
                if push.all {
                    resp::null_array(&mut writer);
                } else {
                    resp::array_len(&mut writer, push.keys.len());
                    for key in &push.keys {
                        resp::bulk(&mut writer, key);
                    }
                }
                m.batches_total.fetch_add(1, Relaxed);
                m.bytes_written_total.fetch_add(wbuf.len() as u64, Relaxed);
                match timeout(cfg.write_timeout, sock.write_all(&wbuf)).await {
                    Ok(Ok(())) => {}
                    _ => break,
                }
                wbuf.clear();
                continue;
            }
            r = with_timeout(
                sh.metrics
                    .introspection
                    .timeout_millis()
                    .map(Duration::from_millis),
                sock.read_buf(&mut rbuf),
            ) => r,
        };
        match read {
            Some(Ok(0)) | Some(Err(_)) | None => break,
            Some(Ok(n)) => {
                m.bytes_read_total.fetch_add(n as u64, Relaxed);
            }
        }
    }
    if !*kill.borrow() {
        Box::pin(lingering_close(sock)).await;
    }
}

async fn command_gate(
    introspection: &Introspection,
    args: &[Bytes],
    client: &ConnectionState<'_>,
    stop: &mut watch::Receiver<bool>,
    kill: &mut watch::Receiver<bool>,
) -> bool {
    if introspection.active_pause() == crate::introspection::PauseMode::None {
        return true;
    }
    let mut pause = introspection.pause_receiver();
    loop {
        let state = *pause.borrow_and_update();
        if !introspection.paused_for_transaction(args, client.queued_commands(), state) {
            return true;
        }
        tokio::select! {
            _ = stop.changed() => return false,
            _ = kill.changed() => return false,
            _ = introspection.wait_unpaused(args, client.queued_commands(), &mut pause) => {}
        }
    }
}

enum PubSubEnd {
    Resume(TcpStream, BytesMut),
    Closed,
}

struct ConnectionSignals<'a> {
    stop: &'a mut watch::Receiver<bool>,
    kill: &'a mut watch::Receiver<bool>,
}

async fn subscribed_connection(
    mut sock: TcpStream,
    mut rbuf: BytesMut,
    sh: &Shared,
    cfg: &Config,
    signals: &mut ConnectionSignals<'_>,
    session: &mut Session,
    client: &mut ConnectionState<'_>,
) -> PubSubEnd {
    let stop = &mut *signals.stop;
    let kill = &mut *signals.kill;
    let m = &sh.metrics;
    let mut wbuf = BytesMut::with_capacity(16 << 10);
    let mut commit = sh.persist.as_ref().map(|p| p.commit());
    loop {
        let mut cx = Ctx {
            store: &sh.store,
            metrics: m,
            now: Instant::now(),
            persist: sh.persist.as_ref(),
            repl: &sh.repl,
            journal: &sh.journal,
            cluster: sh.cluster.as_deref(),
            pubsub: &sh.pubsub,
            session,
            lua_time_limit: cfg.lua_time_limit,
            lua_maxmemory: cfg.lua_maxmemory,
        };
        let mut tally = Tally::default();
        let mut close = false;
        let mut resume = false;
        loop {
            if *kill.borrow() {
                return PubSubEnd::Closed;
            }
            match resp::parse_command(&mut rbuf, &cfg.limits) {
                Ok(Some(args)) if args.is_empty() => {}
                Ok(Some(args)) => {
                    if !command_gate(&sh.metrics.introspection, &args, client, stop, kill).await {
                        return PubSubEnd::Closed;
                    }
                    let reply_start = wbuf.len();
                    let reply_was_enabled = client.reply_enabled();
                    let skip_reply = client.consume_reply_skip();
                    let reply_on = args.len() == 3
                        && args[0].eq_ignore_ascii_case(b"CLIENT")
                        && args[1].eq_ignore_ascii_case(b"REPLY")
                        && args[2].eq_ignore_ascii_case(b"ON");
                    if client.protocol() == resp::Protocol::Resp2 && !allowed_in_pubsub(&args[0]) {
                        tally.commands += 1;
                        tally.errors += 1;
                        let command = String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
                        resp::error(
                            &mut wbuf,
                            &format!(
                                "ERR Can't execute '{command}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
                            ),
                        );
                    } else {
                        match execute(&args, &mut cx, &mut wbuf, &mut tally, client) {
                            Outcome::Close => {
                                close = true;
                                break;
                            }
                            Outcome::Continue | Outcome::EnterPubSub => {}
                        }
                    }
                    if skip_reply
                        || (!reply_was_enabled && !reply_on)
                        || (reply_was_enabled && !client.reply_enabled())
                    {
                        wbuf.truncate(reply_start);
                    }
                    if !cx.session.is_subscribed() {
                        resume = true;
                        break;
                    }
                    if wbuf.len() >= cfg.output_flush {
                        break;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    m.protocol_errors_total.fetch_add(1, Relaxed);
                    resp::error(&mut wbuf, &format!("ERR {e}"));
                    close = true;
                    break;
                }
            }
        }
        m.commands_total.fetch_add(tally.commands, Relaxed);
        m.command_errors_total.fetch_add(tally.errors, Relaxed);
        if let Some(mark) = journal::take_mark() {
            sh.journal.kick();
            if let Some(c) = &mut commit {
                c.wait(mark).await;
            }
        }
        if !wbuf.is_empty() {
            m.batches_total.fetch_add(1, Relaxed);
            m.bytes_written_total.fetch_add(wbuf.len() as u64, Relaxed);
            if !matches!(
                timeout(cfg.write_timeout, sock.write_all(&wbuf)).await,
                Ok(Ok(()))
            ) {
                return PubSubEnd::Closed;
            }
            wbuf.clear();
        }
        if close {
            lingering_close(sock).await;
            return PubSubEnd::Closed;
        }
        if resume {
            session.discard_pending();
            return PubSubEnd::Resume(sock, rbuf);
        }
        if *stop.borrow() {
            lingering_close(sock).await;
            return PubSubEnd::Closed;
        }
        if rbuf.capacity() - rbuf.len() < 4096 {
            rbuf.reserve(16 << 10);
        }
        let input = {
            let (messages, disconnected) = session.receivers_mut();
            tokio::select! {
                biased;
                _ = stop.changed() => Input::Close,
                _ = kill.changed() => Input::Close,
                _ = disconnected.changed() => Input::Close,
                message = messages.recv() => match message {
                    Some(message) => Input::Message(message),
                    None => Input::Close,
                },
                read = with_timeout(
                    sh.metrics
                        .introspection
                        .timeout_millis()
                        .map(Duration::from_millis),
                    sock.read_buf(&mut rbuf),
                ) => Input::Read(read),
            }
        };
        match input {
            Input::Close => {
                lingering_close(sock).await;
                return PubSubEnd::Closed;
            }
            Input::Message(message) => {
                m.batches_total.fetch_add(1, Relaxed);
                m.bytes_written_total
                    .fetch_add(message.len() as u64, Relaxed);
                if !matches!(
                    timeout(cfg.write_timeout, sock.write_all(&message)).await,
                    Ok(Ok(()))
                ) {
                    return PubSubEnd::Closed;
                }
            }
            Input::Read(Some(Ok(0))) | Input::Read(None) | Input::Read(Some(Err(_))) => {
                lingering_close(sock).await;
                return PubSubEnd::Closed;
            }
            Input::Read(Some(Ok(n))) => {
                m.bytes_read_total.fetch_add(n as u64, Relaxed);
            }
        }
    }
}

enum Input {
    Close,
    Message(Bytes),
    Read(Option<io::Result<usize>>),
}

fn allowed_in_pubsub(command: &[u8]) -> bool {
    [
        b"SUBSCRIBE".as_slice(),
        b"UNSUBSCRIBE",
        b"PSUBSCRIBE",
        b"PUNSUBSCRIBE",
        b"PING",
        b"QUIT",
        b"RESET",
    ]
    .iter()
    .any(|allowed| command.eq_ignore_ascii_case(allowed))
}

fn is_eval_command(args: &[Bytes]) -> bool {
    args.first().is_some_and(|command| {
        command.first().is_some_and(|first| {
            first.eq_ignore_ascii_case(&b'E')
                && (command.eq_ignore_ascii_case(b"EVAL")
                    || command.eq_ignore_ascii_case(b"EVALSHA")
                    || command.eq_ignore_ascii_case(b"EVAL_RO")
                    || command.eq_ignore_ascii_case(b"EVALSHA_RO"))
        })
    })
}
/// `WAIT numreplicas timeout-ms`; a timeout of 0 waits without limit.
fn wait_args(a: &[Bytes]) -> Result<(usize, Option<Duration>), &'static str> {
    let num = |b: &Bytes| std::str::from_utf8(b).ok()?.parse::<u64>().ok();
    match a {
        [_, n, ms] => match (num(n), num(ms)) {
            (Some(n), Some(ms)) => Ok((n as usize, (ms > 0).then(|| Duration::from_millis(ms)))),
            _ => Err("ERR value is not an integer or out of range"),
        },
        _ => Err("ERR wrong number of arguments for 'wait' command"),
    }
}

/// Sends FIN, then discards input until the peer closes (bounded). Closing a
/// socket with unread input makes the kernel send RST, which can destroy
/// replies the client has not read yet.
async fn lingering_close(mut sock: TcpStream) {
    let _ = Box::pin(timeout(Duration::from_secs(1), async {
        sock.shutdown().await?;
        let mut scratch = [0u8; 16 << 10];
        while sock.read(&mut scratch).await? > 0 {}
        io::Result::Ok(())
    }))
    .await;
}

async fn with_timeout<T>(d: Option<Duration>, f: impl Future<Output = T>) -> Option<T> {
    match d {
        Some(d) => timeout(d, f).await.ok(),
        None => Some(f.await),
    }
}

async fn sweeper(sh: Arc<Shared>, cfg: Arc<Config>, mut stop: watch::Receiver<bool>) {
    let mut tick = tokio::time::interval(cfg.sweep_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = stop.changed() => return,
            _ = tick.tick() => {
                if sh.metrics.introspection.active_pause() != PauseMode::None {
                    continue;
                }
                let n = sh.store.sweep(Instant::now(), cfg.sweep_budget);
                if journal::take_mark().is_some() {
                    sh.journal.kick();
                }
                if n > 0 {
                    debug!(expired = n, "sweep");
                }
            }
        }
    }
}

/// Runs snapshots / AOF rewrites, one at a time, off the runtime threads:
/// when `BGSAVE` or `BGREWRITEAOF` asks, or when the periodic check is due.
async fn persister(sh: Arc<Shared>, mut stop: watch::Receiver<bool>) {
    let Some(p) = sh.persist.as_ref() else { return };
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = stop.changed() => return,
            _ = p.rewrite_requested() => {}
            _ = tick.tick() => if !p.rewrite_due() { continue },
        }
        let sh2 = sh.clone();
        let job = tokio::task::spawn_blocking(move || {
            sh2.persist.as_ref().map(|p| p.rewrite(&sh2.store))
        });
        if matches!(job.await, Ok(Some(Err(_))) | Err(_)) {
            // Already logged and counted; do not retry in a tight loop.
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    }
}

/// `GET /metrics` (Prometheus text) and `GET /healthz`. One request per
/// connection; anything else is a 404.
async fn serve_metrics(listener: TcpListener, sh: Arc<Shared>, mut stop: watch::Receiver<bool>) {
    loop {
        let (mut sock, _) = tokio::select! {
            _ = stop.changed() => return,
            a = listener.accept() => match a {
                Ok(a) => a,
                Err(_) => continue,
            },
        };
        let sh = sh.clone();
        tokio::spawn(async move {
            let mut buf = Vec::with_capacity(1024);
            let ok = timeout(Duration::from_secs(5), async {
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") && buf.len() < 8192 {
                    if sock.read_buf(&mut buf).await.ok()? == 0 {
                        return None;
                    }
                }
                Some(())
            })
            .await;
            if !matches!(ok, Ok(Some(()))) {
                return;
            }
            let path = buf.split(|&b| b == b' ').nth(1).unwrap_or_default();
            let (status, mut body) = match path {
                b"/metrics" => ("200 OK", sh.metrics.render(&sh.store)),
                b"/healthz" => ("200 OK", "ok\n".to_string()),
                _ => ("404 Not Found", "not found\n".to_string()),
            };
            if path == b"/metrics" {
                body.push_str(&sh.pubsub.render_metrics());
            }
            let resp = format!(
                "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        });
    }
}
