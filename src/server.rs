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

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::{debug, info, warn};

use crate::cmd::{execute, Ctx, Outcome, SaveKind, Tally};
use crate::metrics::Metrics;
use crate::persist::{BeginError, Persistence};
use crate::resp::{self, Limits};
use crate::store::{Eviction, Store};

#[derive(Debug, Clone)]
pub struct Config {
    pub addr: SocketAddr,
    pub metrics_addr: Option<SocketAddr>,
    pub shards: usize,
    pub maxmemory: usize,
    pub eviction: Eviction,
    pub dir: Option<std::path::PathBuf>,
    pub save_interval: Duration,
    pub ignore_corrupt_dump: bool,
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
}

impl Default for Config {
    fn default() -> Self {
        let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
        Config {
            addr: ([127, 0, 0, 1], 6379).into(),
            metrics_addr: None,
            shards: (cores * 16).next_power_of_two(),
            maxmemory: 0,
            eviction: Eviction::NoEviction,
            dir: None,
            save_interval: Duration::from_secs(60),
            ignore_corrupt_dump: false,
            max_clients: 10_000,
            limits: Limits::default(),
            max_query_buffer: 64 << 20,
            output_flush: 64 << 10,
            idle_timeout: None,
            write_timeout: Duration::from_secs(30),
            shutdown_grace: Duration::from_secs(5),
            sweep_interval: Duration::from_millis(100),
            sweep_budget: 256,
        }
    }
}

pub struct Shared {
    pub store: Arc<Store>,
    pub metrics: Metrics,
    pub persistence: Arc<Persistence>,
}

pub struct Server {
    listener: TcpListener,
    metrics_listener: Option<TcpListener>,
    shared: Arc<Shared>,
    cfg: Arc<Config>,
}

impl Server {
    pub async fn bind(cfg: Config) -> io::Result<Server> {
        let listener = TcpListener::bind(cfg.addr).await?;
        let metrics_listener = match cfg.metrics_addr {
            Some(a) => Some(TcpListener::bind(a).await?),
            None => None,
        };
        let store = Arc::new(Store::with_limits(cfg.shards, cfg.maxmemory, cfg.eviction));
        let persistence = Arc::new(match cfg.dir.clone() {
            Some(dir) => {
                Persistence::open(dir, &store, cfg.ignore_corrupt_dump).map_err(io::Error::other)?
            }
            None => Persistence::disabled(),
        });
        if cfg.maxmemory > 0 && store.used_memory() > cfg.maxmemory {
            warn!(
                used_memory = store.used_memory(),
                maxmemory = cfg.maxmemory,
                "loaded snapshot exceeds maxmemory"
            );
        }
        let shared = Arc::new(Shared {
            store,
            metrics: Metrics::default(),
            persistence,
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
        let permits = Arc::new(Semaphore::new(cfg.max_clients));
        let mut conns = JoinSet::new();
        let mut background = JoinSet::new();
        background.spawn(sweeper(shared.clone(), cfg.clone(), stop_rx.clone()));
        if shared.persistence.enabled() && !cfg.save_interval.is_zero() {
            background.spawn(periodic_saver(
                shared.clone(),
                cfg.save_interval,
                stop_rx.clone(),
            ));
        }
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
                    Ok((sock, peer)) => match permits.clone().try_acquire_owned() {
                        Ok(permit) => {
                            let (sh, cfg, stop) = (shared.clone(), cfg.clone(), stop_rx.clone());
                            conns.spawn(async move {
                                connection(sock, &sh, &cfg, stop).await;
                                drop(permit);
                            });
                        }
                        Err(_) => {
                            shared.metrics.connections_rejected.fetch_add(1, Relaxed);
                            debug!(%peer, "max clients reached");
                            tokio::spawn(reject(sock));
                        }
                    },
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
        if shared.persistence.enabled() {
            if let Err(error) = shared.persistence.save_final(shared.store.clone()).await {
                warn!(error = %error, "final snapshot failed");
                return Err(io::Error::other(error));
            }
        }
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

struct Gauge<'a>(&'a AtomicU64);

impl Drop for Gauge<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

async fn connection(
    mut sock: TcpStream,
    sh: &Shared,
    cfg: &Config,
    mut stop: watch::Receiver<bool>,
) {
    let _ = sock.set_nodelay(true);
    let m = &sh.metrics;
    m.connections_total.fetch_add(1, Relaxed);
    m.connections_active.fetch_add(1, Relaxed);
    let _active = Gauge(&m.connections_active);
    let mut rbuf = BytesMut::with_capacity(16 << 10);
    let mut wbuf = BytesMut::with_capacity(16 << 10);

    loop {
        let cx = Ctx {
            store: &sh.store,
            metrics: m,
            persistence: &sh.persistence,
            now: Instant::now(),
        };
        let mut tally = Tally::default();
        let (mut close, mut more) = (false, false);
        loop {
            match resp::parse_command(&mut rbuf, &cfg.limits) {
                Ok(Some(args)) if args.is_empty() => {}
                Ok(Some(args)) => {
                    match execute(&args, &cx, &mut wbuf, &mut tally) {
                        Outcome::Close => {
                            close = true;
                            break;
                        }
                        Outcome::Persistence(kind) => {
                            execute_save(kind, sh, &mut wbuf, &mut tally).await;
                        }
                        Outcome::Continue => {}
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

        if !wbuf.is_empty() {
            m.batches_total.fetch_add(1, Relaxed);
            m.bytes_written_total.fetch_add(wbuf.len() as u64, Relaxed);
            match timeout(cfg.write_timeout, sock.write_all(&wbuf)).await {
                Ok(Ok(())) => {}
                _ => return,
            }
            wbuf.clear();
            if wbuf.capacity() > 4 << 20 {
                wbuf = BytesMut::with_capacity(16 << 10);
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
            r = with_timeout(cfg.idle_timeout, sock.read_buf(&mut rbuf)) => r,
        };
        match read {
            Some(Ok(0)) | Some(Err(_)) | None => break,
            Some(Ok(n)) => {
                m.bytes_read_total.fetch_add(n as u64, Relaxed);
            }
        }
    }
    lingering_close(sock).await;
}

/// Sends FIN, then discards input until the peer closes (bounded). Closing a
/// socket with unread input makes the kernel send RST, which can destroy
/// replies the client has not read yet.
async fn lingering_close(mut sock: TcpStream) {
    let _ = timeout(Duration::from_secs(1), async {
        sock.shutdown().await?;
        let mut scratch = [0u8; 16 << 10];
        while sock.read(&mut scratch).await? > 0 {}
        io::Result::Ok(())
    })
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
                let n = sh.store.sweep(Instant::now(), cfg.sweep_budget);
                if n > 0 {
                    debug!(expired = n, "sweep");
                }
            }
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
            let (status, body) = match path {
                b"/metrics" => ("200 OK", sh.metrics.render(&sh.store, &sh.persistence)),
                b"/healthz" => ("200 OK", "ok\n".to_string()),
                _ => ("404 Not Found", "not found\n".to_string()),
            };
            let resp = format!(
                "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        });
    }
}

async fn execute_save(kind: SaveKind, shared: &Shared, out: &mut BytesMut, tally: &mut Tally) {
    let handle = match kind {
        SaveKind::Background => match shared.persistence.begin(shared.store.clone()) {
            Ok(handle) => handle,
            Err(BeginError::InProgress) => {
                tally.errors += 1;
                resp::error(out, "ERR Background save already in progress");
                return;
            }
            Err(BeginError::Disabled) => {
                tally.errors += 1;
                resp::error(out, "ERR persistence disabled (start kvd with --dir)");
                return;
            }
        },
        SaveKind::Synchronous => loop {
            if let Ok(handle) = shared.persistence.begin(shared.store.clone()) {
                break handle;
            }
            shared.persistence.wait_until_idle().await;
        },
    };
    match kind {
        SaveKind::Background => {
            drop(handle);
            resp::simple(out, "Background saving started");
        }
        SaveKind::Synchronous => match handle.await {
            Ok(Ok(())) => resp::simple(out, "OK"),
            Ok(Err(error)) => {
                tally.errors += 1;
                resp::error(out, &format!("ERR Background save failed: {error}"));
            }
            Err(error) => {
                shared.persistence.record_failure();
                tally.errors += 1;
                resp::error(out, &format!("ERR Background save failed: {error}"));
            }
        },
    }
}

async fn periodic_saver(shared: Arc<Shared>, interval: Duration, mut stop: watch::Receiver<bool>) {
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = stop.changed() => return,
            _ = tick.tick() => {
                if shared.store.changes_since_last_save() == 0 {
                    continue;
                }
                if let Ok(handle) = shared.persistence.begin(shared.store.clone()) {
                    match handle.await {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => warn!(error = %error, "periodic snapshot failed"),
                        Err(error) => {
                            shared.persistence.record_failure();
                            warn!(error = %error, "periodic snapshot task failed");
                        }
                    }
                }
            }
        }
    }
}
