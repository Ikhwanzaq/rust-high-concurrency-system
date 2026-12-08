//! Leader-follower replication: a follower receives the leader's effect
//! journal and applies it with [`Store::apply`].
//!
//! **Offsets** are byte offsets in the leader's journal, valid for one leader
//! process, which a random id names. A follower remembers `(id, offset)`.
//!
//! **Handshake**, on the normal client port. The follower sends
//! `PSYNC <id> <offset>` (`PSYNC ? -1` when it has nothing):
//!
//! * `+CONTINUE`: the id matches and the offset is still in the leader's
//!   backlog; journal records follow from that offset.
//! * `+FULLRESYNC <id> <offset>`: the leader notes its journal offset, then
//!   sends a RESP dump and `SYNCSHARD` markers with the source shard count and
//!   per-shard offsets sampled under the shard locks, followed by `SYNCEND`.
//!   Journal records follow from the noted offset; the follower filters each
//!   effect by stable shard and marker until the stream passes every mark.
//!
//! The follower answers every batch with `REPLCONF ACK <offset>` once the
//! batch is applied and committed under its own `--appendfsync` policy; `WAIT`
//! on the leader counts those. The leader sends `PING` when idle, which is not
//! part of the journal and does not move the offset.
//!
//! **Roles** change only by `REPLICAOF` (or `--replicaof`); there is no
//! election. A follower rejects writes, hides expired keys without deleting
//! them, and applies whatever the leader sends, expiry and eviction included.
//! Role changes and applying a batch exclude each other, so after
//! `REPLICAOF NO ONE` returns nothing from the old leader is applied any more.

use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{watch, Mutex as AsyncMutex};
use tokio::time::{sleep, timeout};
use tracing::{info, warn};

use crate::journal::{self, Effect, Lagged};
use crate::resp::{self, Limits};
use crate::server::Shared;
use crate::store::{Store, Value};

type MigrateConnection = Arc<AsyncMutex<TcpStream>>;
type MigratePoolKey = (String, u16, Option<(Vec<u8>, Vec<u8>)>);

#[derive(Debug, Clone)]
pub struct ReplConfig {
    /// Journal bytes kept for followers that reconnect.
    pub backlog: usize,
    /// Follow this leader from the start.
    pub replicaof: Option<(String, u16)>,
    /// A follower reconnects after this long without a byte from its leader;
    /// also bounds connecting and every write to a peer.
    pub timeout: Duration,
    pub masteruser: Option<String>,
    pub masterauth: Option<String>,
    pub replica_priority: u32,
    pub replica_announce_port: Option<u16>,
    pub min_replicas_to_write: usize,
    pub min_replicas_max_lag: Duration,
}

impl Default for ReplConfig {
    fn default() -> Self {
        ReplConfig {
            backlog: 16 << 20,
            replicaof: None,
            timeout: Duration::from_secs(5),
            masteruser: None,
            masterauth: None,
            replica_priority: 100,
            replica_announce_port: None,
            min_replicas_to_write: 0,
            min_replicas_max_lag: Duration::from_secs(10),
        }
    }
}

#[derive(Default)]
pub struct ReplStats {
    /// As leader.
    pub full_syncs: AtomicU64,
    pub partial_syncs: AtomicU64,
    pub replicas: AtomicU64,
    /// As follower.
    pub is_replica: AtomicU64,
    pub link_up: AtomicU64,
    pub link_drops: AtomicU64,
    pub leader_offset: AtomicU64,
}

struct Role {
    /// Bumped by every `REPLICAOF`; a follower task only applies while its
    /// epoch is current.
    epoch: u64,
    leader: Option<(String, u16)>,
}

struct Replica {
    addr: SocketAddr,
    ack: u64,
    acked_at: Option<Instant>,
}

pub struct Replication {
    id: String,
    cfg: ReplConfig,
    role: Mutex<Role>,
    role_changed: watch::Sender<u64>,
    replicas: Mutex<HashMap<u64, Replica>>,
    next_replica: AtomicU64,
    acked: watch::Sender<()>,
    loading: AtomicBool,
    migrate_pool: Mutex<HashMap<MigratePoolKey, MigrateConnection>>,
    pub stats: Arc<ReplStats>,
}

impl Replication {
    pub fn config(&self) -> &ReplConfig {
        &self.cfg
    }

    pub fn new(cfg: ReplConfig, store: &Store, stats: Arc<ReplStats>) -> Replication {
        let h = RandomState::new();
        let id = format!(
            "{:016x}{:016x}{:08x}",
            h.hash_one(1),
            h.hash_one(2),
            h.hash_one(3) as u32
        );
        let leader = cfg.replicaof.clone();
        store.set_replica(leader.is_some());
        stats.is_replica.store(u64::from(leader.is_some()), Relaxed);
        Replication {
            id,
            cfg,
            role: Mutex::new(Role { epoch: 0, leader }),
            role_changed: watch::channel(0).0,
            replicas: Mutex::default(),
            next_replica: AtomicU64::new(0),
            acked: watch::channel(()).0,
            loading: AtomicBool::new(false),
            migrate_pool: Mutex::default(),
            stats,
        }
    }

    pub async fn migrate_connection(
        &self,
        host: &str,
        port: u16,
        timeout_after: Duration,
        auth: Option<(&[u8], &[u8])>,
    ) -> Result<MigrateConnection, String> {
        let key = (
            host.to_string(),
            port,
            auth.map(|(username, password)| (username.to_vec(), password.to_vec())),
        );
        if let Some(stream) = self.migrate_pool.lock().get(&key).cloned() {
            return Ok(stream);
        }
        let mut stream = timeout(timeout_after, TcpStream::connect((host, port)))
            .await
            .map_err(|_| "ERR MIGRATE connection timed out".to_string())?
            .map_err(|_| "ERR MIGRATE connection failed".to_string())?;
        if let Some((username, password)) = auth {
            let mut request = BytesMut::new();
            resp::encode_command(&mut request, &[b"AUTH", username, password]);
            timeout(timeout_after, stream.write_all(&request))
                .await
                .map_err(|_| "ERR MIGRATE authentication timed out".to_string())?
                .map_err(|_| "ERR MIGRATE authentication failed".to_string())?;
            let mut buffer = BytesMut::new();
            let reply = loop {
                if let Some(reply) = resp::parse_reply(&mut buffer)
                    .map_err(|_| "ERR invalid MIGRATE authentication response".to_string())?
                {
                    break reply;
                }
                let count = timeout(timeout_after, stream.read_buf(&mut buffer))
                    .await
                    .map_err(|_| "ERR MIGRATE authentication timed out".to_string())?
                    .map_err(|_| "ERR MIGRATE authentication failed".to_string())?;
                if count == 0 {
                    return Err("ERR MIGRATE target closed during authentication".into());
                }
            };
            if !matches!(reply, resp::Reply::Simple(ref value) if value == "OK") {
                return Err(format!(
                    "ERR MIGRATE target authentication failed: {reply:?}"
                ));
            }
        }
        let stream = Arc::new(AsyncMutex::new(stream));
        let mut pool = self.migrate_pool.lock();
        Ok(pool.entry(key).or_insert_with(|| stream.clone()).clone())
    }

    pub fn discard_migrate_connection(
        &self,
        host: &str,
        port: u16,
        auth: Option<(&[u8], &[u8])>,
        stream: &MigrateConnection,
    ) {
        let key = (
            host.to_string(),
            port,
            auth.map(|(username, password)| (username.to_vec(), password.to_vec())),
        );
        let mut pool = self.migrate_pool.lock();
        if pool
            .get(&key)
            .is_some_and(|cached| Arc::ptr_eq(cached, stream))
        {
            pool.remove(&key);
        }
    }

    pub fn is_replica(&self) -> bool {
        self.stats.is_replica.load(Relaxed) == 1
    }

    pub fn should_reject_writes(&self) -> bool {
        self.cfg.min_replicas_to_write > 0
            && !self.is_replica()
            && self
                .replicas
                .lock()
                .values()
                .filter(|replica| {
                    replica
                        .acked_at
                        .is_some_and(|at| at.elapsed() <= self.cfg.min_replicas_max_lag)
                })
                .count()
                < self.cfg.min_replicas_to_write
    }

    pub fn replica_priority(&self) -> u32 {
        self.cfg.replica_priority
    }

    pub fn master_addr(&self) -> Option<(String, u16)> {
        self.role.lock().leader.clone()
    }

    /// True while a full resync is replacing the keyspace.
    pub fn is_loading(&self) -> bool {
        self.loading.load(Relaxed)
    }

    /// `REPLICAOF host port` / `REPLICAOF NO ONE`. When this returns, the
    /// previous leader's stream is no longer applied and the store is in the
    /// new role.
    pub fn replicaof(&self, store: &Store, leader: Option<(String, u16)>) {
        let mut role = self.role.lock();
        role.epoch += 1;
        store.set_replica(leader.is_some());
        self.stats
            .is_replica
            .store(u64::from(leader.is_some()), Relaxed);
        self.stats.link_up.store(0, Relaxed);
        self.loading.store(false, Relaxed);
        info!(leader = ?leader, "replication role changed");
        role.leader = leader;
        self.role_changed.send_replace(role.epoch);
    }

    /// Applies a batch from the leader unless the role changed since `epoch`.
    fn apply(&self, epoch: u64, store: &Store, batch: impl IntoIterator<Item = Effect>) -> bool {
        let role = self.role.lock();
        if role.epoch != epoch {
            return false;
        }
        for e in batch {
            store.apply(e);
        }
        true
    }

    fn acked_by(&self, offset: u64) -> usize {
        let r = self.replicas.lock();
        r.values()
            .filter(|r| r.acked_at.is_some() && r.ack >= offset)
            .count()
    }

    /// `WAIT`: resolves with the number of followers that acknowledged
    /// `offset`, as soon as it reaches `want` or after `limit` (`None`: no
    /// limit).
    pub async fn wait_acks(&self, offset: u64, want: usize, limit: Option<Duration>) -> usize {
        let mut rx = self.acked.subscribe();
        let reached = async {
            loop {
                rx.borrow_and_update();
                if self.acked_by(offset) >= want || rx.changed().await.is_err() {
                    return;
                }
            }
        };
        match limit {
            Some(d) => drop(timeout(d, reached).await),
            None => reached.await,
        }
        self.acked_by(offset)
    }

    /// The `# Replication` section of `INFO`, with Redis' field names.
    pub fn info(&self, journal_offset: u64) -> String {
        let s = &self.stats;
        let mut out = String::from("# Replication\r\n");
        let leader = self.role.lock().leader.clone();
        let r = self.replicas.lock();
        match leader {
            None => out.push_str(&format!("role:master\r\nconnected_slaves:{}\r\n", r.len())),
            Some((host, port)) => out.push_str(&format!(
                "role:slave\r\nmaster_host:{host}\r\nmaster_port:{port}\r\nmaster_link_status:{}\r\nmaster_sync_in_progress:{}\r\nslave_repl_offset:{}\r\nslave_priority:{}\r\nconnected_slaves:{}\r\n",
                if s.link_up.load(Relaxed) == 1 { "up" } else { "down" },
                u8::from(self.is_loading()),
                s.leader_offset.load(Relaxed),
                self.cfg.replica_priority,
                r.len()
            )),
        }
        out.push_str(&format!(
            "master_replid:{}\r\nmaster_repl_offset:{journal_offset}\r\n",
            self.id
        ));
        for (i, r) in r.values().enumerate() {
            out.push_str(&format!(
                "slave{i}:ip={},port={},state=online,offset={},lag_bytes={}\r\n",
                r.addr.ip(),
                r.addr.port(),
                r.ack,
                journal_offset.saturating_sub(r.ack)
            ));
        }
        out.push_str(&format!(
            "sync_full:{}\r\nsync_partial_ok:{}\r\n",
            s.full_syncs.load(Relaxed),
            s.partial_syncs.load(Relaxed)
        ));
        out
    }
}

/// Removes a replica from the registry when its feeder ends.
struct Registered<'a>(&'a Replication, u64);

impl Drop for Registered<'_> {
    fn drop(&mut self) {
        self.0.replicas.lock().remove(&self.1);
        self.0.stats.replicas.fetch_sub(1, Relaxed);
        self.0.acked.send_replace(());
    }
}

async fn send(sock: &mut (impl AsyncWriteExt + Unpin), d: Duration, buf: &[u8]) -> io::Result<()> {
    timeout(d, sock.write_all(buf))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "peer does not read"))?
}

/// Leader side: serves the connection that sent `PSYNC` until it closes,
/// falls out of the backlog, or the server stops. `rbuf` is whatever the
/// connection had read after the `PSYNC`.
pub async fn serve_replica(
    mut sock: TcpStream,
    mut rbuf: BytesMut,
    sh: &Shared,
    args: &[Bytes],
    mut stop: watch::Receiver<bool>,
    mut kill: watch::Receiver<bool>,
) -> io::Result<()> {
    let (repl, j) = (&sh.repl, &sh.journal);
    let d = repl.cfg.timeout;
    j.enable_backlog(repl.cfg.backlog);
    let offset = args
        .get(2)
        .and_then(|o| std::str::from_utf8(o).ok()?.parse::<u64>().ok());
    let known = args.get(1).is_some_and(|id| id[..] == *repl.id.as_bytes());
    let mut out = BytesMut::new();
    let mut from = match offset {
        Some(o) if known && j.backlog_has(o) => {
            repl.stats.partial_syncs.fetch_add(1, Relaxed);
            resp::simple(&mut out, "CONTINUE");
            o
        }
        _ => {
            repl.stats.full_syncs.fetch_add(1, Relaxed);
            // Noted before the first shard is copied: see the module docs.
            let from = j.offset();
            resp::simple(&mut out, &format!("FULLRESYNC {} {from}", repl.id));
            resp::encode_command(&mut out, &["FLUSHALL"]);
            let shard_count = sh.store.shard_count().to_string();
            for i in 0..sh.store.shard_count() {
                let (entries, mark) = sh.store.dump_shard_with_marker(i, || j.offset());
                for (k, value, exp) in entries {
                    match value {
                        Value::Str(v) => match exp {
                            None => resp::encode_command(&mut out, &[&b"SET"[..], &k, &v]),
                            Some(ms) => {
                                let mut b = itoa::Buffer::new();
                                let ms = b.format(ms).as_bytes();
                                resp::encode_command(&mut out, &[&b"SET"[..], &k, &v, b"PXAT", ms]);
                            }
                        },
                        Value::Hash(fields) => {
                            let mut fields: Vec<_> = fields.iter().collect();
                            fields.sort_unstable_by(|left, right| left.0.cmp(right.0));
                            for chunk in fields.chunks(1024) {
                                let mut args = Vec::with_capacity(2 + chunk.len() * 2);
                                args.push(&b"HSET"[..]);
                                args.push(&k);
                                for (field, val) in chunk {
                                    args.push(field);
                                    args.push(val);
                                }
                                resp::encode_command(&mut out, &args);
                            }
                            if let Some(ms) = exp {
                                let mut b = itoa::Buffer::new();
                                resp::encode_command(
                                    &mut out,
                                    &[&b"PEXPIREAT"[..], &k, b.format(ms).as_bytes()],
                                );
                            }
                        }
                        Value::Set(members) => {
                            let mut members: Vec<_> = members.into_iter().collect();
                            members.sort_unstable();
                            for chunk in members.chunks(1024) {
                                let mut args = Vec::with_capacity(2 + chunk.len());
                                args.push(&b"SADD"[..]);
                                args.push(&k);
                                args.extend(chunk.iter().map(|member| member.as_ref()));
                                resp::encode_command(&mut out, &args);
                            }
                            if let Some(ms) = exp {
                                let mut b = itoa::Buffer::new();
                                resp::encode_command(
                                    &mut out,
                                    &[&b"PEXPIREAT"[..], &k, b.format(ms).as_bytes()],
                                );
                            }
                        }
                        Value::List(elements) => {
                            let elements: Vec<_> = elements.iter().collect();
                            for chunk in elements.chunks(1024) {
                                let mut args = Vec::with_capacity(2 + chunk.len());
                                args.push(&b"RPUSH"[..]);
                                args.push(&k);
                                args.extend(chunk.iter().map(|element| element.as_ref()));
                                resp::encode_command(&mut out, &args);
                            }
                            if let Some(ms) = exp {
                                let mut b = itoa::Buffer::new();
                                resp::encode_command(
                                    &mut out,
                                    &[&b"PEXPIREAT"[..], &k, b.format(ms).as_bytes()],
                                );
                            }
                        }
                        Value::ZSet(zset) => {
                            let entries = zset.ordered();
                            for chunk in entries.chunks(1024) {
                                let scores: Vec<_> = chunk
                                    .iter()
                                    .map(|(_, score)| crate::zset::format_score(*score))
                                    .collect();
                                let mut args = Vec::with_capacity(2 + chunk.len() * 2);
                                args.push(&b"ZADD"[..]);
                                args.push(&k);
                                for ((member, _), score) in chunk.iter().zip(&scores) {
                                    args.push(score.as_bytes());
                                    args.push(member);
                                }
                                resp::encode_command(&mut out, &args);
                            }
                            if let Some(ms) = exp {
                                let mut b = itoa::Buffer::new();
                                resp::encode_command(
                                    &mut out,
                                    &[&b"PEXPIREAT"[..], &k, b.format(ms).as_bytes()],
                                );
                            }
                        }
                        Value::Stream(stream) => {
                            for (id, fields) in &stream.entries {
                                let id = format!("{}-{}", id.ms, id.seq);
                                let mut args = Vec::with_capacity(3 + fields.len() * 2);
                                args.extend_from_slice(&[&b"XADD"[..], &k, id.as_bytes()]);
                                for (field, value) in fields.iter() {
                                    args.push(field);
                                    args.push(value);
                                }
                                resp::encode_command(&mut out, &args);
                            }
                            if stream.entries.is_empty() {
                                resp::encode_command(
                                    &mut out,
                                    &[
                                        &b"XGROUPCREATE"[..],
                                        &k,
                                        b"\0kvd-resync-empty",
                                        b"0-0",
                                        b"-1",
                                        b"1",
                                    ],
                                );
                                resp::encode_command(
                                    &mut out,
                                    &[&b"XGROUPDESTROY"[..], &k, b"\0kvd-resync-empty"],
                                );
                            }
                            for (group_name, group) in &stream.groups {
                                let last_delivered = format!(
                                    "{}-{}",
                                    group.last_delivered.ms, group.last_delivered.seq
                                );
                                let entries_read = group
                                    .entries_read
                                    .map_or_else(|| "-1".into(), |v| v.to_string());
                                resp::encode_command(
                                    &mut out,
                                    &[
                                        &b"XGROUPCREATE"[..],
                                        &k,
                                        group_name,
                                        last_delivered.as_bytes(),
                                        entries_read.as_bytes(),
                                        b"0",
                                    ],
                                );
                                for (consumer_name, consumer) in &group.consumers {
                                    let seen_ms = consumer.seen_ms.to_string();
                                    resp::encode_command(
                                        &mut out,
                                        &[
                                            &b"XCONSUMERCREATE"[..],
                                            &k,
                                            group_name,
                                            consumer_name,
                                            seen_ms.as_bytes(),
                                        ],
                                    );
                                    for id in &consumer.pel {
                                        let Some(pending) = group.pel.get(id) else {
                                            continue;
                                        };
                                        let id = format!("{}-{}", id.ms, id.seq);
                                        let delivery_ms = pending.delivery_ms.to_string();
                                        let retries = pending.count.to_string();
                                        resp::encode_command(
                                            &mut out,
                                            &[
                                                &b"XCLAIMSET"[..],
                                                &k,
                                                group_name,
                                                consumer_name,
                                                delivery_ms.as_bytes(),
                                                id.as_bytes(),
                                                retries.as_bytes(),
                                            ],
                                        );
                                    }
                                    let active_ms = consumer.active_ms.to_string();
                                    resp::encode_command(
                                        &mut out,
                                        &[
                                            &b"XCONSUMERSTATE"[..],
                                            &k,
                                            group_name,
                                            consumer_name,
                                            seen_ms.as_bytes(),
                                            active_ms.as_bytes(),
                                        ],
                                    );
                                }
                            }
                            let last_id = format!("{}-{}", stream.last_id.ms, stream.last_id.seq);
                            let max_deleted_id = format!(
                                "{}-{}",
                                stream.max_deleted_id.ms, stream.max_deleted_id.seq
                            );
                            let entries_added = stream.entries_added.to_string();
                            resp::encode_command(
                                &mut out,
                                &[
                                    &b"XSTREAMMETA"[..],
                                    &k,
                                    last_id.as_bytes(),
                                    entries_added.as_bytes(),
                                    max_deleted_id.as_bytes(),
                                ],
                            );
                            if let Some(ms) = exp {
                                let mut b = itoa::Buffer::new();
                                resp::encode_command(
                                    &mut out,
                                    &[&b"PEXPIREAT"[..], &k, b.format(ms).as_bytes()],
                                );
                            }
                        }
                    }
                }
                let shard = i.to_string();
                let mark = mark.to_string();
                resp::encode_command(&mut out, &["SYNCSHARD", &shard_count, &shard, &mark]);
                if out.len() >= 64 << 10 {
                    if !send_or_killed(&mut sock, d, &out, &mut kill).await? {
                        return Ok(());
                    }
                    out.clear();
                }
            }
            resp::encode_command(&mut out, &["SYNCEND"]);
            from
        }
    };
    if !send_or_killed(&mut sock, d, &out, &mut kill).await? {
        return Ok(());
    }

    let id = repl.next_replica.fetch_add(1, Relaxed);
    let addr = sock.peer_addr()?;
    repl.replicas.lock().insert(
        id,
        Replica {
            addr,
            ack: 0,
            acked_at: None,
        },
    );
    repl.stats.replicas.fetch_add(1, Relaxed);
    let _registered = Registered(repl, id);
    info!(%addr, from, "replica online");

    let limits = Limits::default();
    let mut tick = j.subscribe();
    let (mut rd, mut wr) = sock.split();
    loop {
        // Marked seen first, so a kick during the drain wakes the select.
        tick.borrow_and_update();
        loop {
            match j.read_backlog(from, 256 << 10) {
                Ok(b) if b.is_empty() => break,
                Ok(b) => {
                    if !send_or_killed(&mut wr, d, &b, &mut kill).await? {
                        return Ok(());
                    }
                    from += b.len() as u64;
                }
                Err(Lagged) => {
                    warn!(%addr, "replica fell out of the backlog, dropping it");
                    return Ok(());
                }
            }
        }
        tokio::select! {
            biased;
            _ = stop.changed() => return Ok(()),
            _ = kill.changed() => return Ok(()),
            n = rd.read_buf(&mut rbuf) => {
                if n? == 0 {
                    return Ok(());
                }
                let mut ack = None;
                let mut announce_port = None;
                while let Some(a) = resp::parse_command(&mut rbuf, &limits).map_err(io::Error::other)? {
                    if a.len() == 3 && a[0].eq_ignore_ascii_case(b"REPLCONF") {
                        if a[1].eq_ignore_ascii_case(b"ACK") {
                            ack = std::str::from_utf8(&a[2])
                                .ok()
                                .and_then(|n| n.parse().ok())
                                .or(ack);
                        } else if a[1].eq_ignore_ascii_case(b"LISTENING-PORT") {
                            announce_port = std::str::from_utf8(&a[2])
                                .ok()
                                .and_then(|port| port.parse::<u16>().ok())
                                .filter(|port| *port != 0)
                                .or(announce_port);
                        }
                    }
                }
                if ack.is_some() || announce_port.is_some() {
                    if let Some(r) = repl.replicas.lock().get_mut(&id) {
                        if let Some(port) = announce_port {
                            r.addr.set_port(port);
                        }
                        if let Some(ack) = ack {
                            r.ack = ack;
                            r.acked_at = Some(Instant::now());
                        }
                    }
                    if ack.is_some() {
                        repl.acked.send_replace(());
                    }
                }
            }
            _ = tick.changed() => {}
            _ = sleep(Duration::from_secs(1)) => {
                if !send_or_killed(&mut wr, d, b"*1\r\n$4\r\nPING\r\n", &mut kill).await? {
                    return Ok(());
                }
            }
        }
    }
}

async fn send_or_killed(
    sock: &mut (impl AsyncWriteExt + Unpin),
    duration: Duration,
    bytes: &[u8],
    kill: &mut watch::Receiver<bool>,
) -> io::Result<bool> {
    tokio::select! {
        result = send(sock, duration, bytes) => result.map(|()| true),
        _ = kill.changed() => Ok(false),
    }
}

/// Follower side: follows whatever leader the role names, reconnecting until
/// the role changes or the server stops.
struct MasterClientRegistration {
    introspection: Arc<crate::introspection::Introspection>,
    id: u64,
}

impl Drop for MasterClientRegistration {
    fn drop(&mut self) {
        self.introspection.unregister_client(self.id);
    }
}

pub async fn follower(sh: Arc<Shared>, limits: Limits, mut stop: watch::Receiver<bool>) {
    let repl = &sh.repl;
    let mut changed = repl.role_changed.subscribe();
    loop {
        changed.borrow_and_update();
        let (epoch, leader) = {
            let role = repl.role.lock();
            (role.epoch, role.leader.clone())
        };
        let follow = async {
            let Some((host, port)) = leader else {
                return std::future::pending().await;
            };
            // What this follower has of the current leader process.
            let mut have: Option<(String, u64, Option<ReplayWatermarks>)> = None;
            loop {
                let id = crate::cmd::allocate_client_id();
                let result = {
                    let client = sh.metrics.introspection.register_client(
                        id,
                        format!("{host}:{port}"),
                        String::new(),
                        -1,
                    );
                    client.set_role_flag(Some('M'));
                    let _registration = MasterClientRegistration {
                        introspection: sh.metrics.introspection.clone(),
                        id,
                    };
                    let mut kill = client.kill.subscribe();
                    if *kill.borrow() {
                        Err(io::Error::new(
                            io::ErrorKind::Interrupted,
                            "replication link killed by CLIENT KILL",
                        ))
                    } else {
                        tokio::select! {
                            biased;
                            _ = kill.changed() => Err(io::Error::new(
                                io::ErrorKind::Interrupted,
                                "replication link killed by CLIENT KILL",
                            )),
                            result = sync(&sh, &limits, epoch, &host, port, &mut have) => result,
                        }
                    }
                };
                let r = result;
                if repl.stats.link_up.swap(0, Relaxed) == 1 {
                    repl.stats.link_drops.fetch_add(1, Relaxed);
                }
                match r {
                    // The role changed under us; the outer loop picks it up.
                    Ok(()) => return std::future::pending().await,
                    Err(e) => {
                        if e.kind() == io::ErrorKind::InvalidData {
                            have = None;
                        }
                        warn!(leader = %format!("{host}:{port}"), error = %e, "replication link down");
                    }
                }
                sleep(Duration::from_millis(500)).await;
            }
        };
        tokio::select! {
            _ = stop.changed() => return,
            _ = changed.changed() => {}
            _ = follow => {}
        }
    }
}

struct ReplayWatermarks {
    shard_count: usize,
    marks: Vec<u64>,
    max_mark: u64,
}

/// Clears the loading flag however a full resync ends.
struct Loading<'a>(&'a AtomicBool);

impl Drop for Loading<'_> {
    fn drop(&mut self) {
        self.0.store(false, Relaxed);
    }
}

fn bad(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// One connection to the leader. `Ok` means the role changed; any error means
/// reconnect, and `InvalidData` additionally that `have` cannot be trusted.
async fn sync(
    sh: &Shared,
    limits: &Limits,
    epoch: u64,
    host: &str,
    port: u16,
    have: &mut Option<(String, u64, Option<ReplayWatermarks>)>,
) -> io::Result<()> {
    let repl = &sh.repl;
    let d = repl.cfg.timeout;
    let silent = || io::Error::new(io::ErrorKind::TimedOut, "leader is silent");
    let mut sock = timeout(d, TcpStream::connect((host, port)))
        .await
        .map_err(|_| silent())??;
    let _ = sock.set_nodelay(true);
    let mut out = BytesMut::new();
    let mut rbuf = BytesMut::with_capacity(64 << 10);
    if let Some(password) = &repl.cfg.masterauth {
        match &repl.cfg.masteruser {
            Some(username) => resp::encode_command(
                &mut out,
                &[b"AUTH", username.as_bytes(), password.as_bytes()],
            ),
            None => resp::encode_command(&mut out, &[b"AUTH", password.as_bytes()]),
        }
        send(&mut sock, d, &out).await?;
        out.clear();
        let reply = loop {
            if let Some(reply) =
                resp::parse_reply(&mut rbuf).map_err(|error| bad(error.to_string()))?
            {
                break reply;
            }
            if timeout(d, sock.read_buf(&mut rbuf))
                .await
                .map_err(|_| silent())??
                == 0
            {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        };
        if !matches!(reply, resp::Reply::Simple(ref value) if value == "OK") {
            return Err(bad(format!("leader rejected AUTH: {reply:?}")));
        }
    }
    match have {
        Some((id, off, _)) => resp::encode_command(&mut out, &["PSYNC", id, &off.to_string()]),
        None => resp::encode_command(&mut out, &["PSYNC", "?", "-1"]),
    }
    send(&mut sock, d, &out).await?;

    let reply = loop {
        if let Some(r) = resp::parse_reply(&mut rbuf).map_err(|e| bad(e.to_string()))? {
            break r;
        }
        if timeout(d, sock.read_buf(&mut rbuf))
            .await
            .map_err(|_| silent())??
            == 0
        {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    };
    let resp::Reply::Simple(line) = reply else {
        return Err(io::Error::other(format!("leader refused PSYNC: {reply:?}")));
    };
    let mut commit = sh.persist.as_ref().map(|p| p.commit());
    let words: Vec<&str> = line.split(' ').collect();
    match words[..] {
        ["CONTINUE"] if have.is_some() => {}
        ["FULLRESYNC", id, off] => {
            let off: u64 = off.parse().map_err(|_| bad("bad FULLRESYNC offset"))?;
            *have = None;
            repl.loading.store(true, Relaxed);
            let _loading = Loading(&repl.loading);
            if !repl.apply(epoch, &sh.store, [Effect::Flush]) {
                return Ok(());
            }
            let mut loaded = 0u64;
            let mut marker_count = None;
            let mut marker_marks = Vec::<Option<u64>>::new();
            let watermarks = 'load: loop {
                let mut batch = Vec::new();
                let mut end = false;
                while let Some(a) =
                    resp::parse_command(&mut rbuf, limits).map_err(|e| bad(e.to_string()))?
                {
                    if &a[0][..] == b"SYNCEND" {
                        end = true;
                        break;
                    }
                    if &a[0][..] == b"SYNCSHARD" {
                        if a.len() != 4 {
                            return Err(bad("invalid SYNCSHARD marker"));
                        }
                        let count = std::str::from_utf8(&a[1])
                            .ok()
                            .and_then(|s| s.parse::<usize>().ok())
                            .ok_or_else(|| bad("invalid SYNCSHARD shard count"))?;
                        let shard = std::str::from_utf8(&a[2])
                            .ok()
                            .and_then(|s| s.parse::<usize>().ok())
                            .ok_or_else(|| bad("invalid SYNCSHARD index"))?;
                        let mark = std::str::from_utf8(&a[3])
                            .ok()
                            .and_then(|s| s.parse::<u64>().ok())
                            .ok_or_else(|| bad("invalid SYNCSHARD offset"))?;
                        if count == 0
                            || count > 65_536
                            || !count.is_power_of_two()
                            || shard >= count
                        {
                            return Err(bad("invalid SYNCSHARD marker range"));
                        }
                        if marker_count.is_none() {
                            marker_count = Some(count);
                            marker_marks.resize(count, None);
                        }
                        if marker_count != Some(count)
                            || marker_marks[shard].replace(mark).is_some()
                        {
                            return Err(bad("inconsistent SYNCSHARD markers"));
                        }
                        continue;
                    }
                    batch.push(Effect::parse(&a).ok_or_else(|| bad("not a journal record"))?);
                }
                loaded += batch.len() as u64;
                if !repl.apply(epoch, &sh.store, batch) {
                    return Ok(());
                }
                if journal::take_mark().is_some() {
                    sh.journal.kick();
                }
                if end {
                    let count = marker_count.ok_or_else(|| bad("missing SYNCSHARD markers"))?;
                    let marks: Vec<u64> = marker_marks
                        .into_iter()
                        .collect::<Option<Vec<_>>>()
                        .ok_or_else(|| bad("incomplete SYNCSHARD markers"))?;
                    let max_mark = marks.iter().copied().max().unwrap_or(off);
                    break 'load ReplayWatermarks {
                        shard_count: count,
                        marks,
                        max_mark,
                    };
                }
                if timeout(d, sock.read_buf(&mut rbuf))
                    .await
                    .map_err(|_| silent())??
                    == 0
                {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
            };
            info!(records = loaded, offset = off, "full resync loaded");
            *have = Some((id.to_string(), off, Some(watermarks)));
        }
        _ => return Err(bad(format!("unexpected PSYNC reply: {line}"))),
    }
    let (_, offset, watermarks) = have.as_mut().expect("set above");
    repl.stats.link_up.store(1, Relaxed);

    let mut announced_port = false;
    loop {
        let mut batch = Vec::new();
        let mut bytes = 0;
        loop {
            let before = rbuf.len();
            let Some(a) = resp::parse_command(&mut rbuf, limits).map_err(|e| bad(e.to_string()))?
            else {
                break;
            };
            // Keepalive; not part of the journal.
            if a.len() == 1 && &a[0][..] == b"PING" {
                continue;
            }
            let size = (before - rbuf.len()) as u64;
            let record_offset = *offset + bytes;
            let effect = Effect::parse(&a).ok_or_else(|| bad("not a journal record"))?;
            if let Some(marks) = watermarks.as_ref() {
                if record_offset < marks.max_mark {
                    if let Some(effect) = sh.store.filter_effect_by_watermark(
                        effect,
                        record_offset,
                        marks.shard_count,
                        &marks.marks,
                    ) {
                        batch.push(effect);
                    }
                } else {
                    batch.push(effect);
                }
            } else {
                batch.push(effect);
            }
            bytes += size;
        }
        if watermarks
            .as_ref()
            .is_some_and(|marks| *offset + bytes >= marks.max_mark)
        {
            *watermarks = None;
        }
        if !repl.apply(epoch, &sh.store, batch) {
            return Ok(());
        }
        *offset += bytes;
        repl.stats.leader_offset.store(*offset, Relaxed);
        // Acknowledge only what this node would itself survive losing.
        if let Some(mark) = journal::take_mark() {
            sh.journal.kick();
            if let Some(c) = &mut commit {
                c.wait(mark).await;
            }
        }
        out.clear();
        if !announced_port {
            if let Some(port) = repl.cfg.replica_announce_port {
                resp::encode_command(&mut out, &["REPLCONF", "listening-port", &port.to_string()]);
                announced_port = true;
            }
        }
        resp::encode_command(&mut out, &["REPLCONF", "ACK", &offset.to_string()]);
        send(&mut sock, d, &out).await?;
        if timeout(d, sock.read_buf(&mut rbuf))
            .await
            .map_err(|_| silent())??
            == 0
        {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn wait_does_not_count_replica_before_ack_at_zero_offset() {
        let store = Store::new(1);
        let repl = Replication::new(
            ReplConfig {
                min_replicas_to_write: 1,
                min_replicas_max_lag: Duration::from_secs(2),
                ..ReplConfig::default()
            },
            &store,
            Arc::new(ReplStats::default()),
        );
        let id = repl.next_replica.fetch_add(1, Relaxed);
        repl.replicas.lock().insert(
            id,
            Replica {
                addr: "127.0.0.1:1".parse().unwrap(),
                ack: 0,
                acked_at: None,
            },
        );

        assert!(repl.should_reject_writes());
        assert_eq!(repl.wait_acks(0, 1, Some(Duration::ZERO)).await, 0);

        repl.replicas.lock().get_mut(&id).unwrap().acked_at = Some(Instant::now());
        assert_eq!(repl.wait_acks(0, 1, Some(Duration::ZERO)).await, 1);
        assert!(!repl.should_reject_writes());
    }
}
