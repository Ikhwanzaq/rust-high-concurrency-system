//! Command dispatch: one function from parsed arguments to a reply.

use std::cell::Cell;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{oneshot, Semaphore};
use tokio::time::timeout;

use crate::cluster::{ClusterState, ClusterViewCache};
use crate::introspection::{ClientEntry, UnblockReason};
use crate::journal::{clock, Journal};
use crate::metrics::Metrics;
use crate::persist::Persistence;
use crate::pubsub::{PubSub, Session};
use crate::replication::Replication;
use crate::resp;
use crate::store::{
    parse_i64, Cond, ListSide, SetOpts, Store, StoreError, Ttl, Txn, Value, ValueType, WatchToken,
};
use crate::zset::{parse_score, ScoreFormatter, ZAddOptions};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Continue,
    EnterPubSub,
    /// Reply was written; close the connection after flushing (`QUIT`).
    Close,
}

pub struct Ctx<'a> {
    pub store: &'a Store,
    pub metrics: &'a Metrics,
    pub now: Instant,
    pub persist: Option<&'a Persistence>,
    pub repl: &'a Replication,
    pub journal: &'a Journal,
    pub cluster: Option<&'a ClusterState>,
    pub pubsub: &'a PubSub,
    pub session: &'a mut Session,
    pub lua_time_limit: Duration,
    pub lua_maxmemory: usize,
}

/// Per-batch counters, published to [`Metrics`] by the connection.
#[derive(Default)]
pub struct Tally {
    pub commands: u64,
    pub errors: u64,
    error_prefixes: Vec<String>,
}

impl Tally {
    fn record_error(&mut self, error: &str) {
        self.errors += 1;
        self.error_prefixes.push(
            error
                .split_ascii_whitespace()
                .next()
                .unwrap_or("ERR")
                .to_owned(),
        );
    }
}

struct MultiQueue {
    commands: Vec<Vec<Bytes>>,
    dirty: bool,
    slot: Option<u16>,
    track_reads: bool,
}

pub struct ConnectionState<'a> {
    store: &'a Store,
    acl: &'a crate::acl::Acl,
    acl_connection: crate::acl::Connection,
    client_id: u64,
    tracking_owner: bool,
    protocol: resp::Protocol,
    client_name: Option<String>,
    tracking_enabled: bool,
    tracking_options: crate::tracking::Options,
    tracking_caching: Option<bool>,
    tracking_sender: tokio::sync::mpsc::Sender<crate::tracking::PushFrame>,
    tracking_receiver: Option<tokio::sync::mpsc::Receiver<crate::tracking::PushFrame>>,
    tracking_disconnect: tokio::sync::watch::Sender<bool>,
    tracking_disconnect_receiver: Option<tokio::sync::watch::Receiver<bool>>,
    multi: Option<MultiQueue>,
    watches: Vec<WatchToken>,
    asking: bool,
    read_only: bool,
    cluster_view: ClusterViewCache,
    client_entry: Option<Arc<ClientEntry>>,
    entry_user: String,
    no_evict: bool,
    close_after_reply: bool,
    reply_enabled: bool,
    reply_skip: bool,
}

static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) fn allocate_client_id() -> u64 {
    NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed)
}

thread_local! {
    static LUA_SCRIPT_OFFLOADED: Cell<bool> = const { Cell::new(false) };
    static LUA_PROFILE_SAMPLE: Cell<Option<u64>> = const { Cell::new(None) };
    static LUA_PROFILE_TXN_NS: Cell<u128> = const { Cell::new(0) };
}

struct LuaScriptOffloadGuard(bool);

impl LuaScriptOffloadGuard {
    fn enter() -> LuaScriptOffloadGuard {
        LuaScriptOffloadGuard(LUA_SCRIPT_OFFLOADED.with(|offloaded| offloaded.replace(true)))
    }
}

impl Drop for LuaScriptOffloadGuard {
    fn drop(&mut self) {
        LUA_SCRIPT_OFFLOADED.with(|offloaded| offloaded.set(self.0));
    }
}

static LUA_PROFILE_SEQUENCE: AtomicU64 = AtomicU64::new(0);
type LuaScriptJob = Box<dyn FnOnce() + Send + 'static>;

struct LuaScriptPool {
    senders: Vec<mpsc::Sender<LuaScriptJob>>,
    next: AtomicUsize,
    permits: Arc<Semaphore>,
}
static LUA_SCRIPT_WORKERS: OnceLock<LuaScriptPool> = OnceLock::new();

fn lua_script_workers(worker_count: usize) -> &'static LuaScriptPool {
    LUA_SCRIPT_WORKERS.get_or_init(|| {
        let worker_count = worker_count.max(1);
        let mut senders = Vec::with_capacity(worker_count);
        for index in 0..worker_count {
            let (sender, receiver) = mpsc::channel::<LuaScriptJob>();
            std::thread::Builder::new()
                .name(format!("kvd-lua-{index}"))
                .spawn(move || {
                    for job in receiver {
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                    }
                })
                .expect("failed to start Lua worker");
            senders.push(sender);
        }
        LuaScriptPool {
            senders,
            next: AtomicUsize::new(0),
            permits: Arc::new(Semaphore::new(worker_count)),
        }
    })
}

impl LuaScriptPool {
    fn submit(&self, job: LuaScriptJob) -> bool {
        let index = self.next.fetch_add(1, Ordering::Relaxed) % self.senders.len();
        self.senders[index].send(job).is_ok()
    }
}

impl<'a> ConnectionState<'a> {
    pub fn new(store: &'a Store, acl: &'a crate::acl::Acl) -> ConnectionState<'a> {
        let (tracking_sender, tracking_receiver) = tokio::sync::mpsc::channel(1024);
        let (tracking_disconnect, tracking_disconnect_receiver) =
            tokio::sync::watch::channel(false);
        ConnectionState {
            store,
            acl,
            acl_connection: acl.connection(),
            client_id: allocate_client_id(),
            tracking_owner: true,
            protocol: resp::Protocol::Resp2,
            client_name: None,
            tracking_enabled: false,
            tracking_options: crate::tracking::Options::default(),
            tracking_caching: None,
            tracking_sender,
            tracking_receiver: Some(tracking_receiver),
            tracking_disconnect,
            tracking_disconnect_receiver: Some(tracking_disconnect_receiver),
            multi: None,
            watches: Vec::new(),
            asking: false,
            read_only: false,
            cluster_view: ClusterViewCache::default(),
            client_entry: None,
            entry_user: "default".to_owned(),
            no_evict: false,
            close_after_reply: false,
            reply_enabled: true,
            reply_skip: false,
        }
    }

    pub fn in_multi(&self) -> bool {
        self.multi.is_some()
    }

    pub(crate) fn queued_commands(&self) -> &[Vec<Bytes>] {
        self.multi
            .as_ref()
            .map_or(&[], |multi| multi.commands.as_slice())
    }

    pub fn protocol(&self) -> resp::Protocol {
        self.protocol
    }

    pub fn client_id(&self) -> u64 {
        self.client_id
    }

    pub fn attach_client_entry(&mut self, entry: Arc<ClientEntry>) {
        self.client_entry = Some(entry);
    }

    pub fn client_entry(&self) -> Option<&Arc<ClientEntry>> {
        self.client_entry.as_ref()
    }

    pub fn kill_receiver(&self) -> Option<tokio::sync::watch::Receiver<bool>> {
        self.client_entry
            .as_ref()
            .map(|entry| entry.kill.subscribe())
    }

    pub fn unblock_receiver(&self) -> Option<tokio::sync::watch::Receiver<UnblockReason>> {
        self.client_entry
            .as_ref()
            .map(|entry| entry.unblock.subscribe())
    }

    pub fn mark_client_command(&mut self, id: Option<usize>, command: &[u8], started: Instant) {
        let Some(entry) = self.client_entry.as_ref() else {
            return;
        };
        entry.mark_command(id, command, started);
    }

    pub fn sync_client_state(&mut self, subscriptions: (usize, usize)) {
        let Some(entry) = self.client_entry.as_ref() else {
            return;
        };
        let user = crate::acl::Acl::username(&self.acl_connection);
        if self.entry_user != user {
            self.entry_user = user.to_owned();
            entry.set_user(self.entry_user.clone());
        }
        entry.sync_state(crate::introspection::ClientStateUpdate {
            multi_count: self.multi.as_ref().map(|multi| multi.commands.len()),
            watch_count: self.watches.len(),
            sub: subscriptions.0,
            psub: subscriptions.1,
            ssub: 0,
            tracking: self.tracking_enabled,
            no_evict: self.no_evict,
            readonly: self.read_only,
            resp3: self.protocol == resp::Protocol::Resp3,
        });
    }

    pub fn set_client_role_flag(&self, flag: Option<char>) {
        if let Some(entry) = &self.client_entry {
            entry.set_role_flag(flag);
        }
    }

    pub fn reply_enabled(&self) -> bool {
        self.reply_enabled
    }

    pub fn consume_reply_skip(&mut self) -> bool {
        std::mem::take(&mut self.reply_skip)
    }

    pub fn take_tracking_receivers(
        &mut self,
    ) -> (
        tokio::sync::mpsc::Receiver<crate::tracking::PushFrame>,
        tokio::sync::watch::Receiver<bool>,
    ) {
        (
            self.tracking_receiver
                .take()
                .expect("tracking receiver taken once"),
            self.tracking_disconnect_receiver
                .take()
                .expect("disconnect receiver taken once"),
        )
    }

    fn should_track_command(&mut self, args: &[Bytes]) -> bool {
        if !self.tracking_enabled
            || args.first().is_some_and(|name| {
                name.eq_ignore_ascii_case(b"CLIENT")
                    && args
                        .get(1)
                        .is_some_and(|sub| sub.eq_ignore_ascii_case(b"CACHING"))
            })
        {
            return false;
        }
        if self.tracking_options.optin {
            self.tracking_caching.take() == Some(true)
        } else if self.tracking_options.optout {
            self.tracking_caching.take() != Some(false)
        } else {
            self.tracking_caching = None;
            true
        }
    }

    pub fn set_acl_client_info(&mut self, client_info: String) {
        self.acl
            .set_client_info(&mut self.acl_connection, client_info);
    }

    fn clear_watches(&mut self) {
        for token in self.watches.drain(..) {
            self.store.unwatch(token);
        }
    }
}

impl Drop for ConnectionState<'_> {
    fn drop(&mut self) {
        if self.tracking_owner && self.tracking_enabled {
            self.store.tracking_unregister(self.client_id);
        }
        self.clear_watches();
    }
}

const NOT_INT: &str = "ERR value is not an integer or out of range";

/// Executes one command and appends its reply to `out`.
pub fn execute(
    args: &[Bytes],
    cx: &mut Ctx<'_>,
    out: &mut dyn resp::ReplyOutput,
    tally: &mut Tally,
    state: &mut ConnectionState<'_>,
) -> Outcome {
    tally.error_prefixes.clear();
    let started = Instant::now();
    let errors_before = tally.errors;
    let mut command_name = [0u8; 64];
    let command_len = command_identity(args, &mut command_name);
    let command = &command_name[..command_len];
    let command_id = crate::introspection::Introspection::command_id(command);
    state.mark_client_command(command_id, command, started);

    let mut outcome = execute_inner(args, cx, out, tally, state);

    let failed = tally.errors > errors_before;
    let usec = started.elapsed().as_micros().min(u64::MAX as u128) as u64;
    cx.metrics
        .introspection
        .record_command(crate::introspection::CommandRecord {
            id: command_id,
            usec,
            failed,
            rejected: false,
            error_prefixes: &tally.error_prefixes,
            args,
            entry: state.client_entry().map(Arc::as_ref),
        });
    tally.error_prefixes.clear();
    state.sync_client_state(cx.session.subscription_counts());
    if std::mem::take(&mut state.close_after_reply) {
        outcome = Outcome::Close;
    }
    outcome
}

fn command_identity(args: &[Bytes], buffer: &mut [u8; 64]) -> usize {
    let Some(name) = args.first() else {
        return 0;
    };
    if name.len() > 32 {
        return 0;
    }
    buffer[..name.len()].copy_from_slice(name);
    buffer[..name.len()].make_ascii_uppercase();
    let mut len = name.len();
    let compound =
        &buffer[..len] == b"CLIENT" || &buffer[..len] == b"CONFIG" || &buffer[..len] == b"SLOWLOG";
    if compound {
        if let Some(subcommand) = args.get(1) {
            if subcommand.len() + len + 1 > buffer.len() {
                return 0;
            }
            buffer[len] = b'|';
            let start = len + 1;
            buffer[start..start + subcommand.len()].copy_from_slice(subcommand);
            buffer[start..start + subcommand.len()].make_ascii_uppercase();
            len = start + subcommand.len();
        }
    }
    len
}

fn execute_inner(
    args: &[Bytes],
    cx: &mut Ctx<'_>,
    out: &mut dyn resp::ReplyOutput,
    tally: &mut Tally,
    state: &mut ConnectionState<'_>,
) -> Outcome {
    tally.commands += 1;
    let profile_seq = LUA_PROFILE_SAMPLE.with(Cell::get);
    let execute_started = profile_seq.map(|_| Instant::now());
    if args.is_empty() {
        let error = "ERR Protocol error: empty command";
        tally.record_error(error);
        resp::error(out, error);
        return Outcome::Continue;
    }
    let mut name = [0u8; 16];
    let n = args[0].len().min(name.len());
    name[..n].copy_from_slice(&args[0][..n]);
    name[..n].make_ascii_uppercase();
    let name = if args[0].len() <= name.len() {
        &name[..n]
    } else {
        &b"\0"[..]
    };
    let _tracking_origin = state
        .tracking_enabled
        .then(|| crate::tracking::set_origin(state.client_id));
    let track_read = state.should_track_command(args);
    let acl_started = profile_seq.map(|_| Instant::now());
    if name != b"AUTH" && name != b"RESET" {
        let context = if state.in_multi() {
            "multi"
        } else {
            "toplevel"
        };
        if let Err(error) = authorize_acl(args, state, context) {
            if let Some(multi) = state.multi.as_mut() {
                multi.dirty = true;
            }
            tally.record_error(&error);
            resp::error(out, &error);
            return Outcome::Continue;
        }
    }
    let acl_ns = acl_started.map_or(0, |started| started.elapsed().as_nanos());
    let asking = std::mem::replace(&mut state.asking, false);
    if cx.cluster.is_some() && !matches!(name, b"CLUSTER" | b"ASKING" | b"READONLY" | b"READWRITE")
    {
        let queueing = state.in_multi();
        let read_only = state.read_only;
        match cluster_command_slot(name, args, cx, state, asking, queueing, read_only) {
            Ok(slot) => {
                if let (Some(slot), Some(multi)) = (slot, state.multi.as_mut()) {
                    if multi.slot.is_some_and(|queued| queued != slot) {
                        multi.dirty = true;
                        let error = "CROSSSLOT Keys in request don't hash to the same slot";
                        tally.record_error(error);
                        resp::error(out, error);
                        return Outcome::Continue;
                    }
                    multi.slot = Some(slot);
                }
            }
            Err(error) => {
                if let Some(multi) = state.multi.as_mut() {
                    multi.dirty = true;
                }
                tally.record_error(&error);
                resp::error(out, &error);
                return Outcome::Continue;
            }
        }
    }
    let permit_started = profile_seq.map(|_| Instant::now());
    let _write_permit = if !state.in_multi()
        && name != b"MIGRATE"
        && name != b"PFADD"
        && !is_readonly_command(name)
    {
        let (keys, _) = command_keys(name, args);
        if !keys.is_empty() {
            match cx.store.try_write_permit(&keys) {
                Ok(permit) => Some(permit),
                Err(error) => {
                    let error = store_err(error);
                    tally.record_error(&error);
                    resp::error(out, &error);
                    return Outcome::Continue;
                }
            }
        } else {
            None
        }
    } else {
        None
    };
    let permit_ns = permit_started.map_or(0, |started| started.elapsed().as_nanos());
    if track_read && !state.in_multi() && is_readonly_command(name) {
        for key in command_keys(name, args).0 {
            cx.store.track_read(state.client_id, &key);
        }
    }
    let dispatch_started = profile_seq.map(|_| Instant::now());
    let r = (|| -> R {
        match name {
            b"CLUSTER" if cx.cluster.is_some() => cluster_command(args, cx, out),
            b"ASKING" if cx.cluster.is_some() => {
                arity(args, args.len() == 1)?;
                state.asking = true;
                resp::simple(out, "OK");
                Ok(())
            }
            b"READONLY" if cx.cluster.is_some() => {
                arity(args, args.len() == 1)?;
                state.read_only = true;
                resp::simple(out, "OK");
                Ok(())
            }
            b"READWRITE" if cx.cluster.is_some() => {
                arity(args, args.len() == 1)?;
                state.read_only = false;
                resp::simple(out, "OK");
                Ok(())
            }
            b"MULTI" => {
                if let Some(multi) = state.multi.as_mut() {
                    multi.dirty = true;
                    Err("ERR MULTI calls can not be nested".into())
                } else {
                    arity(args, args.len() == 1)?;
                    state.multi = Some(MultiQueue {
                        commands: Vec::new(),
                        dirty: false,
                        slot: None,
                        track_reads: track_read,
                    });
                    resp::simple(out, "OK");
                    Ok(())
                }
            }
            b"WATCH" => {
                if let Some(multi) = state.multi.as_mut() {
                    multi.dirty = true;
                    Err("ERR WATCH inside MULTI is not allowed".into())
                } else {
                    arity(args, args.len() >= 2)?;
                    for key in &args[1..] {
                        state.watches.push(cx.store.watch(key));
                    }
                    resp::simple(out, "OK");
                    Ok(())
                }
            }
            b"UNWATCH" => {
                arity(args, args.len() == 1)?;
                state.clear_watches();
                resp::simple(out, "OK");
                Ok(())
            }
            b"EXEC" => {
                arity(args, args.len() == 1)?;
                exec_transaction(cx, out, tally, state)
            }
            b"DISCARD" => {
                arity(args, args.len() == 1)?;
                if state.multi.take().is_none() {
                    state.clear_watches();
                    Err("ERR DISCARD without MULTI".into())
                } else {
                    state.clear_watches();
                    resp::simple(out, "OK");
                    Ok(())
                }
            }
            b"RESET" if !state.in_multi() => {
                arity(args, args.len() == 1)?;
                state.clear_watches();
                state.asking = false;
                state.read_only = false;
                cx.session.reset();
                resp::simple(out, "RESET");
                Ok(())
            }
            _ if state.multi.is_some() => {
                let result = validate_queued(name, args, cx);
                if let Err(error) = result {
                    state.multi.as_mut().expect("checked").dirty = true;
                    Err(error)
                } else {
                    state
                        .multi
                        .as_mut()
                        .expect("checked")
                        .commands
                        .push(args.to_vec());
                    resp::simple(out, "QUEUED");
                    Ok(())
                }
            }
            _ if crate::acl::is_write_command(name) && cx.repl.should_reject_writes() => {
                Err("NOREPLICAS Not enough good replicas to write.".into())
            }
            b"AUTH" => {
                arity(args, args.len() == 2 || args.len() == 3)?;
                let (username, password) = if args.len() == 2 {
                    ("default", args[1].as_ref())
                } else {
                    (
                        std::str::from_utf8(&args[1]).unwrap_or(""),
                        args[2].as_ref(),
                    )
                };
                if state
                    .acl
                    .authenticate(&mut state.acl_connection, username, password)
                {
                    resp::simple(out, "OK");
                    Ok(())
                } else {
                    Err("WRONGPASS invalid username-password pair or user is disabled.".into())
                }
            }
            b"HELLO" => hello_command(args, cx, out, state),
            b"CLIENT" => client_command(args, cx, out, state),
            b"SLOWLOG" => slowlog_command(args, cx, out),
            b"RESET" => {
                arity(args, args.len() == 1)?;
                state.clear_watches();
                state.multi = None;
                if state.tracking_enabled {
                    state.store.tracking_unregister(state.client_id);
                }
                state.tracking_enabled = false;
                state.tracking_options = crate::tracking::Options::default();
                state.tracking_caching = None;
                state.client_name = None;
                state.protocol = resp::Protocol::Resp2;
                out.set_protocol(resp::Protocol::Resp2);
                state.acl.reset_connection(&mut state.acl_connection);
                resp::simple(out, "RESET");
                Ok(())
            }
            b"ACL" => acl_command(args, state, out),
            b"SCRIPT" => script_command(args, out),
            b"EVAL" | b"EVALSHA" | b"EVAL_RO" | b"EVALSHA_RO" => {
                eval_command(args, cx, state, out, track_read)
            }
            _ => match name {
                b"SET" | b"DEL" | b"UNLINK" | b"INCR" | b"DECR" | b"INCRBY" | b"DECRBY"
                | b"MSET" | b"HSET" | b"HSETNX" | b"HDEL" | b"HINCRBY" | b"HINCRBYFLOAT"
                | b"ZADD" | b"ZINCRBY" | b"ZREM" | b"ZPOPMIN" | b"ZPOPMAX" | b"BZPOPMIN"
                | b"BZPOPMAX" | b"ZREMRANGEBYSCORE" | b"ZREMRANGEBYRANK" | b"ZREMRANGEBYLEX"
                | b"XADD" | b"XDEL" | b"XTRIM" | b"XGROUP" | b"XREADGROUP" | b"XACK"
                | b"XCLAIM" | b"XAUTOCLAIM" | b"EXPIRE" | b"PEXPIRE" | b"PERSIST" | b"FLUSHALL"
                | b"FLUSHDB" | b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" | b"LPOP" | b"RPOP"
                | b"LSET" | b"LTRIM" | b"LREM" | b"LMOVE" | b"BLPOP" | b"BRPOP" | b"BLMOVE"
                | b"SADD" | b"SREM" | b"SPOP" | b"SMOVE" | b"SINTERSTORE" | b"SUNIONSTORE"
                | b"SDIFFSTORE"
                    if cx.repl.is_replica() =>
                {
                    Err("READONLY You can't write against a read only replica.".into())
                }
                b"GET" | b"MGET" | b"EXISTS" | b"TTL" | b"PTTL" | b"DBSIZE" | b"DEBUG"
                | b"TYPE" | b"HGET" | b"HMGET" | b"HLEN" | b"HEXISTS" | b"HGETALL" | b"HKEYS"
                | b"HVALS" | b"HSTRLEN" | b"HSCAN" | b"SISMEMBER" | b"SMISMEMBER" | b"SMEMBERS"
                | b"SCARD" | b"SRANDMEMBER" | b"SINTER" | b"SINTERCARD" | b"SUNION" | b"SDIFF"
                | b"SSCAN" | b"LLEN" | b"LRANGE" | b"LINDEX" | b"ZCARD" | b"ZSCORE"
                | b"ZMSCORE" | b"ZRANK" | b"ZREVRANK" | b"ZCOUNT" | b"ZLEXCOUNT" | b"ZRANGE"
                | b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE" | b"ZRANGEBYLEX" | b"ZREVRANGEBYLEX"
                | b"ZREVRANGE" | b"XLEN" | b"XRANGE" | b"XREVRANGE" | b"XREAD" | b"XPENDING"
                | b"XINFO" | b"ZSCAN"
                    if cx.repl.is_loading() =>
                {
                    Err("LOADING kvd is loading the dataset from its leader".into())
                }
                _ => dispatch(name, args, cx, out),
            },
        }
    })();
    let dispatch_ns = dispatch_started.map_or(0, |started| started.elapsed().as_nanos());
    if r.is_ok()
        && matches!(
            name,
            b"SET" | b"DEL" | b"UNLINK" | b"MSET" | b"RESTORE" | b"EXPIRE" | b"PEXPIRE"
        )
    {
        for key in command_keys(name, args).0 {
            cx.store.serve_blocked(&key);
        }
    }
    if let Err(e) = r {
        tally.record_error(&e);
        resp::error(out, &e);
    }
    if let (Some(seq), Some(started)) = (profile_seq, execute_started) {
        eprintln!(
            "lua_execute_profile seq={seq} acl_ns={acl_ns} write_permit_ns={permit_ns} dispatch_ns={dispatch_ns} total_ns={}",
            started.elapsed().as_nanos()
        );
    }
    if name == b"QUIT" && !state.in_multi() {
        Outcome::Close
    } else if cx.session.is_subscribed() && matches!(name, b"SUBSCRIBE" | b"PSUBSCRIBE" | b"EXEC") {
        Outcome::EnterPubSub
    } else {
        Outcome::Continue
    }
}

fn hello_command(
    args: &[Bytes],
    cx: &Ctx<'_>,
    out: &mut dyn resp::ReplyOutput,
    state: &mut ConnectionState<'_>,
) -> R {
    let mut protocol = state.protocol;
    let mut index = 1;
    if let Some(version) = args.get(index) {
        let version = std::str::from_utf8(version)
            .ok()
            .and_then(|version| version.parse::<u8>().ok())
            .ok_or("NOPROTO unsupported protocol version")?;
        protocol = match version {
            2 => resp::Protocol::Resp2,
            3 => resp::Protocol::Resp3,
            _ => return Err("NOPROTO unsupported protocol version".into()),
        };
        index += 1;
    }
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"AUTH") && index + 2 < args.len() {
            let username = std::str::from_utf8(&args[index + 1]).unwrap_or("");
            if !state
                .acl
                .authenticate(&mut state.acl_connection, username, &args[index + 2])
            {
                return Err("WRONGPASS invalid username-password pair or user is disabled.".into());
            }
            index += 3;
        } else if args[index].eq_ignore_ascii_case(b"SETNAME") && index + 1 < args.len() {
            state.client_name = Some(String::from_utf8_lossy(&args[index + 1]).into_owned());
            index += 2;
        } else {
            return Err("ERR Syntax error in HELLO option".into());
        }
    }
    if state.tracking_enabled && protocol != resp::Protocol::Resp3 {
        return Err("ERR CLIENT TRACKING requires RESP3".into());
    }
    state.protocol = protocol;
    out.set_protocol(protocol);
    resp::map_len(out, 7);
    resp::bulk(out, b"server");
    resp::bulk(out, b"kvd");
    resp::bulk(out, b"version");
    resp::bulk(out, env!("CARGO_PKG_VERSION").as_bytes());
    resp::bulk(out, b"proto");
    resp::int(
        out,
        if protocol == resp::Protocol::Resp3 {
            3
        } else {
            2
        },
    );
    resp::bulk(out, b"id");
    resp::int(out, state.client_id() as i64);
    resp::bulk(out, b"mode");
    resp::bulk(
        out,
        if cx.cluster.is_some() {
            b"cluster"
        } else {
            b"standalone"
        },
    );
    resp::bulk(out, b"role");
    resp::bulk(
        out,
        if cx.repl.is_replica() {
            b"slave"
        } else {
            b"master"
        },
    );
    resp::bulk(out, b"modules");
    resp::array_len(out, 0);
    Ok(())
}

fn client_command(
    args: &[Bytes],
    cx: &Ctx<'_>,
    out: &mut dyn resp::ReplyOutput,
    state: &mut ConnectionState<'_>,
) -> R {
    let subcommand = args
        .get(1)
        .map(|arg| arg.to_ascii_uppercase())
        .unwrap_or_default();
    match subcommand.as_slice() {
        b"ID" => {
            arity(args, args.len() == 2)?;
            resp::int(out, state.client_id() as i64);
        }
        b"GETREDIR" => {
            arity(args, args.len() == 2)?;
            resp::int(out, -1);
        }
        b"GETNAME" => {
            arity(args, args.len() == 2)?;
            if let Some(name) = &state.client_name {
                resp::bulk(out, name.as_bytes());
            } else {
                resp::null(out);
            }
        }
        b"SETNAME" => {
            arity(args, args.len() == 3)?;
            if args[2].is_empty() {
                return Err("ERR Client names cannot be empty".into());
            }
            let name = String::from_utf8_lossy(&args[2]).into_owned();
            state.client_name = Some(name.clone());
            if let Some(entry) = state.client_entry() {
                entry.set_name(Some(name));
            }
            resp::simple(out, "OK");
        }
        b"LIST" => {
            let (type_filter, ids) = parse_client_list_options(args)?;
            let mut clients = cx.metrics.introspection.clients();
            clients.sort_unstable_by_key(|entry| entry.id);
            let mut output = String::new();
            for entry in clients {
                if !ids.is_empty() && !ids.contains(&entry.id) {
                    continue;
                }
                let snapshot = entry.snapshot();
                if type_filter.is_some_and(|kind| !client_matches_type(&entry, &snapshot, kind)) {
                    continue;
                }
                output.push_str(&format_client_info(&entry, &snapshot));
                output.push('\n');
            }
            resp::bulk(out, output.as_bytes());
        }
        b"INFO" => {
            arity(args, args.len() == 2)?;
            let entry = state
                .client_entry()
                .cloned()
                .ok_or_else(|| "ERR client is not registered".to_owned())?;
            let snapshot = entry.snapshot();
            let output = format_client_info(&entry, &snapshot);
            resp::bulk(out, output.as_bytes());
        }
        b"KILL" => client_kill(args, cx, state, out)?,
        b"SETINFO" => client_setinfo(args, state, out)?,
        b"NO-EVICT" => {
            arity(args, args.len() == 3)?;
            state.no_evict = if args[2].eq_ignore_ascii_case(b"ON") {
                true
            } else if args[2].eq_ignore_ascii_case(b"OFF") {
                false
            } else {
                return Err("ERR CLIENT NO-EVICT should be 'ON' or 'OFF'".into());
            };
            resp::simple(out, "OK");
        }
        b"PAUSE" => {
            arity(args, args.len() == 3 || args.len() == 4)?;
            let timeout = int_arg(&args[2])?;
            if timeout < 0 {
                return Err("ERR timeout is negative".into());
            }
            let mode = if args.len() == 3 || args[3].eq_ignore_ascii_case(b"ALL") {
                crate::introspection::PauseMode::All
            } else if args[3].eq_ignore_ascii_case(b"WRITE") {
                crate::introspection::PauseMode::Write
            } else {
                return Err("ERR CLIENT PAUSE mode must be WRITE or ALL".into());
            };
            cx.metrics
                .introspection
                .set_pause(Duration::from_millis(timeout as u64), mode);
            resp::simple(out, "OK");
        }
        b"UNPAUSE" => {
            arity(args, args.len() == 2)?;
            cx.metrics.introspection.unpause();
            resp::simple(out, "OK");
        }
        b"REPLY" => {
            arity(args, args.len() == 3)?;
            if args[2].eq_ignore_ascii_case(b"ON") {
                state.reply_enabled = true;
                state.reply_skip = false;
            } else if args[2].eq_ignore_ascii_case(b"OFF") {
                state.reply_enabled = false;
                state.reply_skip = false;
            } else if args[2].eq_ignore_ascii_case(b"SKIP") {
                state.reply_skip = true;
            } else {
                return Err("ERR syntax error".into());
            }
            resp::simple(out, "OK");
        }
        b"UNBLOCK" => {
            arity(args, args.len() == 3 || args.len() == 4)?;
            let id = u64::try_from(int_arg(&args[2])?).ok();
            let reason = if args.len() == 3 || args[3].eq_ignore_ascii_case(b"TIMEOUT") {
                UnblockReason::Timeout
            } else if args[3].eq_ignore_ascii_case(b"ERROR") {
                UnblockReason::Error
            } else {
                return Err("ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR".into());
            };
            let unblocked = id.is_some_and(|id| {
                cx.metrics
                    .introspection
                    .client(id)
                    .is_some_and(|entry| entry.unblock(reason))
            });
            resp::int(out, i64::from(unblocked));
        }
        b"HELP" => {
            arity(args, args.len() == 2)?;
            emit_client_help(out);
        }
        b"TRACKING" => client_tracking(args, out, state)?,
        b"CACHING" => {
            arity(args, args.len() == 3)?;
            if !state.tracking_enabled
                || !(state.tracking_options.optin || state.tracking_options.optout)
            {
                return Err(
                    "ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT enabled"
                        .into(),
                );
            }
            state.tracking_caching = if args[2].eq_ignore_ascii_case(b"YES") {
                Some(true)
            } else if args[2].eq_ignore_ascii_case(b"NO") {
                Some(false)
            } else {
                return Err("ERR CLIENT CACHING should be 'YES' or 'NO'".into());
            };
            resp::simple(out, "OK");
        }
        b"TRACKINGINFO" => {
            arity(args, args.len() == 2)?;
            resp::map_len(out, 3);
            resp::bulk(out, b"flags");
            let mut flags = Vec::new();
            if state.tracking_enabled {
                flags.push(b"on".as_slice());
            }
            if state.tracking_options.bcast {
                flags.push(b"bcast".as_slice());
            }
            if state.tracking_options.optin {
                flags.push(b"optin".as_slice());
            }
            if state.tracking_options.optout {
                flags.push(b"optout".as_slice());
            }
            if state.tracking_options.noloop {
                flags.push(b"noloop".as_slice());
            }
            resp::set_len(out, flags.len());
            for flag in flags {
                resp::bulk(out, flag);
            }
            resp::bulk(out, b"redirect");
            resp::int(out, state.tracking_options.redirect.unwrap_or(0) as i64);
            resp::bulk(out, b"prefixes");
            resp::array_len(out, state.tracking_options.prefixes.len());
            for prefix in &state.tracking_options.prefixes {
                resp::bulk(out, prefix);
            }
        }
        b"NO-TOUCH" => return Err("ERR unknown subcommand 'NO-TOUCH'. Try CLIENT HELP.".into()),
        _ => {
            let subcommand = String::from_utf8_lossy(args.get(1).map_or(&[][..], AsRef::as_ref));
            return Err(format!(
                "ERR unknown subcommand '{subcommand}'. Try CLIENT HELP."
            ));
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ClientType {
    Normal,
    Master,
    Replica,
    PubSub,
}

fn parse_client_type(value: &[u8]) -> Result<ClientType, String> {
    if value.eq_ignore_ascii_case(b"NORMAL") {
        Ok(ClientType::Normal)
    } else if value.eq_ignore_ascii_case(b"MASTER") {
        Ok(ClientType::Master)
    } else if value.eq_ignore_ascii_case(b"REPLICA") {
        Ok(ClientType::Replica)
    } else if value.eq_ignore_ascii_case(b"PUBSUB") {
        Ok(ClientType::PubSub)
    } else {
        Err(format!(
            "ERR Unknown client type '{}'",
            String::from_utf8_lossy(value)
        ))
    }
}

fn client_matches_type(
    _: &ClientEntry,
    snapshot: &crate::introspection::ClientSnapshot,
    kind: ClientType,
) -> bool {
    match kind {
        ClientType::Normal => snapshot.role_flag.is_none() && !snapshot.flags.starts_with('P'),
        ClientType::Master => snapshot.role_flag == Some('M'),
        ClientType::Replica => snapshot.role_flag == Some('S'),
        ClientType::PubSub => snapshot.sub + snapshot.psub + snapshot.ssub > 0,
    }
}

fn parse_client_list_options(
    args: &[Bytes],
) -> Result<(Option<ClientType>, std::collections::HashSet<u64>), String> {
    let mut type_filter = None;
    let mut ids = std::collections::HashSet::new();
    let mut index = 2;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"TYPE") {
            let value = args.get(index + 1).ok_or("ERR syntax error")?;
            if type_filter.is_some() {
                return Err("ERR syntax error".into());
            }
            type_filter = Some(parse_client_type(value)?);
            index += 2;
        } else if args[index].eq_ignore_ascii_case(b"ID") {
            index += 1;
            let start = index;
            while index < args.len()
                && !args[index].eq_ignore_ascii_case(b"TYPE")
                && !args[index].eq_ignore_ascii_case(b"ID")
            {
                let id =
                    u64::try_from(int_arg(&args[index])?).map_err(|_| "ERR Invalid client ID")?;
                ids.insert(id);
                index += 1;
            }
            if start == index {
                return Err("ERR syntax error".into());
            }
        } else {
            return Err("ERR syntax error".into());
        }
    }
    Ok((type_filter, ids))
}

fn format_client_info(
    entry: &ClientEntry,
    snapshot: &crate::introspection::ClientSnapshot,
) -> String {
    let age = entry.connected_at.elapsed().as_secs();
    let idle = snapshot
        .last_command_at
        .map_or(age, |last| last.elapsed().as_secs());
    format!(
        "id={} addr={} laddr={} fd={} name={} age={} idle={} flags={} db={} sub={} psub={} ssub={} multi={} watch={} qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 rbs=0 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd={} user={} redir={} resp={} lib-name={} lib-ver={}",
        entry.id,
        entry.addr,
        entry.laddr,
        entry.fd,
        snapshot.name.as_deref().unwrap_or(""),
        age,
        idle,
        snapshot.flags,
        snapshot.db,
        snapshot.sub,
        snapshot.psub,
        snapshot.ssub,
        if snapshot.multi == usize::MAX {
            -1
        } else {
            snapshot.multi as i64
        },
        snapshot.watch,
        snapshot.cmd,
        snapshot.user,
        snapshot.redir,
        snapshot.resp,
        snapshot.lib_name.as_deref().unwrap_or(""),
        snapshot.lib_ver.as_deref().unwrap_or("")
    )
}

fn client_kill(
    args: &[Bytes],
    cx: &Ctx<'_>,
    state: &mut ConnectionState<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    arity(args, args.len() >= 3)?;
    if args.len() == 3 {
        let address = &args[2];
        let client = cx
            .metrics
            .introspection
            .clients()
            .into_iter()
            .find(|entry| entry.addr.as_bytes() == address.as_ref())
            .ok_or("ERR No such client")?;
        if client.id == state.client_id() {
            state.close_after_reply = true;
        } else {
            client.kill();
        }
        resp::simple(out, "OK");
        return Ok(());
    }
    let mut ids = std::collections::HashSet::new();
    let mut addr = None;
    let mut laddr = None;
    let mut user = None;
    let mut type_filter = None;
    let mut max_age = None;
    let mut skip_self = true;
    let mut index = 2;
    while index < args.len() {
        let option = args[index].to_ascii_uppercase();
        index += 1;
        let value = args.get(index).ok_or("ERR syntax error")?;
        index += 1;
        match option.as_slice() {
            b"ID" => {
                let id = u64::try_from(int_arg(value)?).map_err(|_| "ERR Invalid client ID")?;
                ids.insert(id);
            }
            b"ADDR" => addr = Some(value.clone()),
            b"LADDR" => laddr = Some(value.clone()),
            b"USER" => user = Some(value.clone()),
            b"SKIPME" => {
                skip_self = if value.eq_ignore_ascii_case(b"YES") {
                    true
                } else if value.eq_ignore_ascii_case(b"NO") {
                    false
                } else {
                    return Err("ERR SKIPME options can be 'YES' or 'NO'".into());
                };
            }
            b"TYPE" => type_filter = Some(parse_client_type(value)?),
            b"MAXAGE" => {
                let age = int_arg(value)?;
                if age < 0 {
                    return Err("ERR Invalid maxage value".into());
                }
                max_age = Some(age as u64);
            }
            _ => return Err("ERR syntax error".into()),
        }
    }
    let now = Instant::now();
    let current_id = state.client_id();
    let killed = cx
        .metrics
        .introspection
        .clients()
        .into_iter()
        .filter(|entry| {
            if skip_self && entry.id == current_id {
                return false;
            }
            if !ids.is_empty() && !ids.contains(&entry.id) {
                return false;
            }
            if addr
                .as_ref()
                .is_some_and(|value| value.as_ref() != entry.addr.as_bytes())
            {
                return false;
            }
            if laddr
                .as_ref()
                .is_some_and(|value| value.as_ref() != entry.laddr.as_bytes())
            {
                return false;
            }
            let snapshot = entry.snapshot();
            if user
                .as_ref()
                .is_some_and(|value| value.as_ref() != snapshot.user.as_bytes())
            {
                return false;
            }
            if type_filter.is_some_and(|kind| !client_matches_type(entry, &snapshot, kind)) {
                return false;
            }
            if max_age.is_some_and(|age| now.duration_since(entry.connected_at).as_secs() < age) {
                return false;
            }
            true
        })
        .collect::<Vec<_>>();
    for entry in &killed {
        if entry.id == current_id {
            state.close_after_reply = true;
        } else {
            entry.kill();
        }
    }
    resp::int(out, killed.len() as i64);
    Ok(())
}

fn client_setinfo(
    args: &[Bytes],
    state: &ConnectionState<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    arity(args, args.len() == 4)?;
    let option = args[2].to_ascii_uppercase();
    if !matches!(option.as_slice(), b"LIB-NAME" | b"LIB-VER") {
        return Err(format!(
            "ERR Unrecognized option '{}'",
            String::from_utf8_lossy(&args[2])
        ));
    }
    if args[3].iter().any(|byte| !byte.is_ascii_graphic()) {
        return Err(format!(
            "ERR {} cannot contain spaces, newlines or special characters.",
            String::from_utf8_lossy(&args[2]).to_ascii_uppercase()
        ));
    }
    let value = String::from_utf8_lossy(&args[3]).into_owned();
    if let Some(entry) = state.client_entry() {
        if option == b"LIB-NAME" {
            entry.set_library(Some(value), None);
        } else {
            entry.set_library(None, Some(value));
        }
    }
    resp::simple(out, "OK");
    Ok(())
}

fn emit_client_help(out: &mut dyn resp::ReplyOutput) {
    const HELP: &[&str] = &[
        "CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CACHING (YES|NO)",
        "    Enable/disable tracking of the keys for next command in OPTIN/OPTOUT modes.",
        "GETREDIR",
        "    Return the client ID we are redirecting to when tracking is enabled.",
        "GETNAME",
        "    Return the name of the current connection.",
        "ID",
        "    Return the ID of the current connection.",
        "INFO",
        "    Return information about the current client connection.",
        "KILL <ip:port>",
        "    Kill connection made from <ip:port>.",
        "KILL <option> <value> [<option> <value> [...]]",
        "    Kill connections. Options are:",
        "    * ADDR (<ip:port>|<unixsocket>:0)",
        "      Kill connections made from the specified address",
        "    * LADDR (<ip:port>|<unixsocket>:0)",
        "      Kill connections made to specified local address",
        "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
        "      Kill connections by type.",
        "    * USER <username>",
        "      Kill connections authenticated by <username>.",
        "    * SKIPME (YES|NO)",
        "      Skip killing current connection (default: yes).",
        "    * ID <client-id>",
        "      Kill connections by client id.",
        "    * MAXAGE <maxage>",
        "      Kill connections older than the specified age.",
        "LIST [options ...]",
        "    Return information about client connections. Options:",
        "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
        "      Return clients of specified type.",
        "UNPAUSE",
        "    Stop the current client pause, resuming traffic.",
        "PAUSE <timeout> [WRITE|ALL]",
        "    Suspend all, or just write, clients for <timeout> milliseconds.",
        "REPLY (ON|OFF|SKIP)",
        "    Control the replies sent to the current connection.",
        "SETNAME <name>",
        "    Assign the name <name> to the current connection.",
        "SETINFO <option> <value>",
        "    Set client meta attr. Options are:",
        "    * LIB-NAME: the client lib name.",
        "    * LIB-VER: the client lib version.",
        "UNBLOCK <clientid> [TIMEOUT|ERROR]",
        "    Unblock the specified blocked client.",
        "TRACKING (ON|OFF) [REDIRECT <id>] [BCAST] [PREFIX <prefix> [...]]",
        "         [OPTIN] [OPTOUT] [NOLOOP]",
        "    Control server assisted client side caching.",
        "TRACKINGINFO",
        "    Report tracking status for the current connection.",
        "NO-EVICT (ON|OFF)",
        "    Protect current client connection from eviction.",
        "HELP",
        "    Print this help.",
    ];
    resp::array_len(out, HELP.len());
    for line in HELP {
        resp::bulk(out, line.as_bytes());
    }
}

fn client_tracking(
    args: &[Bytes],
    out: &mut dyn resp::ReplyOutput,
    state: &mut ConnectionState<'_>,
) -> R {
    let mode = args.get(2).ok_or("ERR syntax error")?;
    if mode.eq_ignore_ascii_case(b"OFF") {
        arity(args, args.len() == 3)?;
        if state.tracking_enabled {
            state.store.tracking_unregister(state.client_id);
        }
        state.tracking_enabled = false;
        state.tracking_options = crate::tracking::Options::default();
        state.tracking_caching = None;
        resp::simple(out, "OK");
        return Ok(());
    }
    if !mode.eq_ignore_ascii_case(b"ON") || state.tracking_enabled {
        return Err(if state.tracking_enabled {
            "ERR CLIENT TRACKING is already enabled".into()
        } else {
            "ERR syntax error".into()
        });
    }
    if state.protocol != resp::Protocol::Resp3 {
        return Err("ERR CLIENT TRACKING requires RESP3".into());
    }
    let mut options = crate::tracking::Options::default();
    let mut index = 3;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"REDIRECT") {
            if index + 1 >= args.len() {
                return Err("ERR syntax error".into());
            }
            options.redirect = Some(
                std::str::from_utf8(&args[index + 1])
                    .ok()
                    .and_then(|value| value.parse::<u64>().ok())
                    .ok_or("ERR invalid client ID")?,
            );
            index += 2;
        } else if args[index].eq_ignore_ascii_case(b"BCAST") {
            options.bcast = true;
            index += 1;
        } else if args[index].eq_ignore_ascii_case(b"OPTIN") {
            options.optin = true;
            index += 1;
        } else if args[index].eq_ignore_ascii_case(b"OPTOUT") {
            options.optout = true;
            index += 1;
        } else if args[index].eq_ignore_ascii_case(b"NOLOOP") {
            options.noloop = true;
            index += 1;
        } else if args[index].eq_ignore_ascii_case(b"PREFIX") && index + 1 < args.len() {
            options.prefixes.push(args[index + 1].clone());
            index += 2;
        } else {
            return Err("ERR syntax error".into());
        }
    }
    if options.optin && options.optout {
        return Err("ERR OPTIN and OPTOUT are mutually exclusive".into());
    }
    if options.bcast && (options.optin || options.optout) {
        return Err("ERR BCAST is not compatible with OPTIN or OPTOUT".into());
    }
    if !options.bcast && !options.prefixes.is_empty() {
        return Err("ERR PREFIX option requires BCAST mode".into());
    }
    state.store.tracking_register(
        state.client_id,
        options.clone(),
        state.tracking_sender.clone(),
        state.tracking_disconnect.clone(),
    );
    state.tracking_enabled = true;
    state.tracking_options = options;
    resp::simple(out, "OK");
    Ok(())
}

pub async fn execute_script_offloaded(
    args: Vec<Bytes>,
    shared: Arc<crate::server::Shared>,
    lua_time_limit: Duration,
    lua_maxmemory: usize,
    out: &mut dyn resp::ReplyOutput,
    tally: &mut Tally,
    state: &mut ConnectionState<'_>,
) -> Outcome {
    let pool = lua_script_workers(shared.lua_threads);
    let permit = pool
        .permits
        .clone()
        .acquire_owned()
        .await
        .expect("Lua script semaphore remains open");
    let acl_connection = state.acl_connection.clone();
    let asking = std::mem::replace(&mut state.asking, false);
    let read_only = state.read_only;
    let client_id = state.client_id;
    let tracking_enabled = state.tracking_enabled;
    let tracking_options = state.tracking_options.clone();
    let tracking_caching = state.tracking_caching;
    let protocol = state.protocol;
    let profile = crate::scripting::profile_enabled();
    let profile_seq = profile.then(|| LUA_PROFILE_SEQUENCE.fetch_add(1, Ordering::Relaxed));
    let profile_sample = profile_seq.filter(|seq| *seq < 16 || *seq % 10_000 == 0);
    let submitted = profile_sample.map(|_| Instant::now());
    let (tx, rx) = oneshot::channel();
    if !pool.submit(Box::new(move || {
        let _permit = permit;
        let _offload_guard = LuaScriptOffloadGuard::enter();
        let worker_started = submitted.map(|start| start.elapsed().as_nanos());
        LUA_PROFILE_SAMPLE.with(|sample| sample.set(profile_sample));
        LUA_PROFILE_TXN_NS.with(|txn| txn.set(0));
        let mut worker_state = ConnectionState::new(&shared.store, &shared.acl);
        worker_state.acl_connection = acl_connection;
        worker_state.client_id = client_id;
        worker_state.tracking_owner = false;
        worker_state.tracking_enabled = tracking_enabled;
        worker_state.tracking_options = tracking_options;
        worker_state.tracking_caching = tracking_caching;
        worker_state.protocol = protocol;
        worker_state.asking = asking;
        worker_state.read_only = read_only;
        let mut session = shared.pubsub.session();
        session.set_protocol(protocol);
        let mut cx = Ctx {
            store: &shared.store,
            metrics: &shared.metrics,
            now: Instant::now(),
            persist: shared.persist.as_ref(),
            repl: &shared.repl,
            journal: &shared.journal,
            cluster: shared.cluster.as_deref(),
            pubsub: &shared.pubsub,
            session: &mut session,
            lua_time_limit,
            lua_maxmemory,
        };
        let mut worker_out = BytesMut::new();
        let mut worker_tally = Tally::default();
        let execute_started = Instant::now();
        let outcome = {
            let mut worker_writer = resp::ProtocolWriter::new(&mut worker_out, protocol);
            execute(
                &args,
                &mut cx,
                &mut worker_writer,
                &mut worker_tally,
                &mut worker_state,
            )
        };
        if let (Some(seq), Some(queue_ns)) = (profile_sample, worker_started) {
            let txn_ns = LUA_PROFILE_TXN_NS.with(Cell::get);
            eprintln!(
                "lua_offload_profile seq={seq} queue_ns={queue_ns} txn_ns={txn_ns} execute_ns={}",
                execute_started.elapsed().as_nanos()
            );
        }
        LUA_PROFILE_SAMPLE.with(|sample| sample.set(None));
        let acl_connection = std::mem::take(&mut worker_state.acl_connection);
        let tracking_caching = worker_state.tracking_caching;
        let _ = tx.send((
            outcome,
            worker_out,
            worker_tally,
            acl_connection,
            tracking_caching,
        ));
    })) {
        tally.commands += 1;
        let error = "ERR Lua script worker failed";
        tally.record_error(error);
        resp::error(out, error);
        return Outcome::Continue;
    }
    match rx.await {
        Ok((outcome, reply, worker_tally, acl_connection, tracking_caching)) => {
            state.acl_connection = acl_connection;
            state.tracking_caching = tracking_caching;
            out.buffer().extend_from_slice(&reply);
            tally.commands += worker_tally.commands;
            tally.errors += worker_tally.errors;
            tally.error_prefixes.extend(worker_tally.error_prefixes);
            outcome
        }
        Err(_) => {
            tally.commands += 1;
            let error = "ERR Lua script worker failed";
            tally.record_error(error);
            resp::error(out, error);
            Outcome::Continue
        }
    }
}

fn acl_command(
    args: &[Bytes],
    state: &mut ConnectionState<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    arity(args, args.len() >= 2)?;
    let sub = args[1].to_ascii_uppercase();
    let acl = state.acl;
    match sub.as_slice() {
        b"SETUSER" => {
            arity(args, args.len() >= 3)?;
            let name = std::str::from_utf8(&args[2]).map_err(|_| "ERR invalid user name")?;
            acl.set_user(
                name,
                &args[3..]
                    .iter()
                    .map(|rule| rule.to_vec())
                    .collect::<Vec<_>>(),
            )?;
            resp::simple(out, "OK");
        }
        b"GETUSER" => {
            arity(args, args.len() == 3)?;
            let name = std::str::from_utf8(&args[2]).map_err(|_| "ERR invalid user name")?;
            let Some(details) = acl.details(name) else {
                resp::null_array(out);
                return Ok(());
            };
            let crate::acl::UserDetails {
                flags,
                passwords,
                commands,
                keys,
                channels,
            } = details;
            resp::map_len(out, 6);
            for (label, values) in [("flags", flags), ("passwords", passwords)] {
                resp::bulk(out, label.as_bytes());
                if label == "flags" {
                    resp::set_len(out, values.len());
                } else {
                    resp::array_len(out, values.len());
                }
                for value in values {
                    resp::bulk(out, value.as_bytes());
                }
                if label == "passwords" {
                    resp::bulk(out, b"commands");
                    resp::bulk(out, commands.as_bytes());
                }
            }
            resp::bulk(out, b"keys");
            resp::bulk(out, keys.as_bytes());
            resp::bulk(out, b"channels");
            resp::bulk(out, channels.as_bytes());
            resp::bulk(out, b"selectors");
            resp::array_len(out, 0);
        }
        b"DELUSER" => {
            arity(args, args.len() >= 3)?;
            let mut removed = 0;
            for username in &args[2..] {
                let name = std::str::from_utf8(username).map_err(|_| "ERR invalid user name")?;
                removed += i64::from(acl.del_user(name));
            }
            resp::int(out, removed);
        }
        b"USERS" => {
            arity(args, args.len() == 2)?;
            let users = acl.users();
            resp::array_len(out, users.len());
            for (name, _) in users {
                resp::bulk(out, name.as_bytes());
            }
        }
        b"LIST" => {
            arity(args, args.len() == 2)?;
            let lines = acl.list_lines();
            resp::array_len(out, lines.len());
            for line in lines {
                resp::bulk(out, line.as_bytes());
            }
        }
        b"WHOAMI" => {
            arity(args, args.len() == 2)?;
            resp::bulk(
                out,
                crate::acl::Acl::username(&state.acl_connection).as_bytes(),
            );
        }
        b"CAT" => {
            arity(args, args.len() == 2 || args.len() == 3)?;
            let category = args
                .get(2)
                .map(|value| String::from_utf8_lossy(value).into_owned());
            let items = acl.categories(category.as_deref())?;
            resp::array_len(out, items.len());
            for item in items {
                resp::bulk(out, item.as_bytes());
            }
        }
        b"LOG" => {
            arity(args, args.len() == 2 || args.len() == 3)?;
            if args
                .get(2)
                .is_some_and(|value| value.eq_ignore_ascii_case(b"RESET"))
            {
                acl.log_reset();
                resp::simple(out, "OK");
                return Ok(());
            }
            let limit = args
                .get(2)
                .map(|value| int_arg(value))
                .transpose()?
                .unwrap_or(10)
                .max(0) as usize;
            let entries = acl
                .log_entries()
                .into_iter()
                .rev()
                .take(limit)
                .collect::<Vec<_>>();
            resp::array_len(out, entries.len());
            for (reason, object, username, context, client_info, count, age) in entries {
                resp::array_len(out, 14);
                for (key, value) in [
                    ("reason", reason.as_str()),
                    ("object", object.as_str()),
                    ("username", username.as_str()),
                    ("context", context.as_str()),
                    ("client-info", client_info.as_str()),
                ] {
                    resp::bulk(out, key.as_bytes());
                    resp::bulk(out, value.as_bytes());
                }
                resp::bulk(out, b"count");
                resp::int(out, count as i64);
                resp::bulk(out, b"age-seconds");
                resp::int(out, age as i64);
            }
        }
        b"DRYRUN" => {
            arity(args, args.len() >= 4)?;
            let username = std::str::from_utf8(&args[2]).map_err(|_| "ERR invalid user name")?;
            let command = args[3].to_ascii_uppercase();
            let command_name = String::from_utf8_lossy(&command).to_ascii_lowercase();
            let keys = command_keys(&command, &args[3..]).0;
            let accesses = keys
                .iter()
                .map(|key| {
                    (
                        key.as_ref(),
                        crate::acl::command_key_access(&command, &args[3..], key),
                    )
                })
                .collect::<Vec<_>>();
            match acl.check_user(username, &command_name, &accesses) {
                Ok(()) => resp::simple(out, "OK"),
                Err(error) => {
                    if let Some(message) = error.strip_prefix("NOPERM ") {
                        resp::bulk(out, message.as_bytes());
                    } else {
                        return Err(error);
                    }
                }
            }
        }
        b"SAVE" => {
            arity(args, args.len() == 2)?;
            acl.save()?;
            resp::simple(out, "OK");
        }
        b"LOAD" => {
            arity(args, args.len() == 2)?;
            acl.load()?;
            resp::simple(out, "OK");
        }
        b"GENPASS" => {
            arity(args, args.len() == 2 || args.len() == 3)?;
            let bits = args
                .get(2)
                .map(|value| int_arg(value))
                .transpose()?
                .unwrap_or(256);
            if !(1..=4096).contains(&bits) {
                return Err("ERR bits must be between 1 and 4096".into());
            }
            let bytes = (bits as usize).div_ceil(8);
            let mut random = vec![0u8; bytes];
            std::fs::File::open("/dev/urandom")
                .and_then(|mut file| std::io::Read::read_exact(&mut file, &mut random))
                .map_err(|_| "ERR unable to generate a password")?;
            let mut password = String::with_capacity((bits as usize).div_ceil(4));
            for byte in random {
                password.push_str(&format!("{byte:02x}"));
            }
            password.truncate((bits as usize).div_ceil(4));
            resp::bulk(out, password.as_bytes());
        }
        _ => return Err("ERR Unknown subcommand or wrong number of arguments for ACL".into()),
    }
    Ok(())
}

pub fn authorize_acl(
    args: &[Bytes],
    state: &mut ConnectionState<'_>,
    context: &'static str,
) -> Result<(), String> {
    let Some(name) = args.first() else {
        return Ok(());
    };
    let normalized = name.to_ascii_uppercase();
    let command = acl_command_name(&normalized, args);
    if command == "auth" || command == "reset" {
        return Ok(());
    }
    let keys = command_keys(&normalized, args).0;
    let accesses = keys
        .iter()
        .map(|key| {
            (
                key.as_ref(),
                crate::acl::command_key_access(&normalized, args, key),
            )
        })
        .collect::<Vec<_>>();
    state
        .acl
        .authorize(&mut state.acl_connection, &command, &accesses, context)?;
    let channels = match normalized.as_slice() {
        b"PUBLISH" if args.len() > 1 => vec![args[1].as_ref()],
        b"SUBSCRIBE" | b"UNSUBSCRIBE" | b"PSUBSCRIBE" | b"PUNSUBSCRIBE" => {
            args.iter().skip(1).map(AsRef::as_ref).collect()
        }
        _ => Vec::new(),
    };
    if !channels.is_empty() {
        state
            .acl
            .authorize_channels(&mut state.acl_connection, &channels)?;
    }
    Ok(())
}

fn acl_command_name(name: &[u8], args: &[Bytes]) -> String {
    let command = String::from_utf8_lossy(name).to_ascii_lowercase();
    if matches!(name, b"CLIENT" | b"CONFIG" | b"SLOWLOG") {
        if let Some(subcommand) = args.get(1) {
            return format!(
                "{command}|{}",
                String::from_utf8_lossy(subcommand).to_ascii_lowercase()
            );
        }
    }
    command
}

fn cluster_command_slot(
    name: &[u8],
    args: &[Bytes],
    cx: &Ctx<'_>,
    state: &mut ConnectionState<'_>,
    asking: bool,
    queueing: bool,
    read_only: bool,
) -> Result<Option<u16>, String> {
    if cx.cluster.is_some() && matches!(name, b"SORT" | b"SORT_RO") {
        validate_sort_cluster_patterns(args)?;
    }
    if let Some(key) = single_command_key(name, args) {
        let slot = crate::cluster::key_slot(key);
        if !queueing {
            cluster_route_keys(
                cx,
                state,
                std::slice::from_ref(key),
                slot,
                asking,
                name,
                read_only,
            )?;
        }
        return Ok(Some(slot));
    }
    let (keys, _) = command_keys(name, args);
    let Some(first) = keys.first() else {
        return Ok(None);
    };
    let slot = crate::cluster::key_slot(first);
    if keys
        .iter()
        .skip(1)
        .any(|key| crate::cluster::key_slot(key) != slot)
    {
        return Err("CROSSSLOT Keys in request don't hash to the same slot".into());
    }
    if !queueing {
        cluster_route_keys(cx, state, &keys, slot, asking, name, read_only)?;
    }
    Ok(Some(slot))
}

fn sort_pattern_slot(pattern: &[u8], source_slot: u16) -> bool {
    let key_pattern = pattern
        .windows(2)
        .position(|window| window == b"->")
        .map_or(pattern, |arrow| &pattern[..arrow]);
    if !key_pattern.contains(&b'*') {
        return crate::cluster::key_slot(key_pattern) == source_slot;
    }
    let Some(open) = key_pattern.iter().position(|byte| *byte == b'{') else {
        return false;
    };
    let Some(relative_close) = key_pattern[open + 1..]
        .iter()
        .position(|byte| *byte == b'}')
    else {
        return false;
    };
    let close = open + 1 + relative_close;
    if close == open + 1 || key_pattern[open + 1..close].contains(&b'*') {
        return false;
    }
    crate::cluster::key_slot(key_pattern) == source_slot
}

fn validate_sort_cluster_patterns(args: &[Bytes]) -> Result<(), String> {
    let Ok(options) = parse_sort_args(&args[0].to_ascii_uppercase(), args) else {
        return Ok(());
    };
    let source_slot = args.get(1).map_or(0, |key| crate::cluster::key_slot(key));
    if options.by.as_ref().is_some_and(|pattern| {
        !pattern.eq_ignore_ascii_case(b"nosort") && !sort_pattern_slot(pattern, source_slot)
    }) {
        return Err("ERR BY option of SORT denied in Cluster mode when keys formed by the pattern may be in different slots.".into());
    }
    if options
        .gets
        .iter()
        .any(|pattern| pattern.as_ref() != b"#" && !sort_pattern_slot(pattern, source_slot))
    {
        return Err("ERR GET option of SORT denied in Cluster mode when keys formed by the pattern may be in different slots.".into());
    }
    Ok(())
}

fn single_command_key<'a>(name: &[u8], args: &'a [Bytes]) -> Option<&'a Bytes> {
    if args.len() == 2 && matches!(name, b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET" | b"WATCH") {
        return args.get(1);
    }
    if name == b"MSET" && args.len() == 3 {
        return args.get(1);
    }
    if args.len() == 3 && matches!(name, b"BLPOP" | b"BRPOP" | b"BZPOPMIN" | b"BZPOPMAX") {
        return args.get(1);
    }
    if name == b"MIGRATE" {
        return args.get(3).filter(|key| !key.is_empty());
    }
    matches!(
        name,
        b"SET"
            | b"GET"
            | b"INCR"
            | b"DECR"
            | b"INCRBY"
            | b"DECRBY"
            | b"EXPIRE"
            | b"PEXPIRE"
            | b"PERSIST"
            | b"TTL"
            | b"PTTL"
            | b"TYPE"
            | b"HSET"
            | b"HSETNX"
            | b"HGET"
            | b"HMGET"
            | b"HDEL"
            | b"HLEN"
            | b"HEXISTS"
            | b"HGETALL"
            | b"HKEYS"
            | b"HVALS"
            | b"HSTRLEN"
            | b"HINCRBY"
            | b"HINCRBYFLOAT"
            | b"LPUSH"
            | b"RPUSH"
            | b"LPUSHX"
            | b"RPUSHX"
            | b"LPOP"
            | b"RPOP"
            | b"LLEN"
            | b"LRANGE"
            | b"LINDEX"
            | b"LSET"
            | b"LTRIM"
            | b"LREM"
            | b"ZADD"
            | b"ZINCRBY"
            | b"ZREM"
            | b"ZCARD"
            | b"ZSCORE"
            | b"ZMSCORE"
            | b"ZRANK"
            | b"ZREVRANK"
            | b"ZCOUNT"
            | b"ZLEXCOUNT"
            | b"ZRANGE"
            | b"ZRANGEBYSCORE"
            | b"ZREVRANGEBYSCORE"
            | b"ZRANGEBYLEX"
            | b"ZREVRANGEBYLEX"
            | b"ZREVRANGE"
            | b"ZPOPMIN"
            | b"ZPOPMAX"
            | b"ZREMRANGEBYSCORE"
            | b"ZREMRANGEBYRANK"
            | b"ZREMRANGEBYLEX"
            | b"DUMP"
            | b"RESTORE"
    )
    .then(|| args.get(1))
    .flatten()
}

fn cluster_route_keys(
    cx: &Ctx<'_>,
    state: &mut ConnectionState<'_>,
    keys: &[Bytes],
    slot: u16,
    asking: bool,
    command: &[u8],
    read_only: bool,
) -> Result<(), String> {
    let Some(cluster) = cx.cluster else {
        return Ok(());
    };
    if keys.is_empty() {
        return Ok(());
    }
    let view = cluster.view_for(&mut state.cluster_view);
    let Some(owner) = view.owner(slot) else {
        return Err("CLUSTERDOWN Hash slot not served".into());
    };
    if cx.repl.is_replica() {
        if read_only && is_readonly_command(command) {
            return Ok(());
        }
        if let Some((host, port)) = cx.repl.master_addr() {
            return Err(format!("MOVED {slot} {host}:{port}"));
        }
    }
    if view.importing(slot) {
        if asking {
            return Ok(());
        }
        return Err(format!("MOVED {slot} {}", owner.addr()));
    }
    if owner.id != view.my_id() {
        return Err(format!("MOVED {slot} {}", owner.addr()));
    }
    if let Some(target) = view.migrating_to(slot) {
        let exists = cx.store.exists(keys, cx.now) as usize;
        if exists == keys.len() {
            return Ok(());
        }
        if keys.len() > 1 {
            return Err("TRYAGAIN Multiple keys request during rehashing of slot".into());
        }
        return Err(format!("ASK {slot} {}", target.addr()));
    }
    Ok(())
}

fn is_readonly_command(command: &[u8]) -> bool {
    matches!(
        command,
        b"EVAL_RO"
            | b"EVALSHA_RO"
            | b"GET"
            | b"SCAN"
            | b"MGET"
            | b"STRLEN"
            | b"GETRANGE"
            | b"SUBSTR"
            | b"LCS"
            | b"GETBIT"
            | b"BITCOUNT"
            | b"BITPOS"
            | b"BITFIELD_RO"
            | b"PFCOUNT"
            | b"EXISTS"
            | b"TTL"
            | b"PTTL"
            | b"TYPE"
            | b"EXPIRETIME"
            | b"PEXPIRETIME"
            | b"TOUCH"
            | b"OBJECT"
            | b"HGET"
            | b"HMGET"
            | b"HLEN"
            | b"HEXISTS"
            | b"HGETALL"
            | b"HKEYS"
            | b"HVALS"
            | b"HSTRLEN"
            | b"HSCAN"
            | b"SISMEMBER"
            | b"SMISMEMBER"
            | b"SMEMBERS"
            | b"SCARD"
            | b"SRANDMEMBER"
            | b"SINTER"
            | b"SINTERCARD"
            | b"SUNION"
            | b"SDIFF"
            | b"SSCAN"
            | b"LLEN"
            | b"LRANGE"
            | b"LINDEX"
            | b"LPOS"
            | b"ZCARD"
            | b"ZSCORE"
            | b"ZMSCORE"
            | b"ZRANK"
            | b"ZREVRANK"
            | b"ZCOUNT"
            | b"ZLEXCOUNT"
            | b"ZRANGE"
            | b"ZRANGEBYSCORE"
            | b"ZREVRANGEBYSCORE"
            | b"ZRANGEBYLEX"
            | b"ZREVRANGEBYLEX"
            | b"ZREVRANGE"
            | b"ZUNION"
            | b"ZINTER"
            | b"ZDIFF"
            | b"ZINTERCARD"
            | b"ZRANDMEMBER"
            | b"HRANDFIELD"
            | b"SORT_RO"
            | b"XLEN"
            | b"XRANGE"
            | b"XREVRANGE"
            | b"XREAD"
            | b"XPENDING"
            | b"XINFO"
            | b"ZSCAN"
            | b"DUMP"
            | b"WATCH"
    )
}

fn cluster_command(args: &[Bytes], cx: &Ctx<'_>, out: &mut dyn resp::ReplyOutput) -> R {
    let cluster = cx.cluster.ok_or("ERR cluster mode is disabled")?;
    let subcommand = args.get(1).map(|arg| arg.to_ascii_uppercase());
    match subcommand.as_deref() {
        Some(b"KEYSLOT") => {
            arity(args, args.len() == 3)?;
            resp::int(out, i64::from(crate::cluster::key_slot(&args[2])));
        }
        Some(b"MYID") => {
            arity(args, args.len() == 2)?;
            resp::bulk(out, cluster.my_id().as_bytes());
        }
        Some(b"NODES") => {
            arity(args, args.len() == 2)?;
            resp::bulk(out, cluster.nodes_text().as_bytes());
        }
        Some(b"SLOTS") => {
            arity(args, args.len() == 2)?;
            let ranges = cluster.slot_ranges();
            resp::array_len(out, ranges.len());
            for (start, end, node) in ranges {
                resp::array_len(out, 3);
                resp::int(out, i64::from(start));
                resp::int(out, i64::from(end));
                resp::array_len(out, 3);
                resp::bulk(out, node.host.as_bytes());
                resp::int(out, i64::from(node.port));
                resp::bulk(out, node.id.as_bytes());
            }
        }
        Some(b"COUNTKEYSINSLOT") => {
            arity(args, args.len() == 3)?;
            let slot = cluster_slot_arg(&args[2])?;
            let count = cx
                .store
                .count_keys_in_slot(slot)
                .ok_or("ERR cluster slot index is disabled")?;
            resp::int(out, i64::from(count));
        }
        Some(b"GETKEYSINSLOT") => {
            arity(args, args.len() == 4)?;
            let slot = cluster_slot_arg(&args[2])?;
            let count = int_arg(&args[3])?;
            if count < 0 {
                return Err("ERR value is out of range, must be positive".into());
            }
            let keys = cx
                .store
                .keys_in_slot(slot, count as usize)
                .ok_or("ERR cluster slot index is disabled")?;
            resp::array_len(out, keys.len());
            for key in keys {
                resp::bulk(out, &key);
            }
        }
        Some(b"INFO") => {
            arity(args, args.len() == 2)?;
            let assigned = cluster.assigned_count();
            let state = if assigned == crate::cluster::SLOT_COUNT {
                "ok"
            } else {
                "fail"
            };
            let cluster_size = cluster.cluster_size();
            let info = format!(
                "cluster_state:{state}\r\ncluster_slots_assigned:{assigned}\r\ncluster_slots_ok:{assigned}\r\ncluster_slots_pfail:0\r\ncluster_slots_fail:{}\r\ncluster_known_nodes:{}\r\ncluster_size:{cluster_size}\r\ncluster_current_epoch:{}\r\n",
                crate::cluster::SLOT_COUNT - assigned,
                cluster.nodes().len(),
                cluster.epoch()
            );
            resp::bulk(out, info.as_bytes());
        }
        Some(b"SETCONFIG") => {
            arity(args, args.len() == 4)?;
            let epoch =
                u64::try_from(int_arg(&args[2])?).map_err(|_| "ERR invalid config epoch")?;
            cluster.set_config(epoch, &args[3])?;
            resp::simple(out, "OK");
        }
        Some(b"SETSLOT") => {
            if args
                .get(2)
                .is_some_and(|arg| arg.eq_ignore_ascii_case(b"BATCH"))
            {
                arity(args, args.len() >= 6)?;
                let action = String::from_utf8_lossy(&args[3]).to_ascii_uppercase();
                let node = std::str::from_utf8(&args[4]).unwrap_or("");
                let slots = args[5..]
                    .iter()
                    .map(|arg| cluster_slot_arg(arg))
                    .collect::<Result<Vec<_>, _>>()?;
                cluster.set_slots(&slots, &action, Some(node))?;
            } else {
                arity(args, args.len() == 4 || args.len() == 5)?;
                let slot = cluster_slot_arg(&args[2])?;
                let action = String::from_utf8_lossy(&args[3]).to_ascii_uppercase();
                let node = args
                    .get(4)
                    .map(|arg| std::str::from_utf8(arg).unwrap_or(""));
                cluster.set_slot(slot, &action, node)?;
            }
            resp::simple(out, "OK");
        }
        _ => {
            return Err("ERR unknown subcommand or wrong number of arguments for 'cluster'".into())
        }
    }
    Ok(())
}

fn cluster_slot_arg(arg: &[u8]) -> Result<u16, String> {
    let slot = int_arg(arg)?;
    u16::try_from(slot)
        .ok()
        .filter(|slot| usize::from(*slot) < crate::cluster::SLOT_COUNT)
        .ok_or_else(|| "ERR invalid or out of range slot".into())
}

pub fn is_blocking_command(args: &[Bytes]) -> bool {
    let Some(name) = args.first() else {
        return false;
    };
    if name.eq_ignore_ascii_case(b"BLPOP")
        || name.eq_ignore_ascii_case(b"BRPOP")
        || name.eq_ignore_ascii_case(b"BLMOVE")
        || name.eq_ignore_ascii_case(b"BZPOPMIN")
        || name.eq_ignore_ascii_case(b"BZPOPMAX")
        || name.eq_ignore_ascii_case(b"BLMPOP")
        || name.eq_ignore_ascii_case(b"BZMPOP")
        || name.eq_ignore_ascii_case(b"MIGRATE")
    {
        return true;
    }
    if !name.eq_ignore_ascii_case(b"XREAD") && !name.eq_ignore_ascii_case(b"XREADGROUP") {
        return false;
    }
    let option_start = if name.eq_ignore_ascii_case(b"XREADGROUP") {
        4
    } else {
        1
    };
    args.iter()
        .skip(option_start)
        .take_while(|arg| !arg.eq_ignore_ascii_case(b"STREAMS"))
        .any(|arg| arg.eq_ignore_ascii_case(b"BLOCK"))
}

fn parse_blocking_stream_options(
    args: &[Bytes],
    option_start: usize,
    is_group: bool,
) -> Result<(Option<usize>, Option<Duration>, usize, bool), String> {
    let Some(streams_at) = args
        .iter()
        .enumerate()
        .skip(option_start)
        .find_map(|(index, arg)| arg.eq_ignore_ascii_case(b"STREAMS").then_some(index))
    else {
        return Err("ERR syntax error".into());
    };
    let mut count = None;
    let mut timeout = None;
    let mut has_block = false;
    let mut noack = false;
    let mut index = option_start;
    while index < streams_at {
        if args[index].eq_ignore_ascii_case(b"COUNT") && count.is_none() {
            count = Some(stream_count(
                args.get(index + 1).ok_or("ERR syntax error")?,
            )?);
            index += 2;
        } else if args[index].eq_ignore_ascii_case(b"BLOCK") && !has_block {
            timeout = stream_block_timeout(args.get(index + 1).ok_or("ERR syntax error")?)?;
            has_block = true;
            index += 2;
        } else if is_group && args[index].eq_ignore_ascii_case(b"NOACK") && !noack {
            noack = true;
            index += 1;
        } else {
            return Err("ERR syntax error".into());
        }
    }
    if !has_block {
        return Err("ERR syntax error".into());
    }
    Ok((count, timeout, streams_at, noack))
}

fn emit_blocked_stream_read(
    out: &mut dyn resp::ReplyOutput,
    entries: &crate::store::StreamReadEntries,
) {
    resp::map_len_with_legacy_pairs(out, entries.len());
    for (key, stream_entries) in entries {
        resp::map_key_with_legacy_pair(out, key);
        emit_stream_entries(out, stream_entries);
    }
}

fn create_blocking_stream_group_consumers(
    store: &Store,
    keys: &[Bytes],
    group: &Bytes,
    consumer: &Bytes,
    now: Instant,
    now_ms: u64,
) -> Result<Vec<Bytes>, String> {
    let mut txn = store.txn(keys, false);
    let mut created = Vec::new();
    for key in keys {
        if txn
            .stream_create_consumer(key, group, consumer.clone(), now_ms, now)
            .map_err(|error| group_error(error, key, group))?
        {
            created.push(key.clone());
        }
    }
    Ok(created)
}

fn parse_multipop_args(
    args: &[Bytes],
    blocking: bool,
    sorted_set: bool,
) -> Result<(Option<Duration>, Vec<Bytes>, ListSide, usize), String> {
    let numkeys_at = if blocking { 2 } else { 1 };
    arity(args, args.len() >= numkeys_at + 3)?;
    let timeout = if blocking {
        blocking_timeout(&args[1])?
    } else {
        None
    };
    let numkeys = int_arg(&args[numkeys_at]).map_err(|_| "ERR numkeys should be greater than 0")?;
    if numkeys <= 0 {
        return Err("ERR numkeys should be greater than 0".into());
    }
    let numkeys = usize::try_from(numkeys).map_err(|_| "ERR value is out of range")?;
    let keys_at = numkeys_at + 1;
    let direction_at = keys_at
        .checked_add(numkeys)
        .filter(|end| *end < args.len())
        .ok_or("ERR syntax error")?;
    let direction = &args[direction_at];
    let side = if sorted_set {
        if direction.eq_ignore_ascii_case(b"MIN") {
            ListSide::Left
        } else if direction.eq_ignore_ascii_case(b"MAX") {
            ListSide::Right
        } else {
            return Err("ERR syntax error".into());
        }
    } else {
        list_side(direction)?
    };
    let count = if direction_at + 1 == args.len() {
        1
    } else if direction_at + 3 == args.len()
        && args[direction_at + 1].eq_ignore_ascii_case(b"COUNT")
    {
        let count = int_arg(&args[direction_at + 2])?;
        if count <= 0 {
            return Err("ERR COUNT argument must be greater than 0".into());
        }
        usize::try_from(count).map_err(|_| "ERR value is out of range")?
    } else {
        return Err("ERR syntax error".into());
    };
    Ok((timeout, args[keys_at..direction_at].to_vec(), side, count))
}

struct ListPosArgs {
    rank: i64,
    count: Option<usize>,
    maxlen: Option<usize>,
}

fn parse_lpos_args(args: &[Bytes]) -> Result<ListPosArgs, String> {
    arity(args, args.len() >= 3)?;
    let mut parsed = ListPosArgs {
        rank: 1,
        count: None,
        maxlen: None,
    };
    let mut seen_rank = false;
    let mut seen_count = false;
    let mut seen_maxlen = false;
    let mut index = 3;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"RANK") && !seen_rank {
            parsed.rank = int_arg(args.get(index + 1).ok_or("ERR syntax error")?)?;
            if parsed.rank == 0 {
                return Err(
                    "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list"
                        .into(),
                );
            }
            seen_rank = true;
            index += 2;
        } else if args[index].eq_ignore_ascii_case(b"COUNT") && !seen_count {
            let count = int_arg(args.get(index + 1).ok_or("ERR syntax error")?)?;
            if count < 0 {
                return Err("ERR COUNT can't be negative".into());
            }
            parsed.count = Some(usize::try_from(count).map_err(|_| "ERR value is out of range")?);
            seen_count = true;
            index += 2;
        } else if args[index].eq_ignore_ascii_case(b"MAXLEN") && !seen_maxlen {
            let maxlen = int_arg(args.get(index + 1).ok_or("ERR syntax error")?)?;
            if maxlen < 0 {
                return Err("ERR MAXLEN can't be negative".into());
            }
            parsed.maxlen = Some(usize::try_from(maxlen).map_err(|_| "ERR value is out of range")?);
            seen_maxlen = true;
            index += 2;
        } else {
            return Err("ERR syntax error".into());
        }
    }
    Ok(parsed)
}

#[derive(Clone, Copy)]
enum ZAggregate {
    Sum,
    Min,
    Max,
}

struct ZMultiArgs {
    destination: Option<Bytes>,
    keys: Vec<Bytes>,
    weights: Vec<f64>,
    aggregate: ZAggregate,
    with_scores: bool,
}

fn parse_zmulti_args(name: &[u8], args: &[Bytes]) -> Result<ZMultiArgs, String> {
    let is_store = matches!(name, b"ZUNIONSTORE" | b"ZINTERSTORE" | b"ZDIFFSTORE");
    arity(args, args.len() >= if is_store { 4 } else { 3 })?;
    let numkeys_at = if is_store { 2 } else { 1 };
    let numkeys = int_arg(&args[numkeys_at])?;
    if numkeys <= 0 {
        return Err("ERR numkeys should be greater than 0".into());
    }
    let numkeys = usize::try_from(numkeys).map_err(|_| "ERR value is out of range")?;
    let keys_at = numkeys_at + 1;
    let options_at = keys_at
        .checked_add(numkeys)
        .filter(|end| *end <= args.len())
        .ok_or("ERR syntax error")?;
    let is_diff = matches!(name, b"ZDIFF" | b"ZDIFFSTORE");
    let mut parsed = ZMultiArgs {
        destination: is_store.then(|| args[1].clone()),
        keys: args[keys_at..options_at].to_vec(),
        weights: vec![1.0; numkeys],
        aggregate: ZAggregate::Sum,
        with_scores: false,
    };
    let mut seen_weights = false;
    let mut seen_aggregate = false;
    let mut seen_scores = false;
    let mut index = options_at;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"WEIGHTS") && !seen_weights && !is_diff {
            if args.len() < index + 1 + numkeys {
                return Err("ERR syntax error".into());
            }
            parsed.weights.clear();
            for value in &args[index + 1..index + 1 + numkeys] {
                let weight = std::str::from_utf8(value)
                    .ok()
                    .and_then(|value| value.parse::<f64>().ok())
                    .filter(|value| !value.is_nan())
                    .ok_or("ERR weight value is not a float")?;
                parsed.weights.push(weight);
            }
            seen_weights = true;
            index += 1 + numkeys;
        } else if args[index].eq_ignore_ascii_case(b"AGGREGATE") && !seen_aggregate && !is_diff {
            parsed.aggregate = match args.get(index + 1).map(Bytes::as_ref) {
                Some(value) if value.eq_ignore_ascii_case(b"SUM") => ZAggregate::Sum,
                Some(value) if value.eq_ignore_ascii_case(b"MIN") => ZAggregate::Min,
                Some(value) if value.eq_ignore_ascii_case(b"MAX") => ZAggregate::Max,
                _ => return Err("ERR syntax error".into()),
            };
            seen_aggregate = true;
            index += 2;
        } else if args[index].eq_ignore_ascii_case(b"WITHSCORES") && !seen_scores && !is_store {
            parsed.with_scores = true;
            seen_scores = true;
            index += 1;
        } else {
            return Err("ERR syntax error".into());
        }
    }
    Ok(parsed)
}

struct ZInterCardArgs {
    keys: Vec<Bytes>,
    limit: Option<usize>,
}

fn parse_zintercard_args(args: &[Bytes]) -> Result<ZInterCardArgs, String> {
    arity(args, args.len() >= 3)?;
    let numkeys = int_arg(&args[1])?;
    if numkeys <= 0 {
        return Err("ERR numkeys should be greater than 0".into());
    }
    let numkeys = usize::try_from(numkeys).map_err(|_| "ERR value is out of range")?;
    let options_at = 2usize
        .checked_add(numkeys)
        .filter(|end| *end <= args.len())
        .ok_or("ERR syntax error")?;
    let mut limit = None;
    let mut index = options_at;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"LIMIT") && limit.is_none() && index + 2 == args.len()
        {
            let value = int_arg(&args[index + 1])?;
            if value < 0 {
                return Err("ERR LIMIT can't be negative".into());
            }
            limit = Some(usize::try_from(value).map_err(|_| "ERR value is out of range")?);
            index += 2;
        } else {
            return Err("ERR syntax error".into());
        }
    }
    Ok(ZInterCardArgs {
        keys: args[2..options_at].to_vec(),
        limit,
    })
}

struct RandomArgs {
    count: Option<i64>,
    with_values: bool,
}

fn parse_random_args(name: &[u8], args: &[Bytes]) -> Result<RandomArgs, String> {
    arity(args, args.len() == 2 || args.len() == 3 || args.len() == 4)?;
    let with_keyword = if name == b"HRANDFIELD" {
        b"WITHVALUES".as_slice()
    } else {
        b"WITHSCORES".as_slice()
    };
    let mut parsed = RandomArgs {
        count: None,
        with_values: false,
    };
    if args.len() >= 3 {
        let count = int_arg(&args[2])?;
        if count == i64::MIN {
            return Err("ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807".into());
        }
        parsed.count = Some(count);
    }
    if args.len() == 4 {
        if parsed.count.is_none() || !args[3].eq_ignore_ascii_case(with_keyword) {
            return Err("ERR syntax error".into());
        }
        parsed.with_values = true;
    }
    Ok(parsed)
}

#[derive(Default)]
struct SortArgs {
    by: Option<Bytes>,
    limit: Option<(i64, i64)>,
    gets: Vec<Bytes>,
    descending: bool,
    alpha: bool,
    store: Option<Bytes>,
}

enum ZStoreRange {
    Rank {
        start: i64,
        stop: i64,
    },
    Score {
        min: (f64, bool),
        max: (f64, bool),
    },
    Lex {
        min: Option<(Bytes, bool)>,
        max: Option<(Bytes, bool)>,
    },
}

struct ZRangeStoreArgs {
    destination: Bytes,
    source: Bytes,
    range: ZStoreRange,
    reverse: bool,
    offset: usize,
    limit: Option<usize>,
}

fn parse_zrangestore_args(args: &[Bytes]) -> Result<ZRangeStoreArgs, String> {
    arity(args, args.len() >= 5)?;
    let mut mode = 0;
    let mut reverse = false;
    let mut limit = None;
    let mut offset = 0;
    let mut index = 5;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"BYSCORE") && mode == 0 {
            mode = 1;
        } else if args[index].eq_ignore_ascii_case(b"BYLEX") && mode == 0 {
            mode = 2;
        } else if args[index].eq_ignore_ascii_case(b"REV") && !reverse {
            reverse = true;
        } else if args[index].eq_ignore_ascii_case(b"LIMIT") && limit.is_none() {
            let (parsed_offset, parsed_limit) = zset_limit(
                args.get(index + 1).ok_or("ERR syntax error")?,
                args.get(index + 2).ok_or("ERR syntax error")?,
            )?;
            offset = parsed_offset;
            limit = parsed_limit;
            index += 2;
        } else {
            return Err("ERR syntax error".into());
        }
        index += 1;
    }
    let range = match mode {
        0 => {
            if limit.is_some() {
                return Err("ERR syntax error".into());
            }
            ZStoreRange::Rank {
                start: int_arg(&args[3])?,
                stop: int_arg(&args[4])?,
            }
        }
        1 => {
            let (min, max) = if reverse {
                (&args[4], &args[3])
            } else {
                (&args[3], &args[4])
            };
            ZStoreRange::Score {
                min: zset_score_bound(min)?,
                max: zset_score_bound(max)?,
            }
        }
        _ => {
            let (min, max) = if reverse {
                (&args[4], &args[3])
            } else {
                (&args[3], &args[4])
            };
            ZStoreRange::Lex {
                min: zset_lex_bound(min)?,
                max: zset_lex_bound(max)?,
            }
        }
    };
    Ok(ZRangeStoreArgs {
        destination: args[1].clone(),
        source: args[2].clone(),
        range,
        reverse,
        offset,
        limit,
    })
}

fn parse_sort_args(name: &[u8], args: &[Bytes]) -> Result<SortArgs, String> {
    arity(args, args.len() >= 2)?;
    let mut parsed = SortArgs::default();
    let mut seen_by = false;
    let mut seen_limit = false;
    let mut seen_order = false;
    let mut seen_alpha = false;
    let mut index = 2;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"BY") && !seen_by {
            parsed.by = Some(args.get(index + 1).ok_or("ERR syntax error")?.clone());
            seen_by = true;
            index += 2;
        } else if args[index].eq_ignore_ascii_case(b"LIMIT") && !seen_limit {
            let offset = int_arg(args.get(index + 1).ok_or("ERR syntax error")?)?;
            let count = int_arg(args.get(index + 2).ok_or("ERR syntax error")?)?;
            parsed.limit = Some((offset, count));
            seen_limit = true;
            index += 3;
        } else if args[index].eq_ignore_ascii_case(b"GET") {
            parsed
                .gets
                .push(args.get(index + 1).ok_or("ERR syntax error")?.clone());
            index += 2;
        } else if args[index].eq_ignore_ascii_case(b"ASC") && !seen_order {
            parsed.descending = false;
            seen_order = true;
            index += 1;
        } else if args[index].eq_ignore_ascii_case(b"DESC") && !seen_order {
            parsed.descending = true;
            seen_order = true;
            index += 1;
        } else if args[index].eq_ignore_ascii_case(b"ALPHA") && !seen_alpha {
            parsed.alpha = true;
            seen_alpha = true;
            index += 1;
        } else if args[index].eq_ignore_ascii_case(b"STORE")
            && name == b"SORT"
            && parsed.store.is_none()
        {
            parsed.store = Some(args.get(index + 1).ok_or("ERR syntax error")?.clone());
            index += 2;
        } else {
            return Err("ERR syntax error".into());
        }
    }
    Ok(parsed)
}

fn validate_coverage_command(name: &[u8], args: &[Bytes]) -> R {
    match name {
        b"RENAME" | b"RENAMENX" => arity(args, args.len() == 3),
        b"TOUCH" => arity(args, args.len() >= 2),
        b"OBJECT" => {
            if args.len() == 1 {
                return Err("ERR wrong number of arguments for 'object' command".into());
            }
            let subcommand = args[1].to_ascii_lowercase();
            let expected_arity = match subcommand.as_slice() {
                b"help" => 2,
                b"encoding" | b"refcount" | b"idletime" | b"freq" => 3,
                _ => {
                    return Err(format!(
                        "ERR unknown subcommand '{}'. Try OBJECT HELP.",
                        String::from_utf8_lossy(&args[1])
                    ));
                }
            };
            if args.len() == expected_arity {
                Ok(())
            } else {
                let name = String::from_utf8_lossy(&subcommand).to_ascii_lowercase();
                Err(format!(
                    "ERR wrong number of arguments for 'object|{name}' command"
                ))
            }
        }
        b"EXPIRETIME" | b"PEXPIRETIME" => arity(args, args.len() == 2),
        b"LINSERT" => {
            arity(args, args.len() == 5)?;
            if args[2].eq_ignore_ascii_case(b"BEFORE") || args[2].eq_ignore_ascii_case(b"AFTER") {
                Ok(())
            } else {
                Err("ERR syntax error".into())
            }
        }
        b"LPOS" => parse_lpos_args(args).map(|_| ()),
        b"LMPOP" | b"BLMPOP" => parse_multipop_args(args, name == b"BLMPOP", false).map(|_| ()),
        b"ZMPOP" | b"BZMPOP" => parse_multipop_args(args, name == b"BZMPOP", true).map(|_| ()),
        b"ZUNION" | b"ZINTER" | b"ZDIFF" | b"ZUNIONSTORE" | b"ZINTERSTORE" | b"ZDIFFSTORE" => {
            parse_zmulti_args(name, args).map(|_| ())
        }
        b"ZINTERCARD" => parse_zintercard_args(args).map(|_| ()),
        b"ZRANDMEMBER" | b"HRANDFIELD" => parse_random_args(name, args).map(|_| ()),
        b"ZRANGESTORE" => parse_zrangestore_args(args).map(|_| ()),
        b"SORT" | b"SORT_RO" => parse_sort_args(name, args).map(|_| ()),
        _ => Err("ERR syntax error".into()),
    }
}

fn execute_coverage_command(
    name: &[u8],
    args: &[Bytes],
    cx: &Ctx<'_>,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    validate_coverage_command(name, args)?;
    match name {
        b"RENAME" | b"RENAMENX" => execute_rename(name, args, cx, txn, out),
        b"TOUCH" => {
            let count = txn.touch(&args[1..], cx.now);
            resp::int(out, count as i64);
            Ok(())
        }
        b"OBJECT" => execute_object(args, cx.now, txn, out),
        b"EXPIRETIME" | b"PEXPIRETIME" => {
            match txn.expiration_ms(&args[1], cx.now) {
                None => resp::int(out, -2),
                Some(None) => resp::int(out, -1),
                Some(Some(expires_at)) if name == b"EXPIRETIME" => {
                    let expires_at = expires_at / 1000 + u64::from(expires_at % 1000 >= 500);
                    resp::int(out, expires_at as i64)
                }
                Some(Some(expires_at)) => resp::int(out, expires_at as i64),
            }
            Ok(())
        }
        b"LINSERT" => execute_linsert(args, cx, txn, out),
        b"LPOS" => execute_lpos(args, cx.now, txn, out),
        b"LMPOP" | b"BLMPOP" => execute_lmpop(name, args, cx, txn, out),
        b"ZUNION" | b"ZINTER" | b"ZDIFF" | b"ZUNIONSTORE" | b"ZINTERSTORE" | b"ZDIFFSTORE" => {
            execute_zmulti(name, args, cx, txn, out)
        }
        b"ZINTERCARD" => execute_zintercard(args, cx.now, txn, out),
        b"ZRANGESTORE" => execute_zrangestore(args, cx, txn, out),
        b"ZRANDMEMBER" => execute_zrandmember(args, cx.now, txn, out),
        b"ZMPOP" | b"BZMPOP" => execute_zmpop(name, args, cx, txn, out),
        b"HRANDFIELD" => execute_hrandfield(args, cx.now, txn, out),
        b"SORT" | b"SORT_RO" => execute_sort(name, args, cx, txn, out),
        _ => Err("ERR syntax error".into()),
    }
}

fn execute_rename(
    name: &[u8],
    args: &[Bytes],
    cx: &Ctx<'_>,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let src = &args[1];
    let dst = &args[2];
    let Some((value, expires_at, _)) = txn.object_info(src, cx.now) else {
        return Err("ERR no such key".into());
    };
    if src == dst {
        if name == b"RENAMENX" {
            resp::int(out, 0);
        } else {
            resp::simple(out, "OK");
        }
        return Ok(());
    }
    if name == b"RENAMENX" && txn.exists(std::slice::from_ref(dst), cx.now) != 0 {
        resp::int(out, 0);
        return Ok(());
    }
    let destination_created = txn.exists(std::slice::from_ref(dst), cx.now) == 0;
    txn.del(std::slice::from_ref(src), cx.now);
    txn.replace_value(dst.clone(), value, expires_at, cx.now)
        .map_err(store_err)?;
    if destination_created {
        notify_new_key(cx.store, dst);
    }
    cx.store
        .notify_keyspace_event(crate::notify::CLASS_GENERIC, b"rename_from", src);
    cx.store
        .notify_keyspace_event(crate::notify::CLASS_GENERIC, b"rename_to", dst);
    if name == b"RENAMENX" {
        resp::int(out, 1);
    } else {
        resp::simple(out, "OK");
    }
    Ok(())
}

fn object_encoding(value: &Value) -> &'static [u8] {
    const DEFAULT_LISTPACK_MAX_BYTES: usize = 8192;
    const LISTPACK_FIXED_BYTES: usize = 7;

    match value {
        Value::Str(value) => {
            if canonical_integer(value) {
                b"int"
            } else if value.len() <= 44 {
                b"embstr"
            } else {
                b"raw"
            }
        }
        Value::Hash(fields) => {
            if fields.len() <= 512
                && fields
                    .iter()
                    .all(|(field, value)| field.len() <= 64 && value.len() <= 64)
            {
                b"listpack"
            } else {
                b"hashtable"
            }
        }
        Value::Set(members) => {
            if members.len() <= 512 && members.iter().all(|member| canonical_integer(member)) {
                b"intset"
            } else if members.len() <= 128 && members.iter().all(|member| member.len() <= 64) {
                b"listpack"
            } else {
                b"hashtable"
            }
        }
        Value::List(elements) => {
            if elements
                .iter()
                .try_fold(LISTPACK_FIXED_BYTES, |size, value| {
                    size.checked_add(value.len())
                })
                .is_some_and(|size| size <= DEFAULT_LISTPACK_MAX_BYTES)
            {
                b"listpack"
            } else {
                b"quicklist"
            }
        }
        Value::ZSet(set) => {
            let members = set.ordered();
            if members.len() <= 128 && members.iter().all(|(member, _)| member.len() <= 64) {
                b"listpack"
            } else {
                b"skiplist"
            }
        }
        Value::Stream(_) => b"stream",
    }
}

fn canonical_integer(value: &[u8]) -> bool {
    std::str::from_utf8(value)
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .is_some_and(|number| number.to_string().as_bytes() == value)
}

fn execute_object(
    args: &[Bytes],
    now: Instant,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    if args[1].eq_ignore_ascii_case(b"HELP") {
        const HELP: [&str; 15] = [
            "OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "ENCODING <key>",
            "    Return the kind of internal representation used in order to store the value",
            "    associated with a <key>.",
            "FREQ <key>",
            "    Return the access frequency index of the <key>. The returned integer is",
            "    proportional to the logarithm of the recent access frequency of the key.",
            "IDLETIME <key>",
            "    Return the idle time of the <key>, that is the approximated number of",
            "    seconds elapsed since the last access to the key.",
            "REFCOUNT <key>",
            "    Return the number of references of the value associated with the specified",
            "    <key>.",
            "HELP",
            "    Print this help.",
        ];
        resp::array_len(out, HELP.len());
        for line in HELP {
            resp::simple(out, line);
        }
        return Ok(());
    }
    let Some((value, _, idle)) = txn.object_info(&args[2], now) else {
        resp::null(out);
        return Ok(());
    };
    match args[1].as_ref().to_ascii_uppercase().as_slice() {
        b"ENCODING" => resp::bulk(out, object_encoding(&value)),
        b"REFCOUNT" => {
            let refcount = match &value {
                Value::Str(value)
                    if std::str::from_utf8(value)
                        .ok()
                        .and_then(|number| number.parse::<i64>().ok())
                        .is_some_and(|number| (0..=9999).contains(&number)) =>
                {
                    i64::from(i32::MAX)
                }
                _ => 1,
            };
            resp::int(out, refcount);
        }
        b"IDLETIME" => resp::int(out, idle.as_secs().min(i64::MAX as u64) as i64),
        b"FREQ" => {
            return Err("ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.".into());
        }
        _ => return Err("ERR syntax error".into()),
    }
    Ok(())
}

fn execute_linsert(
    args: &[Bytes],
    cx: &Ctx<'_>,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let before = args[2].eq_ignore_ascii_case(b"BEFORE");
    let created = txn.exists(std::slice::from_ref(&args[1]), cx.now) == 0;
    let result = txn
        .list_insert(args[1].clone(), before, &args[3], args[4].clone(), cx.now)
        .map_err(store_err)?;
    match result {
        None => resp::int(out, if created { 0 } else { -1 }),
        Some(0) => resp::int(out, -1),
        Some(length) => {
            resp::int(out, length as i64);
            if length > 0 {
                cx.store
                    .notify_keyspace_event(crate::notify::CLASS_LIST, b"linsert", &args[1]);
                if created {
                    notify_new_key(cx.store, &args[1]);
                }
            }
        }
    }
    Ok(())
}

fn execute_lpos(
    args: &[Bytes],
    now: Instant,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let options = parse_lpos_args(args)?;
    let mut matches = txn
        .list_positions(
            &args[1],
            &args[2],
            options.rank,
            options.count,
            options.maxlen,
            now,
        )
        .map_err(store_err)?;
    if let Some(count) = options.count {
        if count != 0 {
            matches.truncate(count);
        }
        resp::array_len(out, matches.len());
        for index in matches {
            resp::int(out, index);
        }
    } else if let Some(index) = matches.first() {
        resp::int(out, *index);
    } else {
        resp::null(out);
    }
    Ok(())
}

fn execute_lmpop(
    name: &[u8],
    args: &[Bytes],
    cx: &Ctx<'_>,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let (_, keys, side, count) = parse_multipop_args(args, name == b"BLMPOP", false)?;
    for key in keys {
        let values = txn.list_pop(&key, count, side, cx.now).map_err(store_err)?;
        let Some(values) = values.filter(|values| !values.is_empty()) else {
            continue;
        };
        let deleted = txn.list_len(&key, cx.now).map_err(store_err)? == 0;
        let event = if side == ListSide::Left {
            b"lpop".as_slice()
        } else {
            b"rpop".as_slice()
        };
        cx.store
            .notify_keyspace_event(crate::notify::CLASS_LIST, event, &key);
        if deleted {
            notify_deleted_key(cx.store, &key);
        }
        resp::array_len(out, 2);
        resp::bulk(out, &key);
        resp::array_len(out, values.len());
        for value in values {
            resp::bulk(out, &value);
        }
        return Ok(());
    }
    resp::null_array(out);
    Ok(())
}

fn zmulti_values(
    name: &[u8],
    options: &ZMultiArgs,
    now: Instant,
    txn: &mut Txn<'_>,
) -> Result<Vec<(Bytes, f64)>, String> {
    let is_diff = matches!(name, b"ZDIFF" | b"ZDIFFSTORE");
    let is_inter = matches!(name, b"ZINTER" | b"ZINTERSTORE");
    let inputs = txn.zsets(&options.keys, now).map_err(store_err)?;
    if inputs.is_empty() {
        return Ok(Vec::new());
    }
    if is_diff {
        let Some(Some(first)) = inputs.first() else {
            return Ok(Vec::new());
        };
        let mut values = Vec::with_capacity(first.len());
        for (member, score) in first.iter() {
            if !inputs.iter().skip(1).any(|input| {
                input
                    .as_ref()
                    .is_some_and(|input| input.score(member).is_some())
            }) {
                values.push((member, score));
            }
        }
        return Ok(sorted_zmulti_values(values));
    }

    if is_inter {
        let Some((_, smallest)) = inputs
            .iter()
            .enumerate()
            .filter_map(|(index, input)| input.as_ref().map(|set| (index, set)))
            .min_by_key(|(_, set)| set.len())
        else {
            return Ok(Vec::new());
        };
        let mut values = Vec::with_capacity(smallest.len());
        for (member, _) in smallest.iter() {
            let mut aggregate = None;
            for (index, input) in inputs.iter().enumerate() {
                let Some(score) = input.as_ref().and_then(|input| input.score(member)) else {
                    aggregate = None;
                    break;
                };
                let weighted = score * options.weights[index];
                aggregate = Some(match aggregate {
                    Some(existing) => aggregate_score(existing, weighted, options.aggregate),
                    None => weighted,
                });
            }
            if let Some(score) = aggregate {
                values.push((member, score));
            }
        }
        return Ok(sorted_zmulti_values(values));
    }

    let capacity = inputs
        .iter()
        .filter_map(Option::as_ref)
        .map(|input| input.len())
        .sum();
    let mut result = HashMap::<&Bytes, f64>::with_capacity(capacity);
    for (index, input) in inputs.iter().enumerate() {
        let Some(input) = input else {
            continue;
        };
        for (member, score) in input.iter() {
            let weighted = score * options.weights[index];
            if let Some(existing) = result.get_mut(&member) {
                *existing = aggregate_score(*existing, weighted, options.aggregate);
            } else {
                result.insert(member, weighted);
            }
        }
    }
    Ok(sorted_zmulti_values(result.into_iter().collect()))
}

fn aggregate_score(existing: f64, weighted: f64, aggregate: ZAggregate) -> f64 {
    match aggregate {
        ZAggregate::Sum => existing + weighted,
        ZAggregate::Min => existing.min(weighted),
        ZAggregate::Max => existing.max(weighted),
    }
}

fn sorted_zmulti_values(mut values: Vec<(&Bytes, f64)>) -> Vec<(Bytes, f64)> {
    for (_, score) in &mut values {
        *score = crate::zset::normalize_score(*score);
    }
    values.sort_unstable_by(|(left_member, left_score), (right_member, right_score)| {
        left_score
            .total_cmp(right_score)
            .then_with(|| left_member.cmp(right_member))
    });
    values
        .into_iter()
        .map(|(member, score)| (member.clone(), score))
        .collect()
}

fn execute_zmulti(
    name: &[u8],
    args: &[Bytes],
    cx: &Ctx<'_>,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let options = parse_zmulti_args(name, args)?;
    let missing_sources = if options.destination.is_some() {
        txn_key_misses(cx.store, txn, &options.keys, cx.now)
    } else {
        Vec::new()
    };
    let values = zmulti_values(name, &options, cx.now, txn)?;
    let result_len = values.len();
    if let Some(destination) = options.destination {
        let created = txn.exists(std::slice::from_ref(&destination), cx.now) == 0;
        txn.replace_zset(destination.clone(), values, cx.now)
            .map_err(store_err)?;
        notify_key_misses(cx.store, &missing_sources);
        if result_len == 0 {
            if !created {
                notify_deleted_key(cx.store, &destination);
            }
        } else {
            let event: &[u8] = match name {
                b"ZUNIONSTORE" => b"zunionstore",
                b"ZINTERSTORE" => b"zinterstore",
                _ => b"zdiffstore",
            };
            notify_change(
                cx.store,
                crate::notify::CLASS_ZSET,
                event,
                &destination,
                created,
            );
        }
        resp::int(out, result_len as i64);
    } else {
        emit_zset_values(out, values, options.with_scores);
    }
    Ok(())
}

fn execute_zintercard(
    args: &[Bytes],
    now: Instant,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let options = parse_zintercard_args(args)?;
    let limit = options.limit;
    let inputs = txn.zsets(&options.keys, now).map_err(store_err)?;
    let cardinality = inputs
        .iter()
        .filter_map(Option::as_ref)
        .min_by_key(|set| set.len())
        .map_or(0, |smallest| {
            let mut cardinality = 0;
            for (member, _) in smallest.iter() {
                if inputs
                    .iter()
                    .all(|set| set.as_ref().is_some_and(|set| set.score(member).is_some()))
                {
                    cardinality += 1;
                    if limit.is_some_and(|limit| limit > 0 && cardinality >= limit) {
                        break;
                    }
                }
            }
            cardinality
        });
    resp::int(out, cardinality as i64);
    Ok(())
}

fn execute_zrangestore(
    args: &[Bytes],
    cx: &Ctx<'_>,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let options = parse_zrangestore_args(args)?;
    let missing_source =
        txn_key_misses(cx.store, txn, std::slice::from_ref(&options.source), cx.now);
    let values = match options.range {
        ZStoreRange::Rank { start, stop } => {
            let length = txn.zcard(&options.source, cx.now).map_err(store_err)?;
            normalize_rank_range(start, stop, length, options.reverse)
                .map(|(start, stop)| {
                    txn.zrange_rank(
                        &options.source,
                        start,
                        stop,
                        options.reverse,
                        0,
                        None,
                        cx.now,
                    )
                })
                .transpose()
                .map_err(store_err)?
                .unwrap_or_default()
        }
        ZStoreRange::Score { min, max } => txn
            .zrange_score(
                &options.source,
                min.0,
                min.1,
                max.0,
                max.1,
                options.reverse,
                options.offset,
                options.limit,
                cx.now,
            )
            .map_err(store_err)?,
        ZStoreRange::Lex { min, max } => txn
            .zrange_lex(
                &options.source,
                min,
                max,
                options.reverse,
                options.offset,
                options.limit,
                cx.now,
            )
            .map_err(store_err)?,
    };
    let result_len = values.len();
    let mut stored_values = values;
    stored_values.sort_unstable_by(|(left_member, left_score), (right_member, right_score)| {
        left_score
            .total_cmp(right_score)
            .then_with(|| left_member.cmp(right_member))
    });
    let created = txn.exists(std::slice::from_ref(&options.destination), cx.now) == 0;
    txn.replace_zset(options.destination.clone(), stored_values, cx.now)
        .map_err(store_err)?;
    notify_key_misses(cx.store, &missing_source);
    if result_len == 0 {
        if !created {
            notify_deleted_key(cx.store, &options.destination);
        }
    } else {
        notify_change(
            cx.store,
            crate::notify::CLASS_ZSET,
            b"zrangestore",
            &options.destination,
            created,
        );
    }
    resp::int(out, result_len as i64);
    Ok(())
}

struct SortRow {
    value: Bytes,
    alpha_key: Bytes,
    numeric_key: f64,
}

fn sort_substitute(pattern: &[u8], value: &[u8]) -> Bytes {
    let mut result = BytesMut::with_capacity(pattern.len().saturating_add(value.len()));
    for byte in pattern {
        if *byte == b'*' {
            result.extend_from_slice(value);
        } else {
            result.extend_from_slice(&[*byte]);
        }
    }
    result.freeze()
}

fn sort_get(
    txn: &mut Txn<'_>,
    pattern: &[u8],
    value: &[u8],
    now: Instant,
    store: &Store,
    notify_misses: bool,
) -> Result<Option<Bytes>, String> {
    if pattern == b"#" {
        return Ok(Some(Bytes::copy_from_slice(value)));
    }
    if let Some(arrow) = pattern.windows(2).position(|window| window == b"->") {
        let key = sort_substitute(&pattern[..arrow], value);
        let field = &pattern[arrow + 2..];
        if notify_misses && txn.exists(std::slice::from_ref(&key), now) == 0 {
            store.notify_keyspace_event(crate::notify::CLASS_KEYMISS, b"keymiss", &key);
        }
        return txn.hget(&key, field, now).map_err(store_err);
    }
    let key = sort_substitute(pattern, value);
    if notify_misses && txn.exists(std::slice::from_ref(&key), now) == 0 {
        store.notify_keyspace_event(crate::notify::CLASS_KEYMISS, b"keymiss", &key);
    }
    txn.get_checked(&key, now).map_err(store_err)
}

fn sort_source_values(txn: &mut Txn<'_>, key: &[u8], now: Instant) -> Result<Vec<Bytes>, String> {
    match txn.key_type(key, now) {
        None => Ok(Vec::new()),
        Some(ValueType::List) => txn.list_range(key, 0, -1, now).map_err(store_err),
        Some(ValueType::Set) => txn.smembers(key, now).map_err(store_err),
        Some(ValueType::ZSet) => Ok(txn
            .zrange_rank(key, 0, u32::MAX, false, 0, None, now)
            .map_err(store_err)?
            .into_iter()
            .map(|(value, _)| value)
            .collect()),
        _ => Err(store_err(StoreError::WrongType)),
    }
}

fn sort_accessed_keys(
    txn: &mut Txn<'_>,
    args: &[Bytes],
    now: Instant,
) -> Result<Vec<Bytes>, String> {
    let options = parse_sort_args(&args[0].to_ascii_uppercase(), args)?;
    let values = sort_source_values(txn, &args[1], now)?;
    let mut patterns = Vec::new();
    if let Some(pattern) = options.by {
        if !pattern.eq_ignore_ascii_case(b"nosort") {
            patterns.push(pattern);
        }
    }
    patterns.extend(
        options
            .gets
            .into_iter()
            .filter(|pattern| pattern.as_ref() != b"#"),
    );
    let mut keys = Vec::new();
    for value in values {
        for pattern in &patterns {
            let key_pattern = pattern
                .windows(2)
                .position(|window| window == b"->")
                .map_or(&pattern[..], |arrow| &pattern[..arrow]);
            keys.push(sort_substitute(key_pattern, &value));
        }
    }
    Ok(keys)
}

fn execute_sort(
    name: &[u8],
    args: &[Bytes],
    cx: &Ctx<'_>,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let options = parse_sort_args(name, args)?;
    let notify_misses = keymiss_delivery_enabled(cx.store);
    if notify_misses && txn.exists(std::slice::from_ref(&args[1]), cx.now) == 0 {
        cx.store
            .notify_keyspace_event(crate::notify::CLASS_KEYMISS, b"keymiss", &args[1]);
    }
    let mut values = sort_source_values(txn, &args[1], cx.now)?;
    let no_sort = options
        .by
        .as_ref()
        .is_some_and(|pattern| pattern.eq_ignore_ascii_case(b"nosort"));
    let mut rows = Vec::with_capacity(values.len());
    for value in values.drain(..) {
        let sort_value = if no_sort {
            Bytes::new()
        } else if let Some(pattern) = options.by.as_deref() {
            sort_get(txn, pattern, &value, cx.now, cx.store, notify_misses)?.unwrap_or_default()
        } else {
            value.clone()
        };
        let numeric_key = if options.alpha || no_sort || sort_value.is_empty() {
            0.0
        } else {
            std::str::from_utf8(&sort_value)
                .ok()
                .and_then(|value| value.parse::<f64>().ok())
                .filter(|value| !value.is_nan())
                .ok_or("ERR One or more scores can't be converted into double")?
        };
        rows.push(SortRow {
            value,
            alpha_key: sort_value,
            numeric_key,
        });
    }
    if !no_sort {
        rows.sort_by(|left, right| {
            let ordering = if options.alpha {
                left.alpha_key.cmp(&right.alpha_key)
            } else {
                left.numeric_key.total_cmp(&right.numeric_key)
            };
            let ordering = if options.descending {
                ordering.reverse()
            } else {
                ordering
            };
            ordering.then_with(|| {
                if options.descending {
                    right.value.cmp(&left.value)
                } else {
                    left.value.cmp(&right.value)
                }
            })
        });
    }
    let offset = options.limit.map_or(0, |(offset, _)| {
        usize::try_from(offset.max(0)).unwrap_or(usize::MAX)
    });
    let count = options.limit.map(|(_, count)| count);
    let start = offset.min(rows.len());
    let end = count.map_or(rows.len(), |count| {
        if count < 0 {
            rows.len()
        } else {
            start.saturating_add(count as usize).min(rows.len())
        }
    });
    let rows = rows[start..end].iter().collect::<Vec<_>>();
    if let Some(destination) = options.store {
        let values = rows.iter().map(|row| row.value.clone()).collect::<Vec<_>>();
        let created = txn.exists(std::slice::from_ref(&destination), cx.now) == 0;
        txn.replace_list(destination.clone(), &values, cx.now)
            .map_err(store_err)?;
        if values.is_empty() {
            if !created {
                notify_deleted_key(cx.store, &destination);
            }
        } else {
            notify_change(
                cx.store,
                crate::notify::CLASS_LIST,
                b"sortstore",
                &destination,
                created,
            );
        }
        resp::int(out, values.len() as i64);
        return Ok(());
    }
    let output_count = if options.gets.is_empty() {
        rows.len()
    } else {
        rows.len().saturating_mul(options.gets.len())
    };
    resp::array_len(out, output_count);
    for row in rows {
        if options.gets.is_empty() {
            resp::bulk(out, &row.value);
        } else {
            for pattern in &options.gets {
                match sort_get(txn, pattern, &row.value, cx.now, cx.store, notify_misses)? {
                    Some(value) => resp::bulk(out, &value),
                    None => resp::null(out),
                }
            }
        }
    }
    Ok(())
}

fn random_indices(length: usize, count: i64) -> Result<Vec<usize>, String> {
    if length == 0 || count == 0 {
        return Ok(Vec::new());
    }
    let mut state = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
        ^ u64::from(std::process::id());
    let mut next = || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        state
    };
    if count > 0 {
        let count = usize::try_from(count).unwrap_or(usize::MAX).min(length);
        let mut indices = (0..length).collect::<Vec<_>>();
        for index in 0..count {
            let selected = index + (next() as usize % (length - index));
            indices.swap(index, selected);
        }
        indices.truncate(count);
        Ok(indices)
    } else {
        let count =
            usize::try_from(count.unsigned_abs()).map_err(|_| "ERR value is out of range")?;
        let mut indices = Vec::new();
        indices
            .try_reserve_exact(count)
            .map_err(|_| "ERR value is out of range")?;
        for _ in 0..count {
            indices.push(next() as usize % length);
        }
        Ok(indices)
    }
}

fn execute_zrandmember(
    args: &[Bytes],
    now: Instant,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let options = parse_random_args(b"ZRANDMEMBER", args)?;
    let values = txn
        .zrange_rank(&args[1], 0, u32::MAX, false, 0, None, now)
        .map_err(store_err)?;
    if options.count.is_none() {
        if values.is_empty() {
            resp::null(out);
        } else {
            let index = random_indices(values.len(), 1)?[0];
            resp::bulk(out, &values[index].0);
        }
        return Ok(());
    }
    let indices = random_indices(values.len(), options.count.unwrap_or_default())?;
    let selected = indices
        .into_iter()
        .map(|index| values[index].clone())
        .collect::<Vec<_>>();
    emit_zset_values(out, selected, options.with_values);
    Ok(())
}

fn execute_hrandfield(
    args: &[Bytes],
    now: Instant,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let options = parse_random_args(b"HRANDFIELD", args)?;
    let fields = txn.hgetall(&args[1], now).map_err(store_err)?;
    if options.count.is_none() {
        if fields.is_empty() {
            resp::null(out);
        } else {
            let index = random_indices(fields.len(), 1)?[0];
            resp::bulk(out, &fields[index].0);
        }
        return Ok(());
    }
    let indices = random_indices(fields.len(), options.count.unwrap_or_default())?;
    let selected = indices
        .into_iter()
        .map(|index| fields[index].clone())
        .collect::<Vec<_>>();
    let resp3_pairs = options.with_values && out.protocol() == resp::Protocol::Resp3;
    resp::array_len(
        out,
        if options.with_values && !resp3_pairs {
            selected.len() * 2
        } else {
            selected.len()
        },
    );
    for (field, value) in selected {
        if resp3_pairs {
            resp::array_len(out, 2);
        }
        resp::bulk(out, &field);
        if options.with_values {
            resp::bulk(out, &value);
        }
    }
    Ok(())
}

fn execute_zmpop(
    name: &[u8],
    args: &[Bytes],
    cx: &Ctx<'_>,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let (_, keys, side, count) = parse_multipop_args(args, name == b"BZMPOP", true)?;
    for key in keys {
        let values = txn
            .zpop(&key, count, side == ListSide::Left, cx.now)
            .map_err(store_err)?;
        if values.is_empty() {
            continue;
        }
        let deleted = txn.zcard(&key, cx.now).map_err(store_err)? == 0;
        let event = if side == ListSide::Left {
            b"zpopmin".as_slice()
        } else {
            b"zpopmax".as_slice()
        };
        cx.store
            .notify_keyspace_event(crate::notify::CLASS_ZSET, event, &key);
        if deleted {
            notify_deleted_key(cx.store, &key);
        }
        resp::array_len(out, 2);
        resp::bulk(out, &key);
        emit_zmpop_values(out, values);
        return Ok(());
    }
    resp::null_array(out);
    Ok(())
}

struct BlockedClientGuard(Option<Arc<ClientEntry>>);

impl BlockedClientGuard {
    fn new(entry: Option<Arc<ClientEntry>>) -> BlockedClientGuard {
        if let Some(entry) = &entry {
            entry.set_blocked(true);
        }
        BlockedClientGuard(entry)
    }
}

impl Drop for BlockedClientGuard {
    fn drop(&mut self) {
        if let Some(entry) = &self.0 {
            entry.set_blocked(false);
        }
    }
}

pub async fn execute_blocking(
    args: &[Bytes],
    cx: &Ctx<'_>,
    out: &mut dyn resp::ReplyOutput,
    tally: &mut Tally,
    state: &mut ConnectionState<'_>,
) {
    tally.error_prefixes.clear();
    let started = Instant::now();
    let errors_before = tally.errors;
    let mut command_name = [0u8; 64];
    let command_len = command_identity(args, &mut command_name);
    let command = &command_name[..command_len];
    let command_id = crate::introspection::Introspection::command_id(command);
    state.mark_client_command(command_id, command, started);
    state.sync_client_state(cx.session.subscription_counts());
    let entry = state.client_entry().cloned();
    let blocked =
        (!command.eq_ignore_ascii_case(b"MIGRATE")).then(|| BlockedClientGuard::new(entry.clone()));
    execute_blocking_inner(args, cx, out, tally, state).await;
    drop(blocked);
    let failed = tally.errors > errors_before;
    let usec = started.elapsed().as_micros().min(u64::MAX as u128) as u64;
    cx.metrics
        .introspection
        .record_command(crate::introspection::CommandRecord {
            id: command_id,
            usec,
            failed,
            rejected: false,
            error_prefixes: &tally.error_prefixes,
            args,
            entry: entry.as_deref(),
        });
    tally.error_prefixes.clear();
    state.mark_client_command(command_id, command, started);
    state.sync_client_state(cx.session.subscription_counts());
}

async fn execute_blocking_inner(
    args: &[Bytes],
    cx: &Ctx<'_>,
    out: &mut dyn resp::ReplyOutput,
    tally: &mut Tally,
    state: &mut ConnectionState<'_>,
) {
    tally.commands += 1;
    let track_read = state.should_track_command(args);
    let asking = std::mem::replace(&mut state.asking, false);
    let mut unblock = state.unblock_receiver();
    let result = async {
        let name = args.first().ok_or("ERR Protocol error: empty command")?;
        let normalized = name.to_ascii_uppercase();
        authorize_acl(args, state, "toplevel")?;
        if cx.cluster.is_some() {
            cluster_command_slot(&normalized, args, cx, state, asking, false, false)?;
        }
        if cx.repl.is_replica() && !is_readonly_command(&normalized) {
            return Err("READONLY You can't write against a read only replica.".into());
        }
        if track_read && is_readonly_command(&normalized) {
            for key in command_keys(&normalized, args).0 {
                cx.store.track_read(state.client_id, &key);
            }
        }
        if name.eq_ignore_ascii_case(b"MIGRATE") {
            execute_migrate(args, cx).await?;
            resp::simple(out, "OK");
        } else if name.eq_ignore_ascii_case(b"BLMPOP") {
            let (timeout, keys, side, count) = parse_multipop_args(args, true, false)?;
            let future = cx
                .store
                .blocking_lmpop_with_deleted(keys, side, count, timeout);
            match await_blocking(
                cx,
                &normalized,
                args,
                &mut state.cluster_view,
                future,
                unblock.as_mut(),
            )
            .await?
            {
                Some((key, values, deleted)) => {
                    let event = if side == ListSide::Left {
                        b"lpop".as_slice()
                    } else {
                        b"rpop".as_slice()
                    };
                    cx.store
                        .notify_keyspace_event(crate::notify::CLASS_LIST, event, &key);
                    if deleted {
                        notify_deleted_key(cx.store, &key);
                    }
                    resp::array_len(out, 2);
                    resp::bulk(out, &key);
                    resp::array_len(out, values.len());
                    for value in values {
                        resp::bulk(out, &value);
                    }
                }
                None => resp::null_array(out),
            }
        } else if name.eq_ignore_ascii_case(b"BZMPOP") {
            let (timeout, keys, side, count) = parse_multipop_args(args, true, true)?;
            let future =
                cx.store
                    .blocking_zmpop_with_deleted(keys, side == ListSide::Left, count, timeout);
            match await_blocking(
                cx,
                &normalized,
                args,
                &mut state.cluster_view,
                future,
                unblock.as_mut(),
            )
            .await?
            {
                Some((key, values, deleted)) => {
                    let event = if side == ListSide::Left {
                        b"zpopmin".as_slice()
                    } else {
                        b"zpopmax".as_slice()
                    };
                    cx.store
                        .notify_keyspace_event(crate::notify::CLASS_ZSET, event, &key);
                    if deleted {
                        notify_deleted_key(cx.store, &key);
                    }
                    resp::array_len(out, 2);
                    resp::bulk(out, &key);
                    emit_zmpop_values(out, values);
                }
                None => resp::null_array(out),
            }
        } else if name.eq_ignore_ascii_case(b"BZPOPMIN") || name.eq_ignore_ascii_case(b"BZPOPMAX") {
            arity(args, args.len() >= 3)?;
            let timeout = blocking_timeout(&args[args.len() - 1])?;
            let keys = args[1..args.len() - 1].to_vec();
            let future = cx.store.blocking_zpop_with_deleted(
                keys,
                name.eq_ignore_ascii_case(b"BZPOPMIN"),
                timeout,
            );
            match await_blocking(
                cx,
                &normalized,
                args,
                &mut state.cluster_view,
                future,
                unblock.as_mut(),
            )
            .await?
            {
                Some((key, member, score, deleted)) => {
                    let event = if name.eq_ignore_ascii_case(b"BZPOPMIN") {
                        b"zpopmin".as_slice()
                    } else {
                        b"zpopmax".as_slice()
                    };
                    cx.store
                        .notify_keyspace_event(crate::notify::CLASS_ZSET, event, &key);
                    if deleted {
                        notify_deleted_key(cx.store, &key);
                    }
                    resp::array_len(out, 3);
                    resp::bulk(out, &key);
                    resp::bulk(out, &member);
                    resp::double(out, score);
                }
                None => resp::null_array(out),
            }
        } else if name.eq_ignore_ascii_case(b"BLPOP") || name.eq_ignore_ascii_case(b"BRPOP") {
            arity(args, args.len() >= 3)?;
            let timeout = blocking_timeout(&args[args.len() - 1])?;
            let side = if name.eq_ignore_ascii_case(b"BLPOP") {
                ListSide::Left
            } else {
                ListSide::Right
            };
            let keys = args[1..args.len() - 1].to_vec();
            let future = cx.store.blocking_pop_with_deleted(keys, side, timeout);
            match await_blocking(
                cx,
                &normalized,
                args,
                &mut state.cluster_view,
                future,
                unblock.as_mut(),
            )
            .await?
            {
                Some((key, value, deleted)) => {
                    let event = if side == ListSide::Left {
                        b"lpop".as_slice()
                    } else {
                        b"rpop".as_slice()
                    };
                    cx.store
                        .notify_keyspace_event(crate::notify::CLASS_LIST, event, &key);
                    if deleted {
                        notify_deleted_key(cx.store, &key);
                    }
                    resp::array_len(out, 2);
                    resp::bulk(out, &key);
                    resp::bulk(out, &value);
                }
                None => resp::null_array(out),
            }
        } else if name.eq_ignore_ascii_case(b"XREAD") {
            let (count, timeout, streams_at, _) = parse_blocking_stream_options(args, 1, false)?;
            let (keys, ids) = stream_keys_and_ids(args, streams_at)?;
            let streams = keys
                .into_iter()
                .zip(ids)
                .map(|(key, id)| {
                    let id = if id.as_ref() == b"$" {
                        crate::store::StreamReadId::AtEnd
                    } else if id.as_ref() == b"+" {
                        crate::store::StreamReadId::Latest
                    } else {
                        crate::store::StreamReadId::After(parse_stream_id(&id)?)
                    };
                    Ok((key, id))
                })
                .collect::<Result<Vec<_>, String>>()?;
            let future = cx.store.blocking_stream_read(streams, count, timeout);
            match await_blocking(
                cx,
                &normalized,
                args,
                &mut state.cluster_view,
                future,
                unblock.as_mut(),
            )
            .await?
            {
                Some(entries) => emit_blocked_stream_read(out, &entries),
                None => resp::null_array(out),
            }
        } else if name.eq_ignore_ascii_case(b"XREADGROUP") {
            arity(
                args,
                args.len() >= 7 && args[1].eq_ignore_ascii_case(b"GROUP"),
            )?;
            let (count, timeout, streams_at, noack) = parse_blocking_stream_options(args, 4, true)?;
            let (keys, ids) = stream_keys_and_ids(args, streams_at)?;
            if ids.iter().all(|id| id.as_ref() == b">") {
                let now = Instant::now();
                let created_consumers = create_blocking_stream_group_consumers(
                    cx.store,
                    &keys,
                    &args[2],
                    &args[3],
                    now,
                    clock().unix_ms(now),
                )?;
                for key in created_consumers {
                    cx.store.notify_keyspace_event(
                        crate::notify::CLASS_STREAM,
                        b"xgroup-createconsumer",
                        &key,
                    );
                }
                let future = cx.store.blocking_stream_group_read(
                    keys,
                    args[2].clone(),
                    args[3].clone(),
                    count,
                    noack,
                    timeout,
                );
                match await_blocking(
                    cx,
                    &normalized,
                    args,
                    &mut state.cluster_view,
                    future,
                    unblock.as_mut(),
                )
                .await?
                {
                    Some(entries) => emit_blocked_stream_read(out, &entries),
                    None => resp::null_array(out),
                }
            } else {
                let mut filtered = Vec::with_capacity(args.len());
                let mut index = 0;
                while index < args.len() {
                    if args[index].eq_ignore_ascii_case(b"BLOCK") {
                        index += 2;
                    } else {
                        filtered.push(args[index].clone());
                        index += 1;
                    }
                }
                let keys = command_keys(&normalized, &filtered).0;
                let mut txn = cx.store.txn(&keys, false);
                execute_stream_command(&normalized, &filtered, cx, &mut txn, out)?;
            }
        } else {
            arity(args, args.len() == 6)?;
            let timeout = blocking_timeout(&args[5])?;
            let source_side = list_side(&args[3])?;
            let destination_side = list_side(&args[4])?;
            let future = cx.store.blocking_move_with_created(
                args[1].clone(),
                args[2].clone(),
                source_side,
                destination_side,
                timeout,
            );
            match await_blocking(
                cx,
                &normalized,
                args,
                &mut state.cluster_view,
                future,
                unblock.as_mut(),
            )
            .await?
            {
                Some((value, destination_created, source_deleted)) => {
                    let push = if destination_side == ListSide::Left {
                        b"lpush".as_slice()
                    } else {
                        b"rpush".as_slice()
                    };
                    let pop = if source_side == ListSide::Left {
                        b"lpop".as_slice()
                    } else {
                        b"rpop".as_slice()
                    };
                    if args[1] == args[2] {
                        cx.store
                            .notify_keyspace_event(crate::notify::CLASS_LIST, push, &args[2]);
                        cx.store
                            .notify_keyspace_event(crate::notify::CLASS_LIST, pop, &args[1]);
                    } else {
                        notify_change(
                            cx.store,
                            crate::notify::CLASS_LIST,
                            push,
                            &args[2],
                            destination_created,
                        );
                        cx.store
                            .notify_keyspace_event(crate::notify::CLASS_LIST, pop, &args[1]);
                    }
                    if source_deleted {
                        notify_deleted_key(cx.store, &args[1]);
                    }
                    resp::bulk(out, &value);
                }
                None => resp::null(out),
            }
        }
        Ok::<(), String>(())
    }
    .await;
    if let Err(error) = result {
        tally.record_error(&error);
        resp::error(out, &error);
    }
}

async fn await_blocking<T, F>(
    cx: &Ctx<'_>,
    name: &[u8],
    args: &[Bytes],
    cache: &mut ClusterViewCache,
    future: F,
    unblock: Option<&mut tokio::sync::watch::Receiver<UnblockReason>>,
) -> Result<Option<T>, String>
where
    F: Future<Output = Result<Option<T>, StoreError>>,
{
    let map_error = |error| {
        if name == b"XREADGROUP" && matches!(&error, StoreError::NoSuchKey | StoreError::NoGroup) {
            let keys = command_keys(name, args).0;
            if let (Some(key), Some(group)) = (keys.first(), args.get(2)) {
                return group_error(error, key, group);
            }
        }
        store_err(error)
    };
    let mut unblock = unblock;
    if let Some(receiver) = unblock.as_mut() {
        match *receiver.borrow_and_update() {
            UnblockReason::Timeout => return Ok(None),
            UnblockReason::Error => {
                return Err("UNBLOCKED client unblocked via CLIENT UNBLOCK".into())
            }
            UnblockReason::None => {}
        }
    }
    let Some(cluster) = cx.cluster else {
        if let Some(receiver) = unblock.as_mut() {
            return tokio::select! {
                result = future => result.map_err(map_error),
                reason = receiver.changed() => {
                    if reason.is_err() {
                        return Ok(None);
                    }
                    match *receiver.borrow_and_update() {
                        UnblockReason::Timeout => Ok(None),
                        UnblockReason::Error => Err("UNBLOCKED client unblocked via CLIENT UNBLOCK".into()),
                        UnblockReason::None => Ok(None),
                    }
                }
            };
        }
        return future.await.map_err(map_error);
    };
    let mut revision = cluster.subscribe();
    tokio::pin!(future);
    loop {
        let unblock_changed = async {
            match unblock.as_mut() {
                Some(receiver) => {
                    let _ = receiver.changed().await;
                    *receiver.borrow_and_update()
                }
                None => std::future::pending().await,
            }
        };
        tokio::pin!(unblock_changed);
        tokio::select! {
            result = &mut future => return result.map_err(map_error),
            reason = &mut unblock_changed => match reason {
                UnblockReason::Timeout => return Ok(None),
                UnblockReason::Error => return Err("UNBLOCKED client unblocked via CLIENT UNBLOCK".into()),
                UnblockReason::None => {},
            },
            changed = revision.changed() => {
                if changed.is_err() {
                    continue;
                }
                if let Some(error) = blocked_cluster_redirect(name, args, cx, cache) {
                    return Err(error);
                }
                revision.borrow_and_update();
            }
        }
    }
}

fn blocked_cluster_redirect(
    name: &[u8],
    args: &[Bytes],
    cx: &Ctx<'_>,
    cache: &mut ClusterViewCache,
) -> Option<String> {
    let cluster = cx.cluster?;
    let key = if let Some(key) = single_command_key(name, args) {
        key
    } else {
        let keys = command_keys(name, args).0;
        let key = keys.first()?.clone();
        let slot = crate::cluster::key_slot(&key);
        let view = cluster.view_for(cache);
        let Some(owner) = view.owner(slot) else {
            return Some("CLUSTERDOWN Hash slot not served".into());
        };
        if owner.id == view.my_id() && !cx.repl.is_replica() {
            return None;
        }
        if cx.repl.is_replica() {
            if let Some((host, port)) = cx.repl.master_addr() {
                return Some(format!("MOVED {slot} {host}:{port}"));
            }
        }
        return Some(format!("MOVED {slot} {}", owner.addr()));
    };
    let slot = crate::cluster::key_slot(key);
    let view = cluster.view_for(cache);
    let Some(owner) = view.owner(slot) else {
        return Some("CLUSTERDOWN Hash slot not served".into());
    };
    if owner.id == view.my_id() && !cx.repl.is_replica() {
        return None;
    }
    if cx.repl.is_replica() {
        if let Some((host, port)) = cx.repl.master_addr() {
            return Some(format!("MOVED {slot} {host}:{port}"));
        }
    }
    Some(format!("MOVED {slot} {}", owner.addr()))
}

async fn execute_migrate(args: &[Bytes], cx: &Ctx<'_>) -> R {
    arity(args, args.len() >= 6)?;
    let host = std::str::from_utf8(&args[1]).map_err(|_| "ERR invalid host")?;
    let port = std::str::from_utf8(&args[2])
        .ok()
        .and_then(|port| port.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .ok_or("ERR invalid port")?;
    if int_arg(&args[4])? != 0 {
        return Err("ERR DB index is out of range".into());
    }
    let timeout_ms = int_arg(&args[5])?;
    if timeout_ms < 0 {
        return Err("ERR timeout is out of range".into());
    }
    let wait = Duration::from_millis((timeout_ms as u64).max(1));

    let mut copy = false;
    let mut replace = false;
    let mut use_keys = false;
    let mut auth2 = None;
    let mut keys = Vec::new();
    let mut index = 6;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"COPY") && !copy {
            copy = true;
            index += 1;
        } else if args[index].eq_ignore_ascii_case(b"REPLACE") && !replace {
            replace = true;
            index += 1;
        } else if args[index].eq_ignore_ascii_case(b"AUTH2")
            && auth2.is_none()
            && index + 2 < args.len()
        {
            auth2 = Some((args[index + 1].clone(), args[index + 2].clone()));
            index += 3;
        } else if args[index].eq_ignore_ascii_case(b"KEYS") && !use_keys {
            use_keys = true;
            keys.extend_from_slice(&args[index + 1..]);
            break;
        } else {
            return Err("ERR syntax error".into());
        }
    }
    if use_keys {
        if !args[3].is_empty() || keys.is_empty() {
            return Err("ERR syntax error".into());
        }
    } else if !args[3].is_empty() {
        keys.push(args[3].clone());
    } else {
        return Err("ERR syntax error".into());
    }
    let mut seen = std::collections::HashSet::new();
    keys.retain(|key| seen.insert(key.clone()));

    let auth = auth2
        .as_ref()
        .map(|(username, password)| (username.as_ref(), password.as_ref()));
    let pooled_stream = cx.repl.migrate_connection(host, port, wait, auth).await?;
    let mut stream = pooled_stream.lock().await;
    let mut transfers = Vec::new();
    for key in keys {
        let token = (!copy).then(|| cx.store.watch(&key));
        match cx.store.dump_value(&key, cx.now).map_err(store_err)? {
            Some((value, expires_at)) => {
                let payload = match dump_payload(&value, expires_at) {
                    Ok(payload) => payload,
                    Err(error) => {
                        if let Some(token) = token {
                            cx.store.unwatch(token);
                        }
                        for (_, token, _, _) in transfers {
                            if let Some(token) = token {
                                cx.store.unwatch(token);
                            }
                        }
                        return Err(error);
                    }
                };
                transfers.push((
                    key,
                    token,
                    Some(payload),
                    migrate_ttl_ms(expires_at, cx.now),
                ));
            }
            None => {
                if let Some(token) = token {
                    cx.store.unwatch(token);
                }
            }
        }
    }
    let initial: Vec<_> = transfers
        .iter()
        .map(|(key, _, payload, ttl)| (key.clone(), payload.clone(), *ttl))
        .collect();
    if let Err(error) =
        migrate_send(&mut stream, &initial, cx.cluster.is_some(), replace, wait).await
    {
        cx.repl
            .discard_migrate_connection(host, port, auth, &pooled_stream);
        for (_, token, _, _) in transfers {
            if let Some(token) = token {
                cx.store.unwatch(token);
            }
        }
        return Err(error);
    }
    if copy {
        return Ok(());
    }

    for (key, mut token, _, _) in transfers {
        let mut token = token.take().expect("non-COPY migration token");
        let mut completed = false;
        for retry in 0..=3 {
            let deleted = {
                let mut txn = cx.store.txn(std::slice::from_ref(&key), false);
                if txn.watches_valid(std::slice::from_ref(&token)) {
                    txn.del(std::slice::from_ref(&key), cx.now);
                    txn.unwatch(std::slice::from_ref(&token));
                    true
                } else {
                    false
                }
            };
            if deleted {
                completed = true;
                break;
            }
            cx.store.unwatch(token.clone());
            if retry == 3 {
                let started = tokio::time::Instant::now();
                let fence = cx
                    .store
                    .begin_migration(&key, wait)
                    .await
                    .map_err(|_| "ERR MIGRATE timed out waiting for key writers")?;
                let remaining = wait.saturating_sub(started.elapsed());
                let (payload, ttl) = match cx.store.dump_value(&key, cx.now).map_err(store_err)? {
                    Some((value, expires_at)) => (
                        Some(dump_payload(&value, expires_at)?),
                        migrate_ttl_ms(expires_at, cx.now),
                    ),
                    None => (None, 0),
                };
                if let Err(error) = migrate_send(
                    &mut stream,
                    &[(key.clone(), payload, ttl)],
                    cx.cluster.is_some(),
                    true,
                    remaining,
                )
                .await
                {
                    cx.repl
                        .discard_migrate_connection(host, port, auth, &pooled_stream);
                    return Err(error);
                }
                let _ = fence.delete(cx.now);
                completed = true;
                break;
            }
            token = cx.store.watch(&key);
            let (payload, ttl) = match cx.store.dump_value(&key, cx.now).map_err(store_err)? {
                Some((value, expires_at)) => match dump_payload(&value, expires_at) {
                    Ok(payload) => (Some(payload), migrate_ttl_ms(expires_at, cx.now)),
                    Err(error) => {
                        cx.store.unwatch(token);
                        return Err(error);
                    }
                },
                None => (None, 0),
            };
            if let Err(error) = migrate_send(
                &mut stream,
                &[(key.clone(), payload, ttl)],
                cx.cluster.is_some(),
                true,
                wait,
            )
            .await
            {
                cx.repl
                    .discard_migrate_connection(host, port, auth, &pooled_stream);
                cx.store.unwatch(token);
                return Err(error);
            }
        }
        if !completed {
            cx.store.unwatch(token);
            return Err("ERR MIGRATE key changed during transfer".into());
        }
    }
    Ok(())
}

fn migrate_ttl_ms(expires_at: Option<u64>, now: Instant) -> u64 {
    expires_at
        .map_or(0, |expiry| expiry.saturating_sub(clock().unix_ms(now)))
        .min(i64::MAX as u64)
}

async fn migrate_send(
    stream: &mut TcpStream,
    transfers: &[(Bytes, Option<Bytes>, u64)],
    cluster: bool,
    replace: bool,
    wait: Duration,
) -> R {
    let mut request = BytesMut::new();
    for (key, payload, ttl_ms) in transfers {
        if cluster {
            resp::encode_command(&mut request, &[b"ASKING"]);
        }
        match payload {
            Some(payload) => {
                let ttl = ttl_ms.to_string();
                if replace {
                    resp::encode_command(
                        &mut request,
                        &[
                            &b"RESTORE"[..],
                            key.as_ref(),
                            ttl.as_bytes(),
                            payload.as_ref(),
                            &b"REPLACE"[..],
                        ],
                    );
                } else {
                    resp::encode_command(
                        &mut request,
                        &[
                            &b"RESTORE"[..],
                            key.as_ref(),
                            ttl.as_bytes(),
                            payload.as_ref(),
                        ],
                    );
                }
            }
            None => resp::encode_command(&mut request, &[&b"DEL"[..], key.as_ref()]),
        }
    }
    timeout(wait, stream.write_all(&request))
        .await
        .map_err(|_| "ERR MIGRATE target write timed out")?
        .map_err(|_| "ERR MIGRATE target write failed")?;

    let mut buffer = BytesMut::new();
    for (_, payload, _) in transfers {
        if cluster {
            match read_migrate_reply(stream, &mut buffer, wait).await? {
                resp::Reply::Simple(reply) if reply == "OK" => {}
                resp::Reply::Error(error) => {
                    return Err(format!("ERR MIGRATE target error: {error}"))
                }
                _ => return Err("ERR invalid MIGRATE target response".into()),
            }
        }
        match read_migrate_reply(stream, &mut buffer, wait).await? {
            resp::Reply::Simple(reply) if reply == "OK" && payload.is_some() => {}
            resp::Reply::Int(_) if payload.is_none() => {}
            resp::Reply::Error(error) => return Err(format!("ERR MIGRATE target error: {error}")),
            _ => return Err("ERR invalid MIGRATE target response".into()),
        }
    }
    Ok(())
}

async fn read_migrate_reply(
    stream: &mut TcpStream,
    buffer: &mut BytesMut,
    wait: Duration,
) -> Result<resp::Reply, String> {
    loop {
        if let Some(reply) =
            resp::parse_reply(buffer).map_err(|_| "ERR invalid MIGRATE target response")?
        {
            return Ok(reply);
        }
        let read = timeout(wait, stream.read_buf(buffer))
            .await
            .map_err(|_| "ERR MIGRATE target read timed out")?
            .map_err(|_| "ERR MIGRATE target read failed")?;
        if read == 0 {
            return Err("ERR MIGRATE target closed connection".into());
        }
    }
}

type R = Result<(), String>;

fn arity(args: &[Bytes], ok: bool) -> R {
    if ok {
        Ok(())
    } else {
        Err(format!(
            "ERR wrong number of arguments for '{}' command",
            String::from_utf8_lossy(&args[0]).to_lowercase()
        ))
    }
}

fn int_arg(b: &[u8]) -> Result<i64, String> {
    parse_i64(b).ok_or_else(|| NOT_INT.to_string())
}

fn list_side(value: &[u8]) -> Result<ListSide, String> {
    if value.eq_ignore_ascii_case(b"LEFT") {
        Ok(ListSide::Left)
    } else if value.eq_ignore_ascii_case(b"RIGHT") {
        Ok(ListSide::Right)
    } else {
        Err("ERR syntax error".into())
    }
}

fn list_count(value: &[u8]) -> Result<usize, String> {
    let count = int_arg(value)?;
    usize::try_from(count).map_err(|_| "ERR value is out of range, must be positive".into())
}

fn zset_score(value: &[u8]) -> Result<f64, String> {
    parse_score(value).ok_or_else(|| "ERR value is not a valid float".into())
}

fn zset_score_bound(value: &[u8]) -> Result<(f64, bool), String> {
    let (value, exclusive) = value
        .strip_prefix(b"(")
        .map_or((value, false), |value| (value, true));
    parse_score(value)
        .map(|score| (score, exclusive))
        .ok_or_else(|| "ERR min or max is not a float".into())
}

fn zset_lex_bound(value: &[u8]) -> Result<Option<(Bytes, bool)>, String> {
    if value == b"-" || value == b"+" {
        return Ok(None);
    }
    let Some((&prefix, member)) = value.split_first() else {
        return Err("ERR min or max not valid string range item".into());
    };
    match prefix {
        b'[' => Ok(Some((Bytes::copy_from_slice(member), false))),
        b'(' => Ok(Some((Bytes::copy_from_slice(member), true))),
        _ => Err("ERR min or max not valid string range item".into()),
    }
}

fn zset_limit(offset: &[u8], count: &[u8]) -> Result<(usize, Option<usize>), String> {
    let offset = int_arg(offset)?;
    let count = int_arg(count)?;
    if offset < 0 || count < 0 {
        return Err("ERR LIMIT can't be negative".into());
    }
    Ok((offset as usize, Some(count as usize)))
}

fn parse_zadd_args(args: &[Bytes]) -> Result<(ZAddOptions, Vec<(f64, Bytes)>), String> {
    arity(args, args.len() >= 4)?;
    let mut options = ZAddOptions::default();
    let mut index = 2;
    while index < args.len() {
        let option = args[index].to_ascii_uppercase();
        let recognized = match option.as_slice() {
            b"NX" if !options.nx => {
                options.nx = true;
                true
            }
            b"XX" if !options.xx => {
                options.xx = true;
                true
            }
            b"GT" if !options.gt => {
                options.gt = true;
                true
            }
            b"LT" if !options.lt => {
                options.lt = true;
                true
            }
            b"CH" if !options.ch => {
                options.ch = true;
                true
            }
            b"INCR" if !options.incr => {
                options.incr = true;
                true
            }
            _ => false,
        };
        if !recognized {
            break;
        }
        index += 1;
    }
    if options.nx && options.xx {
        return Err("ERR XX and NX options at the same time are not compatible".into());
    }
    if options.gt && options.lt || options.nx && (options.gt || options.lt) {
        return Err("ERR GT, LT, and/or NX options at the same time are not compatible".into());
    }
    if (args.len() - index) < 2 || (args.len() - index) % 2 != 0 {
        return Err(format!(
            "ERR wrong number of arguments for '{}' command",
            String::from_utf8_lossy(&args[0]).to_lowercase()
        ));
    }
    if options.incr && args.len() - index != 2 {
        return Err("ERR INCR option supports a single increment-element pair".into());
    }
    let mut pairs = Vec::with_capacity((args.len() - index) / 2);
    for pair in args[index..].chunks(2) {
        pairs.push((zset_score(&pair[0])?, pair[1].clone()));
    }
    Ok((options, pairs))
}

fn normalize_rank_range(start: i64, stop: i64, len: usize, reverse: bool) -> Option<(u32, u32)> {
    if len == 0 {
        return None;
    }
    let len = i64::try_from(len).ok()?;
    let start = if start < 0 {
        len.saturating_add(start)
    } else {
        start
    };
    let stop = if stop < 0 {
        len.saturating_add(stop)
    } else {
        stop
    };
    let start = start.max(0);
    let stop = stop.min(len - 1);
    if start >= len || start > stop {
        return None;
    }
    let (start, stop) = if reverse {
        (len - 1 - stop, len - 1 - start)
    } else {
        (start, stop)
    };
    Some((u32::try_from(start).ok()?, u32::try_from(stop).ok()?))
}

fn is_set_command(name: &[u8]) -> bool {
    matches!(
        name,
        b"SADD"
            | b"SREM"
            | b"SISMEMBER"
            | b"SMISMEMBER"
            | b"SMEMBERS"
            | b"SCARD"
            | b"SPOP"
            | b"SRANDMEMBER"
            | b"SMOVE"
            | b"SINTER"
            | b"SINTERCARD"
            | b"SUNION"
            | b"SDIFF"
            | b"SINTERSTORE"
            | b"SUNIONSTORE"
            | b"SDIFFSTORE"
            | b"SSCAN"
    )
}

fn is_string_command(name: &[u8]) -> bool {
    matches!(
        name,
        b"APPEND"
            | b"STRLEN"
            | b"GETRANGE"
            | b"SUBSTR"
            | b"SETRANGE"
            | b"GETSET"
            | b"GETDEL"
            | b"GETEX"
            | b"SETNX"
            | b"SETEX"
            | b"PSETEX"
            | b"MSETNX"
            | b"INCRBYFLOAT"
            | b"LCS"
    )
}

fn is_bitmap_command(name: &[u8]) -> bool {
    matches!(
        name,
        b"SETBIT" | b"GETBIT" | b"BITCOUNT" | b"BITPOS" | b"BITOP" | b"BITFIELD" | b"BITFIELD_RO"
    )
}

fn is_hll_command(name: &[u8]) -> bool {
    matches!(name, b"PFADD" | b"PFCOUNT" | b"PFMERGE" | b"PFDEBUG")
}

fn validate_hll_command(name: &[u8], args: &[Bytes]) -> R {
    match name {
        b"PFADD" => arity(args, args.len() >= 2),
        b"PFCOUNT" => arity(args, args.len() >= 2),
        b"PFMERGE" => arity(args, args.len() >= 2),
        b"PFDEBUG" => {
            arity(args, args.len() == 3)?;
            if !matches!(
                args[1].to_ascii_uppercase().as_slice(),
                b"GETREG" | b"ENCODING" | b"TODENSE"
            ) {
                return Err(format!(
                    "ERR Unknown PFDEBUG subcommand '{}'",
                    String::from_utf8_lossy(&args[1])
                ));
            }
            Ok(())
        }
        _ => Err("ERR syntax error".into()),
    }
}

#[derive(Clone, Copy)]
struct BitfieldType {
    signed: bool,
    width: u8,
}

#[derive(Clone, Copy)]
enum BitfieldOp {
    Get {
        ty: BitfieldType,
        offset: u64,
    },
    Set {
        ty: BitfieldType,
        offset: u64,
        value: i64,
        overflow: BitfieldOverflow,
    },
    IncrBy {
        ty: BitfieldType,
        offset: u64,
        increment: i64,
        overflow: BitfieldOverflow,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BitfieldOverflow {
    Wrap,
    Sat,
    Fail,
}

fn parse_bitfield_type(value: &[u8]) -> Result<BitfieldType, String> {
    let Some((&sign, width)) = value.split_first() else {
        return Err("ERR Invalid bitfield type. Use something like i16, u8 or i10.".into());
    };
    let signed = match sign.to_ascii_lowercase() {
        b'i' => true,
        b'u' => false,
        _ => {
            return Err("ERR Invalid bitfield type. Use something like i16, u8 or i10.".into());
        }
    };
    let width = std::str::from_utf8(width)
        .ok()
        .and_then(|width| width.parse::<u8>().ok())
        .filter(|width| {
            if signed {
                (1..=64).contains(width)
            } else {
                (1..=63).contains(width)
            }
        })
        .ok_or_else(|| {
            "ERR Invalid bitfield type. Use something like i16, u8 or i10.".to_string()
        })?;
    Ok(BitfieldType { signed, width })
}

fn parse_bitfield_offset(value: &[u8], width: u8) -> Result<u64, String> {
    let hash_form = value.first() == Some(&b'#');
    let offset = if hash_form {
        std::str::from_utf8(&value[1..])
            .ok()
            .and_then(|offset| offset.parse::<i64>().ok())
            .ok_or_else(|| "ERR bit offset is not an integer or out of range".to_string())?
    } else {
        int_arg(value)
            .map_err(|_| "ERR bit offset is not an integer or out of range".to_string())?
    };
    if offset < 0 {
        return Err("ERR bit offset is not an integer or out of range".into());
    }
    let offset = if hash_form {
        offset
            .checked_mul(i64::from(width))
            .ok_or_else(|| "ERR bit offset is not an integer or out of range".to_string())?
    } else {
        offset
    };
    let offset = u64::try_from(offset)
        .map_err(|_| "ERR bit offset is not an integer or out of range".to_string())?;
    if offset / 8 >= crate::store::MAX_STRING_LEN as u64 {
        return Err("ERR bit offset is not an integer or out of range".into());
    }
    Ok(offset)
}

fn parse_bit_offset(value: &[u8]) -> Result<u64, String> {
    let offset = int_arg(value)
        .map_err(|_| "ERR bit offset is not an integer or out of range".to_string())?;
    if offset < 0 || (offset as u64) / 8 >= crate::store::MAX_STRING_LEN as u64 {
        return Err("ERR bit offset is not an integer or out of range".into());
    }
    Ok(offset as u64)
}

fn parse_bitfield_ops(name: &[u8], args: &[Bytes]) -> Result<Vec<BitfieldOp>, String> {
    let readonly = name == b"BITFIELD_RO";
    let mut operations = Vec::new();
    let mut overflow = BitfieldOverflow::Wrap;
    let mut index = 2;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"OVERFLOW") {
            if readonly {
                return Err("ERR BITFIELD_RO only supports the GET subcommand".into());
            }
            let mode = args
                .get(index + 1)
                .ok_or_else(|| "ERR syntax error".to_string())?;
            overflow = if mode.eq_ignore_ascii_case(b"WRAP") {
                BitfieldOverflow::Wrap
            } else if mode.eq_ignore_ascii_case(b"SAT") {
                BitfieldOverflow::Sat
            } else if mode.eq_ignore_ascii_case(b"FAIL") {
                BitfieldOverflow::Fail
            } else {
                return Err("ERR Invalid OVERFLOW type specified".into());
            };
            index += 2;
            continue;
        }

        let subcommand = args[index].to_ascii_uppercase();
        let (operation, value_count) = match subcommand.as_slice() {
            b"GET" => (0, 2),
            b"SET" => (1, 3),
            b"INCRBY" => (2, 3),
            _ => return Err("ERR syntax error".into()),
        };
        if readonly && operation != 0 {
            return Err("ERR BITFIELD_RO only supports the GET subcommand".into());
        }
        if args.len().saturating_sub(index + 1) < value_count {
            return Err("ERR syntax error".into());
        }
        let ty = parse_bitfield_type(&args[index + 1])?;
        let offset = parse_bitfield_offset(&args[index + 2], ty.width)?;
        if operation != 0
            && offset
                .checked_add(u64::from(ty.width) - 1)
                .map_or(true, |end| end / 8 >= crate::store::MAX_STRING_LEN as u64)
        {
            return Err("ERR bit offset is not an integer or out of range".into());
        }
        let op = match operation {
            0 => BitfieldOp::Get { ty, offset },
            1 => BitfieldOp::Set {
                ty,
                offset,
                value: int_arg(&args[index + 3])?,
                overflow,
            },
            _ => BitfieldOp::IncrBy {
                ty,
                offset,
                increment: int_arg(&args[index + 3])?,
                overflow,
            },
        };
        operations.push(op);
        index += value_count + 1;
    }
    Ok(operations)
}

fn validate_bitmap_command(name: &[u8], args: &[Bytes]) -> R {
    match name {
        b"GETBIT" => {
            arity(args, args.len() == 3)?;
            parse_bit_offset(&args[2]).map(|_| ())
        }
        b"SETBIT" => {
            arity(args, args.len() == 4)?;
            parse_bit_offset(&args[2])?;
            let value = int_arg(&args[3])?;
            if !(0..=1).contains(&value) {
                return Err("ERR bit is not an integer or out of range".into());
            }
            Ok(())
        }
        b"BITCOUNT" => {
            arity(args, args.len() == 2 || args.len() == 4 || args.len() == 5)?;
            if args.len() >= 4 {
                int_arg(&args[2])?;
                int_arg(&args[3])?;
            }
            if args.len() == 5
                && !args[4].eq_ignore_ascii_case(b"BYTE")
                && !args[4].eq_ignore_ascii_case(b"BIT")
            {
                return Err("ERR syntax error".into());
            }
            Ok(())
        }
        b"BITPOS" => {
            arity(args, (3..=6).contains(&args.len()))?;
            let bit = int_arg(&args[2])?;
            if !(0..=1).contains(&bit) {
                return Err("ERR The bit argument must be 1 or 0.".into());
            }
            if args.len() >= 4 {
                int_arg(&args[3])?;
            }
            if args.len() >= 5 {
                int_arg(&args[4])?;
            }
            if args.len() == 6
                && !args[5].eq_ignore_ascii_case(b"BYTE")
                && !args[5].eq_ignore_ascii_case(b"BIT")
            {
                return Err("ERR syntax error".into());
            }
            Ok(())
        }
        b"BITOP" => {
            arity(args, args.len() >= 4)?;
            let op = args[1].to_ascii_uppercase();
            if !matches!(op.as_slice(), b"AND" | b"OR" | b"XOR" | b"NOT") {
                return Err("ERR syntax error".into());
            }
            if op.as_slice() == b"NOT" && args.len() != 4 {
                return Err("ERR BITOP NOT must be called with a single source key.".into());
            }
            Ok(())
        }
        b"BITFIELD" | b"BITFIELD_RO" => {
            arity(args, args.len() >= 2)?;
            parse_bitfield_ops(name, args).map(|_| ())
        }
        _ => Err("ERR syntax error".into()),
    }
}

fn is_collection_scan_command(name: &[u8]) -> bool {
    matches!(name, b"HSCAN" | b"SSCAN" | b"ZSCAN")
}

fn parse_sintercard_args(args: &[Bytes]) -> Result<(Vec<Bytes>, Option<usize>), String> {
    arity(args, args.len() >= 3)?;
    let count = int_arg(&args[1])?;
    let count = usize::try_from(count)
        .ok()
        .filter(|count| *count > 0)
        .ok_or_else(|| "ERR at least 1 input key is needed".to_string())?;
    let end = 2usize
        .checked_add(count)
        .ok_or_else(|| "ERR value is out of range".to_string())?;
    arity(args, args.len() >= end)?;
    let limit = match &args[end..] {
        [] => None,
        [option, value] if option.eq_ignore_ascii_case(b"LIMIT") => {
            let limit = int_arg(value)?;
            if limit == 0 {
                None
            } else {
                Some(usize::try_from(limit).map_err(|_| "ERR LIMIT can't be negative")?)
            }
        }
        _ => return Err("ERR syntax error".into()),
    };
    Ok((args[2..end].to_vec(), limit))
}

fn validate_set_command(name: &[u8], args: &[Bytes]) -> R {
    match name {
        b"SADD" | b"SREM" | b"SMISMEMBER" => arity(args, args.len() >= 3),
        b"SINTER" | b"SUNION" | b"SDIFF" => arity(args, args.len() >= 2),
        b"SISMEMBER" | b"SMOVE" => arity(args, args.len() == if name == b"SMOVE" { 4 } else { 3 }),
        b"SMEMBERS" | b"SCARD" => arity(args, args.len() == 2),
        b"SPOP" => {
            arity(args, args.len() == 2 || args.len() == 3)?;
            if args.len() == 3 && int_arg(&args[2])? < 0 {
                return Err("ERR value is out of range, must be positive".into());
            }
            Ok(())
        }
        b"SRANDMEMBER" => {
            arity(args, args.len() == 2 || args.len() == 3)?;
            if args.len() == 3 {
                int_arg(&args[2])?;
            }
            Ok(())
        }
        b"SINTERCARD" => parse_sintercard_args(args).map(|_| ()),
        b"SINTERSTORE" | b"SUNIONSTORE" | b"SDIFFSTORE" => arity(args, args.len() >= 3),
        b"SSCAN" | b"HSCAN" | b"ZSCAN" => parse_collection_scan_args(name, args).map(|_| ()),
        _ => Err("ERR syntax error".into()),
    }
}

fn validate_string_command(name: &[u8], args: &[Bytes], now: Instant) -> R {
    match name {
        b"APPEND" | b"GETSET" | b"SETNX" => arity(args, args.len() == 3),
        b"STRLEN" | b"GETDEL" => arity(args, args.len() == 2),
        b"GETRANGE" | b"SUBSTR" => {
            arity(args, args.len() == 4)?;
            int_arg(&args[2])?;
            int_arg(&args[3])?;
            Ok(())
        }
        b"SETRANGE" => {
            arity(args, args.len() == 4)?;
            if int_arg(&args[2])? < 0 {
                return Err("ERR offset is out of range".into());
            }
            Ok(())
        }
        b"GETEX" => parse_getex_options(args, now).map(|_| ()),
        b"SETEX" | b"PSETEX" => {
            arity(args, args.len() == 4)?;
            deadline(
                now,
                int_arg(&args[2])?,
                name == b"PSETEX",
                if name == b"SETEX" { "setex" } else { "psetex" },
            )?;
            Ok(())
        }
        b"MSETNX" => arity(args, args.len() >= 3 && args.len() % 2 == 1),
        b"INCRBYFLOAT" => arity(args, args.len() == 3),
        b"LCS" => parse_lcs_options(args).map(|_| ()),
        _ => Err("ERR syntax error".into()),
    }
}

fn is_zset_command(name: &[u8]) -> bool {
    matches!(
        name,
        b"ZADD"
            | b"ZINCRBY"
            | b"ZREM"
            | b"ZCARD"
            | b"ZSCORE"
            | b"ZMSCORE"
            | b"ZRANK"
            | b"ZREVRANK"
            | b"ZCOUNT"
            | b"ZLEXCOUNT"
            | b"ZRANGE"
            | b"ZRANGEBYSCORE"
            | b"ZREVRANGEBYSCORE"
            | b"ZRANGEBYLEX"
            | b"ZREVRANGEBYLEX"
            | b"ZREVRANGE"
            | b"ZPOPMIN"
            | b"ZPOPMAX"
            | b"BZPOPMIN"
            | b"BZPOPMAX"
            | b"ZREMRANGEBYSCORE"
            | b"ZREMRANGEBYRANK"
            | b"ZREMRANGEBYLEX"
    )
}

fn is_coverage_command(name: &[u8]) -> bool {
    matches!(
        name,
        b"RENAME"
            | b"RENAMENX"
            | b"TOUCH"
            | b"OBJECT"
            | b"EXPIRETIME"
            | b"PEXPIRETIME"
            | b"LINSERT"
            | b"LPOS"
            | b"LMPOP"
            | b"BLMPOP"
            | b"ZUNION"
            | b"ZINTER"
            | b"ZDIFF"
            | b"ZUNIONSTORE"
            | b"ZINTERSTORE"
            | b"ZDIFFSTORE"
            | b"ZINTERCARD"
            | b"ZRANGESTORE"
            | b"ZRANDMEMBER"
            | b"ZMPOP"
            | b"BZMPOP"
            | b"HRANDFIELD"
            | b"SORT"
            | b"SORT_RO"
    )
}

fn is_stream_command(name: &[u8]) -> bool {
    matches!(
        name,
        b"XADD"
            | b"XLEN"
            | b"XRANGE"
            | b"XREVRANGE"
            | b"XDEL"
            | b"XTRIM"
            | b"XREAD"
            | b"XGROUP"
            | b"XREADGROUP"
            | b"XACK"
            | b"XPENDING"
            | b"XCLAIM"
            | b"XAUTOCLAIM"
            | b"XINFO"
    )
}

pub(crate) fn blocking_timeout(value: &[u8]) -> Result<Option<Duration>, String> {
    let seconds = std::str::from_utf8(value)
        .ok()
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|seconds| seconds.is_finite())
        .ok_or_else(|| "ERR timeout is not a float or out of range".to_string())?;
    if seconds < 0.0 {
        return Err("ERR timeout is negative".into());
    }
    if seconds == 0.0 {
        return Ok(None);
    }
    Duration::try_from_secs_f64(seconds)
        .map(Some)
        .map_err(|_| "ERR timeout is not a float or out of range".into())
}

fn stream_block_timeout(value: &[u8]) -> Result<Option<Duration>, String> {
    let timeout = parse_i64(value)
        .ok_or_else(|| "ERR timeout is not an integer or out of range".to_string())?;
    if timeout < 0 {
        return Err("ERR timeout is negative".into());
    }
    if timeout == 0 {
        return Ok(None);
    }
    let timeout_ms = timeout as u64;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    if now_ms.saturating_add(u128::from(timeout_ms)) > i64::MAX as u128 {
        return Err("ERR timeout is out of range".into());
    }
    Ok(Some(Duration::from_millis(timeout_ms)))
}

fn validate_block_timeout(value: &[u8]) -> Result<(), String> {
    blocking_timeout(value).map(|_| ())
}

fn deadline(now: Instant, amount: i64, unit_ms: bool, cmd: &str) -> Result<Instant, String> {
    let err = || format!("ERR invalid expire time in '{cmd}' command");
    if amount <= 0 {
        return Err(err());
    }
    let d = if unit_ms {
        Duration::from_millis(amount as u64)
    } else {
        Duration::from_secs(amount as u64)
    };
    now.checked_add(d).ok_or_else(err)
}

fn absolute_deadline(value: i64, unit_seconds: bool, command: &str) -> Result<Instant, String> {
    let err = || format!("ERR invalid expire time in '{command}' command");
    let millis = i128::from(value) * if unit_seconds { 1000 } else { 1 };
    let unix_ms = u64::try_from(millis.max(1)).map_err(|_| err())?;
    Ok(clock().instant(unix_ms))
}

fn store_err(e: StoreError) -> String {
    match e {
        StoreError::NotInteger => NOT_INT.into(),
        StoreError::Overflow => "ERR increment or decrement would overflow".into(),
        StoreError::Oom => "OOM command not allowed when used memory > 'maxmemory'.".into(),
        StoreError::StringTooLarge => {
            "ERR string exceeds maximum allowed size (proto-max-bulk-len)".into()
        }
        StoreError::BusyKey => "BUSYKEY Target key name already exists.".into(),
        StoreError::WrongType => {
            "WRONGTYPE Operation against a key holding the wrong kind of value".into()
        }
        StoreError::NoSuchKey => "ERR no such key".into(),
        StoreError::IndexOutOfRange => "ERR index out of range".into(),
        StoreError::InvalidStreamId => {
            "ERR Invalid stream ID specified as stream command argument".into()
        }
        StoreError::StreamIdNotGreater => {
            "ERR The ID specified in XADD is equal or smaller than the target stream top item"
                .into()
        }
        StoreError::NoGroup => "NOGROUP No such key or consumer group".into(),
        StoreError::Migrating => "TRYAGAIN key is being migrated".into(),
        StoreError::HashNotInteger => "ERR hash value is not an integer".into(),
        StoreError::HashNotFloat => "ERR hash value is not a valid float".into(),
        StoreError::HashFloatNonFinite => "ERR increment would produce NaN or Infinity".into(),
        StoreError::ZsetNan => "ERR resulting score is not a number (NaN)".into(),
    }
}

const REDIS_RDB_VERSION: u16 = 12;

fn dump_payload(value: &Value, expires_at: Option<u64>) -> Result<Bytes, String> {
    if let Value::Str(value) = value {
        return dump_rdb_string(value);
    }
    let mut out = BytesMut::new();
    out.extend_from_slice(&[1]);
    out.extend_from_slice(&[match value {
        Value::Str(_) => unreachable!(),
        Value::Hash(_) => 1,
        Value::Set(_) => 5,
        Value::List(_) => 2,
        Value::ZSet(_) => 3,
        Value::Stream(_) => 4,
    }]);
    match expires_at {
        Some(expires_at) => {
            out.extend_from_slice(&[1]);
            out.extend_from_slice(&expires_at.to_be_bytes());
        }
        None => out.extend_from_slice(&[0]),
    }
    match value {
        Value::Str(_) => unreachable!(),
        Value::Hash(fields) => {
            dump_write_count(&mut out, fields.len())?;
            let mut fields: Vec<_> = fields.iter().collect();
            fields.sort_unstable_by_key(|(field, _)| (*field).clone());
            for (field, value) in fields {
                dump_write_bytes(&mut out, field)?;
                dump_write_bytes(&mut out, value)?;
            }
        }
        Value::Set(members) => {
            dump_write_count(&mut out, members.len())?;
            let mut members = members.iter().collect::<Vec<_>>();
            members.sort_unstable();
            for member in members {
                dump_write_bytes(&mut out, member)?;
            }
        }
        Value::List(values) => {
            dump_write_count(&mut out, values.len())?;
            for value in values {
                dump_write_bytes(&mut out, value)?;
            }
        }
        Value::ZSet(values) => {
            let entries = values.ordered();
            dump_write_count(&mut out, entries.len())?;
            for (member, score) in entries {
                dump_write_bytes(&mut out, &member)?;
                out.extend_from_slice(&score.to_bits().to_be_bytes());
            }
        }
        Value::Stream(stream) => {
            dump_write_id(&mut out, stream.last_id);
            out.extend_from_slice(&stream.entries_added.to_be_bytes());
            dump_write_id(&mut out, stream.max_deleted_id);
            dump_write_count(&mut out, stream.entries.len())?;
            for (id, fields) in &stream.entries {
                dump_write_id(&mut out, *id);
                dump_write_count(&mut out, fields.len())?;
                for (field, value) in fields.iter() {
                    dump_write_bytes(&mut out, field)?;
                    dump_write_bytes(&mut out, value)?;
                }
            }
            dump_write_count(&mut out, stream.groups.len())?;
            for (name, group) in &stream.groups {
                dump_write_bytes(&mut out, name)?;
                dump_write_id(&mut out, group.last_delivered);
                match group.entries_read {
                    Some(entries_read) => {
                        out.extend_from_slice(&[1]);
                        out.extend_from_slice(&entries_read.to_be_bytes());
                    }
                    None => out.extend_from_slice(&[0]),
                }
                dump_write_count(&mut out, group.pel.len())?;
                for (id, pending) in &group.pel {
                    dump_write_id(&mut out, *id);
                    dump_write_bytes(&mut out, &pending.consumer)?;
                    out.extend_from_slice(&pending.delivery_ms.to_be_bytes());
                    out.extend_from_slice(&pending.count.to_be_bytes());
                }
                dump_write_count(&mut out, group.consumers.len())?;
                for (consumer_name, consumer) in &group.consumers {
                    dump_write_bytes(&mut out, consumer_name)?;
                    out.extend_from_slice(&consumer.seen_ms.to_be_bytes());
                    out.extend_from_slice(&consumer.active_ms.to_be_bytes());
                    dump_write_count(&mut out, consumer.pel.len())?;
                    for id in &consumer.pel {
                        dump_write_id(&mut out, *id);
                    }
                }
            }
        }
    }
    let checksum = dump_checksum(&out);
    out.extend_from_slice(&checksum.to_be_bytes());
    Ok(out.freeze())
}

fn dump_rdb_string(value: &[u8]) -> Result<Bytes, String> {
    let mut out = BytesMut::with_capacity(value.len().saturating_add(16));
    out.extend_from_slice(&[0]);
    dump_write_rdb_length(&mut out, value.len())?;
    out.extend_from_slice(value);
    out.extend_from_slice(&REDIS_RDB_VERSION.to_le_bytes());
    let checksum = rdb_checksum(&out);
    out.extend_from_slice(&checksum.to_le_bytes());
    Ok(out.freeze())
}

fn dump_write_rdb_length(out: &mut BytesMut, length: usize) -> Result<(), String> {
    if length < 1 << 6 {
        out.extend_from_slice(&[length as u8]);
    } else if length < 1 << 14 {
        out.extend_from_slice(&[0x40 | (length >> 8) as u8, length as u8]);
    } else if let Ok(length) = u32::try_from(length) {
        out.extend_from_slice(&[0x80]);
        out.extend_from_slice(&length.to_be_bytes());
    } else {
        return Err("ERR DUMP payload is too large".into());
    }
    Ok(())
}

fn rdb_checksum(bytes: &[u8]) -> u64 {
    const POLYNOMIAL: u64 = 0x95ac_9329_ac4b_c9b5;
    let mut crc = 0u64;
    for byte in bytes {
        crc ^= u64::from(*byte);
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ POLYNOMIAL
            } else {
                crc >> 1
            };
        }
    }
    crc
}

fn dump_write_id(out: &mut BytesMut, id: crate::stream::StreamId) {
    out.extend_from_slice(&id.ms.to_be_bytes());
    out.extend_from_slice(&id.seq.to_be_bytes());
}

fn dump_write_count(out: &mut BytesMut, count: usize) -> Result<(), String> {
    let count = u32::try_from(count).map_err(|_| "ERR DUMP payload is too large")?;
    out.extend_from_slice(&count.to_be_bytes());
    Ok(())
}

fn dump_write_bytes(out: &mut BytesMut, value: &[u8]) -> Result<(), String> {
    dump_write_count(out, value.len())?;
    out.extend_from_slice(value);
    Ok(())
}

fn dump_checksum(bytes: &[u8]) -> u64 {
    let mut crc = 0u64;
    for byte in bytes {
        crc ^= u64::from(*byte) << 56;
        for _ in 0..8 {
            crc = if crc & (1 << 63) != 0 {
                (crc << 1) ^ 0x42f0_e1eb_a9ea_3693
            } else {
                crc << 1
            };
        }
    }
    crc
}

fn decode_dump_payload(payload: &[u8]) -> Result<(Value, Option<u64>), String> {
    const INVALID: &str = "ERR DUMP payload version or checksum are wrong";
    if payload.first() == Some(&0) {
        return decode_rdb_string_payload(payload);
    }
    if payload.len() < 12 || payload[0] != 1 {
        return Err(INVALID.into());
    }
    let checksum_at = payload.len() - 8;
    let expected = u64::from_be_bytes(
        payload[checksum_at..]
            .try_into()
            .map_err(|_| INVALID.to_string())?,
    );
    if dump_checksum(&payload[..checksum_at]) != expected {
        return Err(INVALID.into());
    }

    let mut reader = DumpReader {
        bytes: &payload[..checksum_at],
        pos: 1,
    };
    let kind = reader.byte().ok_or_else(|| INVALID.to_string())?;
    let expires_at = match reader.byte().ok_or_else(|| INVALID.to_string())? {
        0 => None,
        1 => Some(reader.u64().ok_or_else(|| INVALID.to_string())?),
        _ => return Err(INVALID.into()),
    };
    let value = match kind {
        0 => Value::Str(Bytes::copy_from_slice(
            reader.bytes().ok_or_else(|| INVALID.to_string())?,
        )),
        1 => {
            let count = reader.count().ok_or_else(|| INVALID.to_string())?;
            if count == 0 {
                return Err(INVALID.into());
            }
            let mut fields = std::collections::HashMap::with_capacity(count);
            for _ in 0..count {
                let field =
                    Bytes::copy_from_slice(reader.bytes().ok_or_else(|| INVALID.to_string())?);
                let value =
                    Bytes::copy_from_slice(reader.bytes().ok_or_else(|| INVALID.to_string())?);
                if fields.insert(field, value).is_some() {
                    return Err(INVALID.into());
                }
            }
            Value::Hash(fields)
        }
        5 => {
            let count = reader.count().ok_or_else(|| INVALID.to_string())?;
            if count == 0 {
                return Err(INVALID.into());
            }
            let mut members = std::collections::HashSet::with_capacity(count);
            for _ in 0..count {
                let member =
                    Bytes::copy_from_slice(reader.bytes().ok_or_else(|| INVALID.to_string())?);
                if !members.insert(member) {
                    return Err(INVALID.into());
                }
            }
            Value::Set(members)
        }
        2 => {
            let count = reader.count().ok_or_else(|| INVALID.to_string())?;
            if count == 0 {
                return Err(INVALID.into());
            }
            let mut values = std::collections::VecDeque::with_capacity(count);
            for _ in 0..count {
                values.push_back(Bytes::copy_from_slice(
                    reader.bytes().ok_or_else(|| INVALID.to_string())?,
                ));
            }
            Value::List(values)
        }
        3 => {
            let count = reader.count().ok_or_else(|| INVALID.to_string())?;
            if count == 0 {
                return Err(INVALID.into());
            }
            let mut values = crate::zset::ZSet::new();
            for _ in 0..count {
                let member =
                    Bytes::copy_from_slice(reader.bytes().ok_or_else(|| INVALID.to_string())?);
                let score = f64::from_bits(reader.u64().ok_or_else(|| INVALID.to_string())?);
                if score.is_nan() {
                    return Err(INVALID.into());
                }
                values.insert(score, member);
            }
            Value::ZSet(values)
        }
        4 => {
            let read_id = |reader: &mut DumpReader<'_>| {
                Some(crate::stream::StreamId {
                    ms: reader.u64()?,
                    seq: reader.u64()?,
                })
            };
            let last_id = read_id(&mut reader).ok_or_else(|| INVALID.to_string())?;
            let entries_added = reader.u64().ok_or_else(|| INVALID.to_string())?;
            let max_deleted_id = read_id(&mut reader).ok_or_else(|| INVALID.to_string())?;
            let count = reader.count().ok_or_else(|| INVALID.to_string())?;
            let mut stream = crate::stream::Stream {
                last_id,
                entries_added,
                max_deleted_id,
                ..crate::stream::Stream::default()
            };
            for _ in 0..count {
                let id = read_id(&mut reader).ok_or_else(|| INVALID.to_string())?;
                let fields_count = reader.count().ok_or_else(|| INVALID.to_string())?;
                let mut fields = Vec::with_capacity(fields_count);
                for _ in 0..fields_count {
                    fields.push((
                        Bytes::copy_from_slice(reader.bytes().ok_or_else(|| INVALID.to_string())?),
                        Bytes::copy_from_slice(reader.bytes().ok_or_else(|| INVALID.to_string())?),
                    ));
                }
                if stream
                    .entries
                    .insert(id, fields.into_boxed_slice())
                    .is_some()
                {
                    return Err(INVALID.into());
                }
            }
            let groups_count = reader.count().ok_or_else(|| INVALID.to_string())?;
            for _ in 0..groups_count {
                let name =
                    Bytes::copy_from_slice(reader.bytes().ok_or_else(|| INVALID.to_string())?);
                let last_delivered = read_id(&mut reader).ok_or_else(|| INVALID.to_string())?;
                let entries_read = match reader.byte().ok_or_else(|| INVALID.to_string())? {
                    0 => None,
                    1 => Some(reader.u64().ok_or_else(|| INVALID.to_string())?),
                    _ => return Err(INVALID.into()),
                };
                let pel_count = reader.count().ok_or_else(|| INVALID.to_string())?;
                let mut pel = std::collections::BTreeMap::new();
                for _ in 0..pel_count {
                    let id = read_id(&mut reader).ok_or_else(|| INVALID.to_string())?;
                    let consumer =
                        Bytes::copy_from_slice(reader.bytes().ok_or_else(|| INVALID.to_string())?);
                    let delivery_ms = reader.u64().ok_or_else(|| INVALID.to_string())?;
                    let count = reader.u64().ok_or_else(|| INVALID.to_string())?;
                    if pel
                        .insert(
                            id,
                            crate::stream::Pending {
                                consumer,
                                delivery_ms,
                                count,
                            },
                        )
                        .is_some()
                    {
                        return Err(INVALID.into());
                    }
                }
                let consumers_count = reader.count().ok_or_else(|| INVALID.to_string())?;
                let mut consumers = std::collections::BTreeMap::new();
                for _ in 0..consumers_count {
                    let consumer_name =
                        Bytes::copy_from_slice(reader.bytes().ok_or_else(|| INVALID.to_string())?);
                    let seen_ms = reader.u64().ok_or_else(|| INVALID.to_string())?;
                    let active_ms = reader.u64().ok_or_else(|| INVALID.to_string())?;
                    let consumer_pel_count = reader.count().ok_or_else(|| INVALID.to_string())?;
                    let mut consumer_pel = std::collections::BTreeSet::new();
                    for _ in 0..consumer_pel_count {
                        if !consumer_pel
                            .insert(read_id(&mut reader).ok_or_else(|| INVALID.to_string())?)
                        {
                            return Err(INVALID.into());
                        }
                    }
                    if consumers
                        .insert(
                            consumer_name,
                            crate::stream::Consumer {
                                seen_ms,
                                active_ms,
                                pel: consumer_pel,
                            },
                        )
                        .is_some()
                    {
                        return Err(INVALID.into());
                    }
                }
                if stream
                    .groups
                    .insert(
                        name,
                        crate::stream::Group {
                            last_delivered,
                            entries_read,
                            pel,
                            consumers,
                        },
                    )
                    .is_some()
                {
                    return Err(INVALID.into());
                }
            }
            if !stream.pel_is_partitioned()
                || stream.entries.keys().any(|id| *id > stream.last_id)
                || stream.entries_added < stream.entries.len() as u64
            {
                return Err(INVALID.into());
            }
            Value::Stream(Box::new(stream))
        }
        _ => return Err(INVALID.into()),
    };
    if reader.pos != reader.bytes.len() {
        return Err(INVALID.into());
    }
    Ok((value, expires_at))
}

fn decode_rdb_string_payload(payload: &[u8]) -> Result<(Value, Option<u64>), String> {
    const INVALID: &str = "ERR DUMP payload version or checksum are wrong";
    if payload.len() < 12 || payload[0] != 0 {
        return Err(INVALID.into());
    }
    let checksum_at = payload.len() - 8;
    let version_at = checksum_at.checked_sub(2).ok_or(INVALID)?;
    let version = u16::from_le_bytes(
        payload[version_at..checksum_at]
            .try_into()
            .map_err(|_| INVALID.to_string())?,
    );
    let expected = u64::from_le_bytes(
        payload[checksum_at..]
            .try_into()
            .map_err(|_| INVALID.to_string())?,
    );
    if version == 0
        || version > REDIS_RDB_VERSION
        || rdb_checksum(&payload[..checksum_at]) != expected
    {
        return Err(INVALID.into());
    }
    let (value, consumed) = rdb_read_string(&payload[1..version_at])?;
    if consumed != version_at - 1 {
        return Err(INVALID.into());
    }
    Ok((Value::Str(value), None))
}

fn rdb_read_string(data: &[u8]) -> Result<(Bytes, usize), String> {
    const INVALID: &str = "ERR DUMP payload version or checksum are wrong";
    let first = *data.first().ok_or(INVALID)?;
    let (length, header_len): (usize, usize) = match first >> 6 {
        0 => (usize::from(first & 0x3f), 1),
        1 => {
            let second = *data.get(1).ok_or(INVALID)?;
            ((usize::from(first & 0x3f) << 8) | usize::from(second), 2)
        }
        2 => match first {
            0x80 => {
                let length = u32::from_be_bytes(
                    data.get(1..5)
                        .ok_or(INVALID)?
                        .try_into()
                        .map_err(|_| INVALID.to_string())?,
                );
                (length as usize, 5)
            }
            0x81 => {
                let length = u64::from_le_bytes(
                    data.get(1..9)
                        .ok_or(INVALID)?
                        .try_into()
                        .map_err(|_| INVALID.to_string())?,
                );
                (usize::try_from(length).map_err(|_| INVALID.to_string())?, 9)
            }
            _ => return Err(INVALID.into()),
        },
        _ => return Err(INVALID.into()),
    };
    let end = header_len.checked_add(length).ok_or(INVALID)?;
    let value = data.get(header_len..end).ok_or(INVALID)?;
    Ok((Bytes::copy_from_slice(value), end))
}

struct DumpReader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl DumpReader<'_> {
    fn take(&mut self, size: usize) -> Option<&[u8]> {
        let end = self.pos.checked_add(size)?;
        let value = self.bytes.get(self.pos..end)?;
        self.pos = end;
        Some(value)
    }

    fn byte(&mut self) -> Option<u8> {
        Some(*self.take(1)?.first()?)
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_be_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }

    fn count(&mut self) -> Option<usize> {
        let count = self.u32()? as usize;
        (count <= self.bytes.len().saturating_sub(self.pos) / 4).then_some(count)
    }

    fn bytes(&mut self) -> Option<&[u8]> {
        let len = self.u32()? as usize;
        self.take(len)
    }
}

fn float_arg(b: &[u8]) -> Result<f64, String> {
    std::str::from_utf8(b)
        .ok()
        .and_then(|value| value.parse::<f64>().ok())
        .ok_or_else(|| "ERR value is not a valid float".into())
}

fn parse_set_options(a: &[Bytes], now: Instant) -> Result<(SetOpts, bool), String> {
    arity(a, a.len() >= 3)?;
    let mut opts = SetOpts::default();
    let mut get = false;
    let mut condition_seen = false;
    let mut expiry_seen = false;
    let mut keep_ttl_seen = false;
    let mut i = 3;
    let syntax = || "ERR syntax error".to_string();
    while i < a.len() {
        let mut option = a[i].to_vec();
        option.make_ascii_uppercase();
        match &option[..] {
            b"NX" if !condition_seen => {
                opts.cond = Cond::Nx;
                condition_seen = true;
            }
            b"XX" if !condition_seen => {
                opts.cond = Cond::Xx;
                condition_seen = true;
            }
            b"GET" => get = true,
            b"KEEPTTL" if !expiry_seen && !keep_ttl_seen => {
                opts.keep_ttl = true;
                keep_ttl_seen = true;
            }
            b"EX" | b"PX" if !expiry_seen && !keep_ttl_seen => {
                let value = a.get(i + 1).ok_or_else(syntax)?;
                opts.expires_at = Some(deadline(now, int_arg(value)?, option[0] == b'P', "set")?);
                expiry_seen = true;
                i += 1;
            }
            b"EXAT" | b"PXAT" if !expiry_seen && !keep_ttl_seen => {
                let value = a.get(i + 1).ok_or_else(syntax)?;
                opts.expires_at = Some(absolute_deadline(
                    int_arg(value)?,
                    option.as_slice() == b"EXAT",
                    "set",
                )?);
                expiry_seen = true;
                i += 1;
            }
            _ => return Err(syntax()),
        }
        i += 1;
    }
    Ok((opts, get))
}

#[derive(Clone, Copy)]
enum GetExAction {
    None,
    ExpireAt(Instant),
    Persist,
}

fn parse_getex_options(args: &[Bytes], now: Instant) -> Result<GetExAction, String> {
    arity(args, args.len() >= 2)?;
    if args.len() == 2 {
        return Ok(GetExAction::None);
    }
    if args.len() == 3 && args[2].eq_ignore_ascii_case(b"PERSIST") {
        return Ok(GetExAction::Persist);
    }
    if args.len() != 4 {
        return Err("ERR syntax error".into());
    }
    let option = args[2].to_ascii_uppercase();
    let at = match option.as_slice() {
        b"EX" | b"PX" => deadline(now, int_arg(&args[3])?, option.as_slice() == b"PX", "getex")?,
        b"EXAT" | b"PXAT" => {
            absolute_deadline(int_arg(&args[3])?, option.as_slice() == b"EXAT", "getex")?
        }
        _ => return Err("ERR syntax error".into()),
    };
    Ok(GetExAction::ExpireAt(at))
}

#[derive(Clone, Copy)]
struct LcsOptions {
    len: bool,
    idx: bool,
    min_match_len: usize,
    with_match_len: bool,
}

fn parse_lcs_options(args: &[Bytes]) -> Result<LcsOptions, String> {
    arity(args, args.len() >= 3)?;
    let mut options = LcsOptions {
        len: false,
        idx: false,
        min_match_len: 0,
        with_match_len: false,
    };
    let mut index = 3;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"LEN") {
            options.len = true;
        } else if args[index].eq_ignore_ascii_case(b"IDX") {
            options.idx = true;
        } else if args[index].eq_ignore_ascii_case(b"WITHMATCHLEN") {
            options.with_match_len = true;
        } else if args[index].eq_ignore_ascii_case(b"MINMATCHLEN") {
            let value = args.get(index + 1).ok_or("ERR syntax error")?;
            options.min_match_len = int_arg(value)?.max(0) as usize;
            index += 1;
        } else {
            return Err("ERR syntax error".into());
        }
        index += 1;
    }
    if options.len && options.idx {
        return Err("ERR If you want both the length and indexes, please just use IDX.".into());
    }
    Ok(options)
}

fn string_range_bounds(start: i64, stop: i64, length: usize) -> Option<(usize, usize)> {
    let length = i64::try_from(length).ok()?;
    if length == 0 {
        return None;
    }
    let start = if start < 0 {
        length.saturating_add(start)
    } else {
        start
    }
    .max(0);
    let stop = if stop < 0 {
        length.saturating_add(stop)
    } else {
        stop
    }
    .min(length - 1);
    if start >= length || start > stop {
        return None;
    }
    Some((start as usize, stop as usize + 1))
}

fn notify_new_key(store: &Store, key: &[u8]) {
    store.notify_keyspace_event(crate::notify::CLASS_NEW, b"new", key);
}

fn notify_deleted_key(store: &Store, key: &[u8]) {
    store.notify_keyspace_event(crate::notify::CLASS_GENERIC, b"del", key);
}

fn notify_change(store: &Store, class: u32, event: &[u8], key: &[u8], created: bool) {
    if created {
        notify_new_key(store, key);
    }
    store.notify_keyspace_event(class, event, key);
}

fn keymiss_delivery_enabled(store: &Store) -> bool {
    let events = store.keyspace_events();
    events.enabled(crate::notify::CLASS_KEYMISS)
        && events
            .pubsub
            .get()
            .is_some_and(|pubsub| pubsub.has_active_subscriptions())
}

fn txn_key_misses(store: &Store, txn: &mut Txn<'_>, keys: &[Bytes], now: Instant) -> Vec<Bytes> {
    if !keymiss_delivery_enabled(store) {
        return Vec::new();
    }
    let mut misses = Vec::new();
    for key in keys {
        if txn.exists(std::slice::from_ref(key), now) == 0 {
            misses.push(key.clone());
        }
    }
    misses
}

fn notify_key_misses(store: &Store, keys: &[Bytes]) {
    for key in keys {
        store.notify_keyspace_event(crate::notify::CLASS_KEYMISS, b"keymiss", key);
    }
}

fn notify_read_misses(name: &[u8], args: &[Bytes], store: &Store, now: Instant) {
    if !keymiss_delivery_enabled(store) {
        return;
    }
    let name = name.to_ascii_uppercase();
    if matches!(name.as_slice(), b"SORT" | b"SORT_RO") || !is_readonly_command(&name) {
        return;
    }
    for key in command_keys(&name, args).0 {
        if store.exists(std::slice::from_ref(&key), now) == 0 {
            store.notify_keyspace_event(crate::notify::CLASS_KEYMISS, b"keymiss", &key);
        }
    }
}

fn notify_txn_read_misses(
    name: &[u8],
    args: &[Bytes],
    store: &Store,
    txn: &mut Txn<'_>,
    now: Instant,
) {
    if !keymiss_delivery_enabled(store) {
        return;
    }
    let name = name.to_ascii_uppercase();
    if matches!(name.as_slice(), b"SORT" | b"SORT_RO") || !is_readonly_command(&name) {
        return;
    }
    for key in command_keys(&name, args).0 {
        if txn.exists(std::slice::from_ref(&key), now) == 0 {
            store.notify_keyspace_event(crate::notify::CLASS_KEYMISS, b"keymiss", &key);
        }
    }
}

fn execute_string_command(
    name: &[u8],
    args: &[Bytes],
    store: &Store,
    txn: &mut Txn<'_>,
    now: Instant,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    match name {
        b"APPEND" => {
            arity(args, args.len() == 3)?;
            let old = txn.get_checked(&args[1], now).map_err(store_err)?;
            let offset = old.as_ref().map_or(0, |value| value.len());
            let length = txn
                .set_range(&args[1], offset, &args[2], now)
                .map_err(store_err)?;
            if length > offset {
                notify_change(
                    store,
                    crate::notify::CLASS_STRING,
                    b"append",
                    &args[1],
                    old.is_none(),
                );
            }
            resp::int(out, length as i64);
        }
        b"STRLEN" => {
            arity(args, args.len() == 2)?;
            let value = txn.get_checked(&args[1], now).map_err(store_err)?;
            resp::int(out, value.map_or(0, |value| value.len()) as i64);
        }
        b"GETRANGE" | b"SUBSTR" => {
            arity(args, args.len() == 4)?;
            let value = txn
                .get_checked(&args[1], now)
                .map_err(store_err)?
                .unwrap_or_default();
            match string_range_bounds(int_arg(&args[2])?, int_arg(&args[3])?, value.len()) {
                Some((start, end)) => resp::bulk(out, &value[start..end]),
                None => resp::bulk(out, b""),
            }
        }
        b"SETRANGE" => {
            arity(args, args.len() == 4)?;
            let offset = int_arg(&args[2])?;
            if offset < 0 {
                return Err("ERR offset is out of range".into());
            }
            let old = txn.get_checked(&args[1], now).map_err(store_err)?;
            let length = txn
                .set_range(&args[1], offset as usize, &args[3], now)
                .map_err(store_err)?;
            let current = txn.get_checked(&args[1], now).map_err(store_err)?;
            if current != old {
                notify_change(
                    store,
                    crate::notify::CLASS_STRING,
                    b"setrange",
                    &args[1],
                    old.is_none(),
                );
            }
            resp::int(out, length as i64);
        }
        b"GETSET" => {
            arity(args, args.len() == 3)?;
            let old = txn.get_checked(&args[1], now).map_err(store_err)?;
            let (_, previous) = txn
                .set(args[1].clone(), args[2].clone(), SetOpts::default(), now)
                .map_err(store_err)?;
            if old.is_none() {
                store.notify_keyspace_event(crate::notify::CLASS_KEYMISS, b"keymiss", &args[1]);
            }
            notify_change(
                store,
                crate::notify::CLASS_STRING,
                b"set",
                &args[1],
                previous.is_none(),
            );
            match old {
                Some(value) => resp::bulk(out, &value),
                None => resp::null(out),
            }
        }
        b"GETDEL" => {
            arity(args, args.len() == 2)?;
            let old = txn.get_checked(&args[1], now).map_err(store_err)?;
            if old.is_some() {
                txn.del(&args[1..2], now);
                store.notify_keyspace_event(crate::notify::CLASS_GENERIC, b"del", &args[1]);
            } else {
                store.notify_keyspace_event(crate::notify::CLASS_KEYMISS, b"keymiss", &args[1]);
            }
            match old {
                Some(value) => resp::bulk(out, &value),
                None => resp::null(out),
            }
        }
        b"GETEX" => {
            let action = parse_getex_options(args, now)?;
            let value = txn.get_checked(&args[1], now).map_err(store_err)?;
            if value.is_some() {
                match action {
                    GetExAction::None => {}
                    GetExAction::ExpireAt(at) => {
                        if txn.expire_at(&args[1], at, now) && at > now {
                            store.notify_keyspace_event(
                                crate::notify::CLASS_GENERIC,
                                b"expire",
                                &args[1],
                            );
                        }
                    }
                    GetExAction::Persist => {
                        if txn.persist(&args[1], now) {
                            store.notify_keyspace_event(
                                crate::notify::CLASS_GENERIC,
                                b"persist",
                                &args[1],
                            );
                        }
                    }
                }
            } else {
                store.notify_keyspace_event(crate::notify::CLASS_KEYMISS, b"keymiss", &args[1]);
            }
            match value {
                Some(value) => resp::bulk(out, &value),
                None => resp::null(out),
            }
        }
        b"SETNX" => {
            arity(args, args.len() == 3)?;
            let (ok, previous) = txn
                .set(
                    args[1].clone(),
                    args[2].clone(),
                    SetOpts {
                        cond: Cond::Nx,
                        ..SetOpts::default()
                    },
                    now,
                )
                .map_err(store_err)?;
            if ok {
                notify_change(
                    store,
                    crate::notify::CLASS_STRING,
                    b"set",
                    &args[1],
                    previous.is_none(),
                );
            }
            resp::int(out, if ok { 1 } else { 0 });
        }
        b"SETEX" | b"PSETEX" => {
            arity(args, args.len() == 4)?;
            let seconds = name == b"SETEX";
            let expires_at = deadline(
                now,
                int_arg(&args[2])?,
                !seconds,
                if seconds { "setex" } else { "psetex" },
            )?;
            let (_, previous) = txn
                .set(
                    args[1].clone(),
                    args[3].clone(),
                    SetOpts {
                        expires_at: Some(expires_at),
                        ..SetOpts::default()
                    },
                    now,
                )
                .map_err(store_err)?;
            notify_change(
                store,
                crate::notify::CLASS_STRING,
                b"set",
                &args[1],
                previous.is_none(),
            );
            store.notify_keyspace_event(crate::notify::CLASS_GENERIC, b"expire", &args[1]);
            resp::simple(out, "OK");
        }
        b"MSETNX" => {
            arity(args, args.len() >= 3 && args.len() % 2 == 1)?;
            let pairs = args[1..]
                .chunks(2)
                .map(|pair| (pair[0].clone(), pair[1].clone()))
                .collect();
            let ok = txn.msetnx(pairs, now).map_err(store_err)?;
            if ok {
                for pair in args[1..].chunks(2) {
                    notify_change(store, crate::notify::CLASS_STRING, b"set", &pair[0], true);
                }
            }
            resp::int(out, if ok { 1 } else { 0 });
        }
        b"INCRBYFLOAT" => {
            arity(args, args.len() == 3)?;
            let current = txn.get_checked(&args[1], now).map_err(store_err)?;
            let created = current.is_none();
            let current = current.unwrap_or_else(|| Bytes::from_static(b"0"));
            let value =
                crate::float::increment(&current, &args[2]).map_err(|error| match error {
                    crate::float::Error::Invalid => "ERR value is not a valid float",
                    crate::float::Error::NonFinite => "ERR increment would produce NaN or Infinity",
                    crate::float::Error::Formatting => "ERR value is not a valid float",
                })?;
            txn.set(
                args[1].clone(),
                Bytes::copy_from_slice(&value),
                SetOpts {
                    keep_ttl: true,
                    ..SetOpts::default()
                },
                now,
            )
            .map_err(store_err)?;
            notify_change(
                store,
                crate::notify::CLASS_STRING,
                b"incrbyfloat",
                &args[1],
                created,
            );
            resp::bulk(out, &value);
        }
        b"LCS" => {
            let options = parse_lcs_options(args)?;
            let get_value = |txn: &mut Txn<'_>, key: &[u8]| {
                txn.get_checked(key, now)
                    .map(|value| value.unwrap_or_default())
                    .map_err(|error| match error {
                        StoreError::WrongType => {
                            "ERR The specified keys must contain string values".into()
                        }
                        error => store_err(error),
                    })
            };
            let first = get_value(txn, &args[1])?;
            let second = get_value(txn, &args[2])?;
            let computed = crate::lcs::compute(&first, &second, options.idx || !options.len)
                .map_err(|error| match error {
                    crate::lcs::Error::TooLong => "ERR String too long for LCS",
                    crate::lcs::Error::TooMuchMemory => {
                        "ERR Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len"
                    }
                    crate::lcs::Error::Allocation => {
                        "ERR Insufficient memory, failed allocating transient memory for LCS"
                    }
                })?;
            if options.idx {
                resp::map_len(out, 2);
                resp::bulk(out, b"matches");
                let matches = computed
                    .matches
                    .iter()
                    .filter(|item| item.len >= options.min_match_len)
                    .collect::<Vec<_>>();
                resp::array_len(out, matches.len());
                for item in matches {
                    resp::array_len(out, if options.with_match_len { 3 } else { 2 });
                    resp::array_len(out, 2);
                    resp::int(out, item.a_start as i64);
                    resp::int(out, item.a_end as i64);
                    resp::array_len(out, 2);
                    resp::int(out, item.b_start as i64);
                    resp::int(out, item.b_end as i64);
                    if options.with_match_len {
                        resp::int(out, item.len as i64);
                    }
                }
                resp::bulk(out, b"len");
                resp::int(out, computed.length as i64);
            } else if options.len {
                resp::int(out, computed.length as i64);
            } else {
                resp::bulk(out, &computed.value);
            }
        }
        _ => return Err("ERR syntax error".into()),
    }
    Ok(())
}

fn normalize_bitmap_range(start: i64, end: i64, total: usize) -> Option<(usize, usize)> {
    if total == 0 {
        return None;
    }
    let total = i128::try_from(total).ok()?;
    let mut start = i128::from(start);
    let mut end = i128::from(end);
    if start < 0 {
        start += total;
    }
    if end < 0 {
        end += total;
    }
    start = start.max(0);
    end = end.max(0).min(total - 1);
    if start > end || start >= total {
        return None;
    }
    Some((usize::try_from(start).ok()?, usize::try_from(end).ok()?))
}

fn bitfield_raw(
    data: &[u8],
    overlay: &std::collections::BTreeMap<usize, u8>,
    offset: u64,
    width: u8,
) -> u64 {
    let mut value = 0u64;
    for index in 0..u64::from(width) {
        let position = offset + index;
        let byte_index = (position / 8) as usize;
        let byte = overlay
            .get(&byte_index)
            .copied()
            .or_else(|| data.get(byte_index).copied())
            .unwrap_or(0);
        let bit = (byte >> (7 - (position % 8) as u8)) & 1;
        value = (value << 1) | u64::from(bit);
    }
    value
}

fn bitfield_value(raw: u64, ty: BitfieldType) -> i64 {
    if ty.signed {
        crate::bitmap::signed_value(raw, ty.width)
    } else {
        raw as i64
    }
}

fn bitfield_result(
    value: i128,
    ty: BitfieldType,
    overflow: BitfieldOverflow,
) -> Option<(u64, i64)> {
    let (minimum, maximum) = if ty.signed {
        let maximum = (1i128 << (ty.width - 1)) - 1;
        (-maximum - 1, maximum)
    } else {
        (0, (1i128 << ty.width) - 1)
    };
    let value = if value < minimum || value > maximum {
        match overflow {
            BitfieldOverflow::Fail => return None,
            BitfieldOverflow::Sat => value.clamp(minimum, maximum),
            BitfieldOverflow::Wrap => {
                let modulus = 1i128 << ty.width;
                let raw = value.rem_euclid(modulus) as u64;
                let signed = crate::bitmap::signed_value(raw, ty.width);
                return Some((raw, if ty.signed { signed } else { raw as i64 }));
            }
        }
    } else {
        value
    };
    let raw = (value as u64)
        & if ty.width == 64 {
            u64::MAX
        } else {
            (1u64 << ty.width) - 1
        };
    Some((raw, if ty.signed { value as i64 } else { raw as i64 }))
}

fn execute_bitmap_command(
    name: &[u8],
    args: &[Bytes],
    store: &Store,
    txn: &mut Txn<'_>,
    now: Instant,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    match name {
        b"GETBIT" => {
            let offset = parse_bit_offset(&args[2])?;
            let value = txn
                .get_checked(&args[1], now)
                .map_err(store_err)?
                .map_or(0, |data| crate::bitmap::get_bit(&data, offset));
            resp::int(out, i64::from(value));
        }
        b"SETBIT" => {
            let offset = parse_bit_offset(&args[2])?;
            let value = int_arg(&args[3])? as u8;
            let old = txn.get_checked(&args[1], now).map_err(store_err)?;
            let data = old.as_deref().unwrap_or_default();
            let old_bit = crate::bitmap::get_bit(data, offset);
            let byte_index = (offset / 8) as usize;
            if byte_index >= data.len() || old_bit != value {
                let mut byte = [data.get(byte_index).copied().unwrap_or(0)];
                crate::bitmap::set_bit(&mut byte, offset % 8, value);
                txn.set_range(&args[1], byte_index, &byte, now)
                    .map_err(store_err)?;
                notify_change(
                    store,
                    crate::notify::CLASS_STRING,
                    b"setbit",
                    &args[1],
                    old.is_none(),
                );
            }
            resp::int(out, i64::from(old_bit));
        }
        b"BITCOUNT" => {
            let data = txn
                .get_checked(&args[1], now)
                .map_err(store_err)?
                .unwrap_or_default();
            let count = if args.len() == 2 {
                crate::bitmap::count_bytes(&data)
            } else {
                let bit_mode = args.len() == 5 && args[4].eq_ignore_ascii_case(b"BIT");
                let total = if bit_mode {
                    data.len().saturating_mul(8)
                } else {
                    data.len()
                };
                normalize_bitmap_range(int_arg(&args[2])?, int_arg(&args[3])?, total).map_or(
                    0,
                    |(start, end)| {
                        if bit_mode {
                            crate::bitmap::count_bits(&data, start as u64, end as u64)
                        } else {
                            crate::bitmap::count_bytes(&data[start..=end])
                        }
                    },
                )
            };
            resp::int(out, count as i64);
        }
        b"BITPOS" => {
            let bit = int_arg(&args[2])? as u8;
            let value = txn.get_checked(&args[1], now).map_err(store_err)?;
            let Some(data) = value else {
                resp::int(out, if bit == 0 { 0 } else { -1 });
                return Ok(());
            };
            let bit_mode = args.len() == 6 && args[5].eq_ignore_ascii_case(b"BIT");
            let units = if bit_mode {
                data.len().saturating_mul(8)
            } else {
                data.len()
            };
            let start = if args.len() >= 4 {
                int_arg(&args[3])?
            } else {
                0
            };
            let end_given = args.len() >= 5;
            let end = if end_given {
                int_arg(&args[4])?
            } else {
                i64::try_from(units).unwrap_or(i64::MAX) - 1
            };
            let range = normalize_bitmap_range(start, end, units);
            let found = range.and_then(|(start, end)| {
                let (start_bit, end_bit) = if bit_mode {
                    (start as u64, end as u64)
                } else {
                    (start as u64 * 8, end as u64 * 8 + 7)
                };
                crate::bitmap::find_bit_in_range(&data, start_bit, end_bit, bit)
                    .map(|offset| offset as i64)
            });
            let result = found.unwrap_or_else(|| {
                if range.is_some() && !end_given && bit == 0 && units > 0 {
                    (data.len() * 8) as i64
                } else {
                    -1
                }
            });
            resp::int(out, result);
        }
        b"BITOP" => {
            let op = args[1].to_ascii_uppercase();
            let notify_misses = keymiss_delivery_enabled(store);
            let mut missing_sources = Vec::new();
            let mut sources = Vec::with_capacity(args.len() - 3);
            for key in &args[3..] {
                let value = txn.get_checked(key, now).map_err(store_err)?;
                if notify_misses && value.is_none() {
                    missing_sources.push(key.clone());
                }
                sources.push(value.unwrap_or_default());
            }
            let destination_exists = txn.exists(std::slice::from_ref(&args[2]), now) != 0;
            let length = sources.iter().map(Bytes::len).max().unwrap_or(0);
            if length == 0 {
                let deleted = txn.del(std::slice::from_ref(&args[2]), now);
                notify_key_misses(store, &missing_sources);
                if deleted != 0 {
                    store.notify_keyspace_event(crate::notify::CLASS_GENERIC, b"del", &args[2]);
                }
            } else {
                let mut output = vec![0; length];
                for (index, byte) in output.iter_mut().enumerate() {
                    *byte = match op.as_slice() {
                        b"NOT" => !sources[0].get(index).copied().unwrap_or(0),
                        b"AND" => sources.iter().fold(0xff, |value, source| {
                            value & source.get(index).copied().unwrap_or(0)
                        }),
                        b"OR" => sources.iter().fold(0, |value, source| {
                            value | source.get(index).copied().unwrap_or(0)
                        }),
                        _ => sources.iter().fold(0, |value, source| {
                            value ^ source.get(index).copied().unwrap_or(0)
                        }),
                    };
                }
                txn.set(
                    args[2].clone(),
                    Bytes::from(output),
                    SetOpts::default(),
                    now,
                )
                .map_err(store_err)?;
                notify_key_misses(store, &missing_sources);
                notify_change(
                    store,
                    crate::notify::CLASS_STRING,
                    b"set",
                    &args[2],
                    !destination_exists,
                );
            }
            resp::int(out, length as i64);
        }
        b"BITFIELD" | b"BITFIELD_RO" => {
            let operations = parse_bitfield_ops(name, args)?;
            let stored = txn.get_checked(&args[1], now).map_err(store_err)?;
            let created = stored.is_none();
            let key_miss = created
                && name == b"BITFIELD"
                && operations
                    .iter()
                    .any(|operation| matches!(operation, BitfieldOp::Get { .. }))
                && keymiss_delivery_enabled(store);
            let data = stored.unwrap_or_default();
            let mut overlay = std::collections::BTreeMap::new();
            let mut ranges = Vec::<(usize, Bytes)>::new();
            let mut replies = Vec::<Option<i64>>::with_capacity(operations.len());
            for operation in operations {
                match operation {
                    BitfieldOp::Get { ty, offset } => {
                        replies.push(Some(bitfield_value(
                            bitfield_raw(&data, &overlay, offset, ty.width),
                            ty,
                        )));
                    }
                    BitfieldOp::Set {
                        ty,
                        offset,
                        value,
                        overflow,
                    } => {
                        let old = bitfield_raw(&data, &overlay, offset, ty.width);
                        let Some((new, _)) = bitfield_result(i128::from(value), ty, overflow)
                        else {
                            replies.push(None);
                            continue;
                        };
                        replies.push(Some(bitfield_value(old, ty)));
                        let start = (offset / 8) as usize;
                        let end = ((offset + u64::from(ty.width) - 1) / 8) as usize;
                        let mut span = (start..=end)
                            .map(|index| {
                                overlay
                                    .get(&index)
                                    .copied()
                                    .or_else(|| data.get(index).copied())
                                    .unwrap_or(0)
                            })
                            .collect::<Vec<_>>();
                        crate::bitmap::write_bits(
                            &mut span,
                            offset - start as u64 * 8,
                            ty.width,
                            new,
                        );
                        let changed = (start..=end).any(|index| {
                            span[index - start]
                                != overlay
                                    .get(&index)
                                    .copied()
                                    .or_else(|| data.get(index).copied())
                                    .unwrap_or(0)
                        });
                        for (index, byte) in (start..=end).zip(span.iter().copied()) {
                            overlay.insert(index, byte);
                        }
                        if changed || end >= data.len() {
                            ranges.push((start, Bytes::from(span)));
                        }
                    }
                    BitfieldOp::IncrBy {
                        ty,
                        offset,
                        increment,
                        overflow,
                    } => {
                        let old = bitfield_raw(&data, &overlay, offset, ty.width);
                        let old_value = if ty.signed {
                            i128::from(crate::bitmap::signed_value(old, ty.width))
                        } else {
                            i128::from(old)
                        };
                        let Some((new, result)) =
                            bitfield_result(old_value + i128::from(increment), ty, overflow)
                        else {
                            replies.push(None);
                            continue;
                        };
                        replies.push(Some(result));
                        let start = (offset / 8) as usize;
                        let end = ((offset + u64::from(ty.width) - 1) / 8) as usize;
                        let mut span = (start..=end)
                            .map(|index| {
                                overlay
                                    .get(&index)
                                    .copied()
                                    .or_else(|| data.get(index).copied())
                                    .unwrap_or(0)
                            })
                            .collect::<Vec<_>>();
                        crate::bitmap::write_bits(
                            &mut span,
                            offset - start as u64 * 8,
                            ty.width,
                            new,
                        );
                        let changed = (start..=end).any(|index| {
                            span[index - start]
                                != overlay
                                    .get(&index)
                                    .copied()
                                    .or_else(|| data.get(index).copied())
                                    .unwrap_or(0)
                        });
                        for (index, byte) in (start..=end).zip(span.iter().copied()) {
                            overlay.insert(index, byte);
                        }
                        if changed || end >= data.len() {
                            ranges.push((start, Bytes::from(span)));
                        }
                    }
                }
            }
            let wrote = !ranges.is_empty();
            if wrote {
                txn.set_ranges(&args[1], &ranges, now).map_err(store_err)?;
            }
            if key_miss {
                notify_key_misses(store, std::slice::from_ref(&args[1]));
            }
            if wrote {
                notify_change(
                    store,
                    crate::notify::CLASS_STRING,
                    b"setbit",
                    &args[1],
                    created,
                );
            }
            resp::array_len(out, replies.len());
            for reply in replies {
                match reply {
                    Some(value) => resp::int(out, value),
                    None => resp::null(out),
                }
            }
        }
        _ => return Err("ERR syntax error".into()),
    }
    Ok(())
}

fn hll_error(error: crate::hll::Error) -> String {
    match error {
        crate::hll::Error::WrongType => {
            "WRONGTYPE Key is not a valid HyperLogLog string value.".into()
        }
        crate::hll::Error::InvalidObject => "INVALIDOBJ Corrupted HLL object detected".into(),
    }
}

fn execute_hll_command(
    name: &[u8],
    args: &[Bytes],
    store: &Store,
    txn: &mut Txn<'_>,
    now: Instant,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    match name {
        b"PFADD" => {
            let created = txn.exists(std::slice::from_ref(&args[1]), now) == 0;
            let changed = txn
                .pfadd(&args[1], &args[2..], now)
                .map_err(store_err)?
                .map_err(hll_error)?;
            if changed {
                notify_change(
                    store,
                    crate::notify::CLASS_STRING,
                    b"pfadd",
                    &args[1],
                    created,
                );
            }
            resp::int(out, i64::from(changed));
        }
        b"PFCOUNT" => {
            let mut values = Vec::with_capacity(args.len() - 1);
            for key in &args[1..] {
                values.push(txn.get_checked(key, now).map_err(store_err)?);
            }
            let count = if values.len() == 1 {
                match values[0].as_deref() {
                    Some(value) => {
                        let (count, cached) = crate::hll::cardinality(value).map_err(hll_error)?;
                        if let Some(cached) = cached {
                            txn.cache_string(&args[1], cached, now).map_err(store_err)?;
                        }
                        count
                    }
                    None => 0,
                }
            } else {
                crate::hll::union_cardinality(&values).map_err(hll_error)?
            };
            resp::int(out, count.min(i64::MAX as u64) as i64);
        }
        b"PFMERGE" => {
            let notify_misses = keymiss_delivery_enabled(store);
            let mut missing_keys = Vec::new();
            let mut values = Vec::with_capacity(args.len() - 1);
            for key in &args[1..] {
                let value = txn.get_checked(key, now).map_err(store_err)?;
                if notify_misses && value.is_none() {
                    missing_keys.push(key.clone());
                }
                values.push(value);
            }
            let inputs = values
                .iter()
                .map(|value| value.as_deref())
                .collect::<Vec<_>>();
            let (value, changed, created) =
                crate::hll::merge(&inputs, values[0].as_deref()).map_err(hll_error)?;
            if changed {
                txn.set(
                    args[1].clone(),
                    value,
                    SetOpts {
                        keep_ttl: !created,
                        ..SetOpts::default()
                    },
                    now,
                )
                .map_err(store_err)?;
            }
            notify_key_misses(store, &missing_keys);
            notify_change(
                store,
                crate::notify::CLASS_STRING,
                b"pfadd",
                &args[1],
                created,
            );
            resp::simple(out, "OK");
        }
        b"PFDEBUG" => {
            let subcommand = args[1].to_ascii_uppercase();
            let value = txn
                .get_checked(&args[2], now)
                .map_err(store_err)?
                .ok_or_else(|| "ERR The specified key does not exist".to_string())?;
            match subcommand.as_slice() {
                b"ENCODING" => {
                    let encoding = crate::hll::encoding(&value).map_err(hll_error)?;
                    resp::simple(
                        out,
                        match encoding {
                            crate::hll::Encoding::Dense => "dense",
                            crate::hll::Encoding::Sparse => "sparse",
                        },
                    );
                }
                b"TODENSE" => {
                    let (dense, changed) = crate::hll::to_dense(&value).map_err(hll_error)?;
                    if changed {
                        txn.set(
                            args[2].clone(),
                            dense,
                            SetOpts {
                                keep_ttl: true,
                                ..SetOpts::default()
                            },
                            now,
                        )
                        .map_err(store_err)?;
                    }
                    resp::int(out, i64::from(changed));
                }
                b"GETREG" => {
                    let (dense, changed) = crate::hll::to_dense(&value).map_err(hll_error)?;
                    if changed {
                        txn.set(
                            args[2].clone(),
                            dense.clone(),
                            SetOpts {
                                keep_ttl: true,
                                ..SetOpts::default()
                            },
                            now,
                        )
                        .map_err(store_err)?;
                    }
                    let registers = crate::hll::registers(&dense).map_err(hll_error)?;
                    resp::array_len(out, registers.len());
                    for value in registers {
                        resp::int(out, i64::from(value));
                    }
                }
                _ => return Err("ERR syntax error".into()),
            }
        }
        _ => return Err("ERR syntax error".into()),
    }
    Ok(())
}

struct ScanArgs {
    cursor: u64,
    count: usize,
    pattern: Option<Bytes>,
    type_filter: Option<Bytes>,
}

fn parse_scan_args(args: &[Bytes]) -> Result<ScanArgs, String> {
    arity(args, args.len() >= 2)?;
    if args[1].is_empty() || !args[1].iter().all(|byte| byte.is_ascii_digit()) {
        return Err("ERR invalid cursor".into());
    }
    let cursor = std::str::from_utf8(&args[1])
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| "ERR invalid cursor".to_string())?;
    let mut parsed = ScanArgs {
        cursor,
        count: 10,
        pattern: None,
        type_filter: None,
    };
    let mut seen_match = false;
    let mut seen_count = false;
    let mut seen_type = false;
    let mut index = 2;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"MATCH") && !seen_match {
            let Some(pattern) = args.get(index + 1) else {
                return Err("ERR syntax error".into());
            };
            parsed.pattern = Some(pattern.clone());
            seen_match = true;
            index += 2;
        } else if args[index].eq_ignore_ascii_case(b"COUNT") && !seen_count {
            let Some(count) = args.get(index + 1) else {
                return Err("ERR syntax error".into());
            };
            let count = int_arg(count)?;
            if count < 0 {
                return Err("ERR value is not an integer or out of range".into());
            }
            parsed.count = count as usize;
            seen_count = true;
            index += 2;
        } else if args[index].eq_ignore_ascii_case(b"TYPE") && !seen_type {
            let Some(value_type) = args.get(index + 1) else {
                return Err("ERR syntax error".into());
            };
            if ![
                b"string".as_slice(),
                b"list",
                b"set",
                b"zset",
                b"hash",
                b"stream",
            ]
            .iter()
            .any(|candidate| value_type.eq_ignore_ascii_case(candidate))
            {
                return Err("ERR invalid type argument".into());
            }
            parsed.type_filter = Some(Bytes::from(value_type.to_ascii_lowercase()));
            seen_type = true;
            index += 2;
        } else {
            return Err("ERR syntax error".into());
        }
    }
    Ok(parsed)
}

struct CollectionScanArgs {
    cursor: u64,
    count: usize,
    pattern: Option<Bytes>,
    no_values: bool,
}

fn parse_collection_scan_args(name: &[u8], args: &[Bytes]) -> Result<CollectionScanArgs, String> {
    arity(args, args.len() >= 3)?;
    let cursor = &args[2];
    if cursor.is_empty() || !cursor.iter().all(|byte| byte.is_ascii_digit()) {
        return Err("ERR invalid cursor".into());
    }
    let cursor = std::str::from_utf8(cursor)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| "ERR invalid cursor".to_string())?;
    let mut parsed = CollectionScanArgs {
        cursor,
        count: 10,
        pattern: None,
        no_values: false,
    };
    let mut seen_match = false;
    let mut seen_count = false;
    let mut index = 3;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"MATCH") && !seen_match {
            parsed.pattern = Some(
                args.get(index + 1)
                    .ok_or_else(|| "ERR syntax error".to_string())?
                    .clone(),
            );
            seen_match = true;
            index += 2;
        } else if args[index].eq_ignore_ascii_case(b"COUNT") && !seen_count {
            let count = int_arg(args.get(index + 1).ok_or("ERR syntax error")?)?;
            if count < 0 {
                return Err("ERR value is not an integer or out of range".into());
            }
            parsed.count = count as usize;
            seen_count = true;
            index += 2;
        } else if args[index].eq_ignore_ascii_case(b"NOVALUES") && name != b"HSCAN" {
            return Err("ERR NOVALUES option can only be used in HSCAN".into());
        } else if name == b"HSCAN"
            && args[index].eq_ignore_ascii_case(b"NOVALUES")
            && !parsed.no_values
        {
            parsed.no_values = true;
            index += 1;
        } else {
            return Err("ERR syntax error".into());
        }
    }
    Ok(parsed)
}

fn scan_command(
    args: &[Bytes],
    now: Instant,
    out: &mut dyn resp::ReplyOutput,
    scan: impl FnOnce(u64, usize, Option<&[u8]>, Option<&[u8]>, Instant) -> Option<(u64, Vec<Bytes>)>,
) -> R {
    let parsed = parse_scan_args(args)?;
    let (cursor, keys) = scan(
        parsed.cursor,
        parsed.count,
        parsed.pattern.as_deref(),
        parsed.type_filter.as_deref(),
        now,
    )
    .ok_or_else(|| "ERR invalid cursor".to_string())?;
    resp::array_len(out, 2);
    let mut cursor_buf = itoa::Buffer::new();
    resp::bulk(out, cursor_buf.format(cursor).as_bytes());
    resp::array_len(out, keys.len());
    for key in keys {
        resp::bulk(out, &key);
    }
    Ok(())
}

fn validate_queued(name: &[u8], a: &[Bytes], cx: &Ctx<'_>) -> R {
    if cx.repl.is_replica()
        && matches!(
            name,
            b"SET"
                | b"DEL"
                | b"UNLINK"
                | b"INCR"
                | b"DECR"
                | b"INCRBY"
                | b"DECRBY"
                | b"MSET"
                | b"APPEND"
                | b"SETRANGE"
                | b"GETSET"
                | b"GETDEL"
                | b"GETEX"
                | b"SETNX"
                | b"SETEX"
                | b"PSETEX"
                | b"MSETNX"
                | b"INCRBYFLOAT"
                | b"SETBIT"
                | b"BITFIELD"
                | b"BITOP"
                | b"PFADD"
                | b"PFMERGE"
                | b"PFDEBUG"
                | b"HSET"
                | b"HSETNX"
                | b"HDEL"
                | b"HINCRBY"
                | b"HINCRBYFLOAT"
                | b"ZADD"
                | b"ZINCRBY"
                | b"ZREM"
                | b"ZPOPMIN"
                | b"ZPOPMAX"
                | b"BZPOPMIN"
                | b"BZPOPMAX"
                | b"ZREMRANGEBYSCORE"
                | b"ZREMRANGEBYRANK"
                | b"ZREMRANGEBYLEX"
                | b"XADD"
                | b"XDEL"
                | b"XTRIM"
                | b"XGROUP"
                | b"XREADGROUP"
                | b"XACK"
                | b"XCLAIM"
                | b"XAUTOCLAIM"
                | b"EXPIRE"
                | b"PEXPIRE"
                | b"PERSIST"
                | b"LPUSH"
                | b"RPUSH"
                | b"LPUSHX"
                | b"RPUSHX"
                | b"LPOP"
                | b"RPOP"
                | b"LSET"
                | b"LTRIM"
                | b"LREM"
                | b"LMOVE"
                | b"BLPOP"
                | b"BRPOP"
                | b"BLMOVE"
                | b"SADD"
                | b"SREM"
                | b"SPOP"
                | b"SMOVE"
                | b"SINTERSTORE"
                | b"SUNIONSTORE"
                | b"SDIFFSTORE"
                | b"RENAME"
                | b"RENAMENX"
                | b"LINSERT"
                | b"LMPOP"
                | b"BLMPOP"
                | b"ZUNIONSTORE"
                | b"ZINTERSTORE"
                | b"ZDIFFSTORE"
                | b"ZRANGESTORE"
                | b"ZMPOP"
                | b"BZMPOP"
                | b"SORT"
                | b"FLUSHALL"
                | b"FLUSHDB"
        )
    {
        return Err("READONLY You can't write against a read only replica.".into());
    }
    if matches!(
        name,
        b"SAVE"
            | b"BGSAVE"
            | b"BGREWRITEAOF"
            | b"REPLICAOF"
            | b"SLAVEOF"
            | b"PSYNC"
            | b"WAIT"
            | b"QUIT"
            | b"RESET"
            | b"REPLCONF"
            | b"CLIENT"
    ) {
        return Err(format!(
            "ERR command '{}' is not allowed in MULTI",
            String::from_utf8_lossy(name).to_lowercase()
        ));
    }
    match name {
        b"SUBSCRIBE" | b"PSUBSCRIBE" => return arity(a, a.len() >= 2),
        b"UNSUBSCRIBE" | b"PUNSUBSCRIBE" => return arity(a, !a.is_empty()),
        b"PUBLISH" => return arity(a, a.len() == 3),
        b"PUBSUB" => return arity(a, a.len() >= 2),
        _ => {}
    }
    if is_coverage_command(name) {
        return validate_coverage_command(name, a);
    }
    if is_zset_command(name) {
        return validate_zset_command(name, a);
    }
    if is_stream_command(name) {
        return validate_stream_command(name, a);
    }
    if name == b"SCAN" {
        return parse_scan_args(a).map(|_| ());
    }
    if is_set_command(name) {
        return validate_set_command(name, a);
    }
    if is_collection_scan_command(name) {
        return parse_collection_scan_args(name, a).map(|_| ());
    }
    if is_string_command(name) {
        return validate_string_command(name, a, cx.now);
    }
    if is_bitmap_command(name) {
        return validate_bitmap_command(name, a);
    }
    if is_hll_command(name) {
        return validate_hll_command(name, a);
    }
    match name {
        b"PING" => arity(a, a.len() <= 2),
        b"ECHO" => arity(a, a.len() == 2),
        b"SET" => parse_set_options(a, cx.now).map(|_| ()),
        b"GET" | b"INCR" | b"DECR" | b"TTL" | b"PTTL" | b"PERSIST" => arity(a, a.len() == 2),
        b"TYPE" | b"HLEN" | b"HGETALL" | b"HKEYS" | b"HVALS" => arity(a, a.len() == 2),
        b"LLEN" => arity(a, a.len() == 2),
        b"LRANGE" | b"LSET" | b"LTRIM" | b"LREM" => {
            arity(a, a.len() == 4)?;
            int_arg(&a[2])?;
            if name == b"LRANGE" || name == b"LTRIM" {
                int_arg(&a[3])?;
            }
            Ok(())
        }
        b"LINDEX" => {
            arity(a, a.len() == 3)?;
            int_arg(&a[2])?;
            Ok(())
        }
        b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" => arity(a, a.len() >= 3),
        b"LPOP" | b"RPOP" => {
            arity(a, a.len() == 2 || a.len() == 3)?;
            if a.len() == 3 {
                list_count(&a[2])?;
            }
            Ok(())
        }
        b"LMOVE" | b"BLMOVE" => {
            arity(a, a.len() == if name == b"LMOVE" { 5 } else { 6 })?;
            list_side(&a[3])?;
            list_side(&a[4])?;
            if name == b"BLMOVE" {
                validate_block_timeout(&a[5])?;
            }
            Ok(())
        }
        b"BLPOP" | b"BRPOP" => {
            arity(a, a.len() >= 3)?;
            validate_block_timeout(&a[a.len() - 1])
        }
        b"HGET" | b"HEXISTS" | b"HSTRLEN" => arity(a, a.len() == 3),
        b"HMGET" | b"HDEL" => arity(a, a.len() >= 3),
        b"HSET" => arity(a, a.len() >= 4 && a.len() % 2 == 0),
        b"HSETNX" => arity(a, a.len() == 4),
        b"HINCRBY" => {
            arity(a, a.len() == 4)?;
            int_arg(&a[3])?;
            Ok(())
        }
        b"HINCRBYFLOAT" => {
            arity(a, a.len() == 4)?;
            float_arg(&a[3])?;
            Ok(())
        }
        b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET" => arity(a, a.len() >= 2),
        b"INCRBY" | b"DECRBY" => {
            arity(a, a.len() == 3)?;
            let value = int_arg(&a[2])?;
            if name == b"DECRBY" && value.checked_neg().is_none() {
                return Err(store_err(StoreError::Overflow));
            }
            Ok(())
        }
        b"MSET" => arity(a, a.len() >= 3 && a.len() % 2 == 1),
        b"EXPIRE" | b"PEXPIRE" => {
            arity(a, a.len() == 3)?;
            let value = int_arg(&a[2])?;
            if value > 0 {
                let ms = name == b"PEXPIRE";
                let millis = if ms {
                    value as u64
                } else {
                    (value as u64).saturating_mul(1000)
                };
                if cx.now.checked_add(Duration::from_millis(millis)).is_none() {
                    return Err("ERR invalid expire time".into());
                }
            }
            Ok(())
        }
        b"DBSIZE" | b"FLUSHALL" | b"FLUSHDB" | b"LASTSAVE" => arity(a, a.len() == 1),
        b"INFO" => arity(a, true),
        b"SLOWLOG" => arity(a, a.len() >= 2),
        b"DEBUG" => {
            arity(a, a.len() == 2 && a[1].eq_ignore_ascii_case(b"DIGEST"))?;
            Ok(())
        }
        b"SELECT" => {
            arity(a, a.len() == 2)?;
            if &a[1][..] != b"0" {
                return Err("ERR DB index is out of range".into());
            }
            Ok(())
        }
        b"COMMAND" | b"CONFIG" => Ok(()),
        _ => Err(format!(
            "ERR unknown command '{}'",
            String::from_utf8_lossy(&a[0][..a[0].len().min(64)])
        )),
    }
}

fn validate_zset_command(name: &[u8], args: &[Bytes]) -> R {
    match name {
        b"ZADD" => parse_zadd_args(args).map(|_| ()),
        b"ZINCRBY" => {
            arity(args, args.len() == 4)?;
            zset_score(&args[2])?;
            Ok(())
        }
        b"ZREM" => arity(args, args.len() >= 3),
        b"ZCARD" => arity(args, args.len() == 2),
        b"ZSCORE" => arity(args, args.len() == 3),
        b"ZMSCORE" => arity(args, args.len() >= 3),
        b"ZRANK" | b"ZREVRANK" => {
            arity(args, args.len() == 3 || args.len() == 4)?;
            if args.len() == 4 && !args[3].eq_ignore_ascii_case(b"WITHSCORE") {
                return Err("ERR syntax error".into());
            }
            Ok(())
        }
        b"ZCOUNT" => {
            arity(args, args.len() == 4)?;
            zset_score_bound(&args[2])?;
            zset_score_bound(&args[3])?;
            Ok(())
        }
        b"ZLEXCOUNT" => {
            arity(args, args.len() == 4)?;
            zset_lex_bound(&args[2])?;
            zset_lex_bound(&args[3])?;
            Ok(())
        }
        b"ZRANGE" => {
            arity(args, args.len() >= 4)?;
            let mut mode = 0;
            let mut reverse = false;
            let mut with_scores = false;
            let mut limit = None;
            let mut index = 4;
            while index < args.len() {
                if args[index].eq_ignore_ascii_case(b"BYSCORE") && mode == 0 {
                    mode = 1;
                } else if args[index].eq_ignore_ascii_case(b"BYLEX") && mode == 0 {
                    mode = 2;
                } else if args[index].eq_ignore_ascii_case(b"REV") && !reverse {
                    reverse = true;
                } else if args[index].eq_ignore_ascii_case(b"WITHSCORES") && !with_scores {
                    with_scores = true;
                } else if args[index].eq_ignore_ascii_case(b"LIMIT") && limit.is_none() {
                    let Some(count) = args.get(index + 2) else {
                        return Err("ERR syntax error".into());
                    };
                    limit = Some(zset_limit(&args[index + 1], count)?);
                    index += 2;
                } else {
                    return Err("ERR syntax error".into());
                }
                index += 1;
            }
            if mode == 0 {
                if limit.is_some() {
                    return Err("ERR syntax error".into());
                }
                int_arg(&args[2])?;
                int_arg(&args[3])?;
            } else if mode == 1 {
                zset_score_bound(&args[2])?;
                zset_score_bound(&args[3])?;
            } else {
                zset_lex_bound(&args[2])?;
                zset_lex_bound(&args[3])?;
            }
            Ok(())
        }
        b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE" => {
            arity(args, args.len() >= 4)?;
            zset_score_bound(&args[2])?;
            zset_score_bound(&args[3])?;
            let mut with_scores = false;
            let mut limit = None;
            let mut index = 4;
            while index < args.len() {
                if args[index].eq_ignore_ascii_case(b"WITHSCORES") && !with_scores {
                    with_scores = true;
                } else if args[index].eq_ignore_ascii_case(b"LIMIT") && limit.is_none() {
                    let Some(count) = args.get(index + 2) else {
                        return Err("ERR syntax error".into());
                    };
                    limit = Some(zset_limit(&args[index + 1], count)?);
                    index += 2;
                } else {
                    return Err("ERR syntax error".into());
                }
                index += 1;
            }
            Ok(())
        }
        b"ZRANGEBYLEX" | b"ZREVRANGEBYLEX" => {
            arity(args, args.len() >= 4)?;
            zset_lex_bound(&args[2])?;
            zset_lex_bound(&args[3])?;
            let mut limit = false;
            let mut index = 4;
            while index < args.len() {
                if args[index].eq_ignore_ascii_case(b"LIMIT") && !limit {
                    let Some(count) = args.get(index + 2) else {
                        return Err("ERR syntax error".into());
                    };
                    zset_limit(&args[index + 1], count)?;
                    limit = true;
                    index += 3;
                } else {
                    return Err("ERR syntax error".into());
                }
            }
            Ok(())
        }
        b"ZREVRANGE" => {
            arity(args, args.len() == 4 || args.len() == 5)?;
            int_arg(&args[2])?;
            int_arg(&args[3])?;
            if args.len() == 5 && !args[4].eq_ignore_ascii_case(b"WITHSCORES") {
                return Err("ERR syntax error".into());
            }
            Ok(())
        }
        b"ZPOPMIN" | b"ZPOPMAX" => {
            arity(args, args.len() == 2 || args.len() == 3)?;
            if args.len() == 3 {
                list_count(&args[2])?;
            }
            Ok(())
        }
        b"BZPOPMIN" | b"BZPOPMAX" => {
            arity(args, args.len() >= 3)?;
            validate_block_timeout(&args[args.len() - 1])
        }
        b"ZREMRANGEBYSCORE" => {
            arity(args, args.len() == 4)?;
            zset_score_bound(&args[2])?;
            zset_score_bound(&args[3])?;
            Ok(())
        }
        b"ZREMRANGEBYRANK" => {
            arity(args, args.len() == 4)?;
            int_arg(&args[2])?;
            int_arg(&args[3])?;
            Ok(())
        }
        b"ZREMRANGEBYLEX" => {
            arity(args, args.len() == 4)?;
            zset_lex_bound(&args[2])?;
            zset_lex_bound(&args[3])?;
            Ok(())
        }
        _ => Err("ERR syntax error".into()),
    }
}

fn command_keys(name: &[u8], a: &[Bytes]) -> (Vec<Bytes>, bool) {
    match name {
        b"EVAL" | b"EVALSHA" | b"EVAL_RO" | b"EVALSHA_RO" => {
            let count = a
                .get(2)
                .and_then(|value| std::str::from_utf8(value).ok())
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(0);
            if a.len() >= 3 + count {
                (a[3..3 + count].to_vec(), false)
            } else {
                (Vec::new(), false)
            }
        }
        b"MSET" | b"MSETNX" => (
            a.get(1..)
                .unwrap_or_default()
                .iter()
                .step_by(2)
                .cloned()
                .collect(),
            false,
        ),
        b"RENAME" | b"RENAMENX" => (
            a.get(1..3).map_or_else(Vec::new, |keys| keys.to_vec()),
            false,
        ),
        b"TOUCH" => (a.get(1..).unwrap_or_default().to_vec(), false),
        b"OBJECT" => (
            if a.get(1)
                .is_some_and(|subcommand| !subcommand.eq_ignore_ascii_case(b"HELP"))
            {
                a.get(2).cloned().into_iter().collect()
            } else {
                Vec::new()
            },
            false,
        ),
        b"EXPIRETIME" | b"PEXPIRETIME" | b"LINSERT" | b"LPOS" | b"HRANDFIELD" | b"ZRANDMEMBER" => {
            (a.get(1).cloned().into_iter().collect(), false)
        }
        b"LMPOP" | b"ZMPOP" => {
            let numkeys_at = 1;
            let keys_at = numkeys_at + 1;
            let count = a
                .get(numkeys_at)
                .and_then(|value| std::str::from_utf8(value).ok())
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(0);
            if count > 0 && a.len() >= keys_at + count {
                (a[keys_at..keys_at + count].to_vec(), false)
            } else {
                (Vec::new(), false)
            }
        }
        b"BLMPOP" | b"BZMPOP" => {
            let numkeys_at = 2;
            let keys_at = numkeys_at + 1;
            let count = a
                .get(numkeys_at)
                .and_then(|value| std::str::from_utf8(value).ok())
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(0);
            if count > 0 && a.len() >= keys_at + count {
                (a[keys_at..keys_at + count].to_vec(), false)
            } else {
                (Vec::new(), false)
            }
        }
        b"ZUNION" | b"ZINTER" | b"ZDIFF" | b"ZINTERCARD" => {
            let count = a
                .get(1)
                .and_then(|value| std::str::from_utf8(value).ok())
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(0);
            if count > 0 && a.len() >= count + 2 {
                (a[2..2 + count].to_vec(), false)
            } else {
                (Vec::new(), false)
            }
        }
        b"ZUNIONSTORE" | b"ZINTERSTORE" | b"ZDIFFSTORE" => {
            let count = a
                .get(2)
                .and_then(|value| std::str::from_utf8(value).ok())
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(0);
            if count > 0 && a.len() >= count + 3 {
                let mut keys = Vec::with_capacity(count + 1);
                keys.push(a[1].clone());
                keys.extend_from_slice(&a[3..3 + count]);
                (keys, false)
            } else {
                (a.get(1).cloned().into_iter().collect(), false)
            }
        }
        b"ZRANGESTORE" => (
            a.get(1..3).map_or_else(Vec::new, |keys| keys.to_vec()),
            false,
        ),
        b"SORT" | b"SORT_RO" => {
            let mut keys = a.get(1).cloned().into_iter().collect::<Vec<_>>();
            let mut external = false;
            let mut index = 2;
            while index < a.len() {
                if a[index].eq_ignore_ascii_case(b"BY") {
                    if let Some(pattern) = a.get(index + 1) {
                        external |= !pattern.eq_ignore_ascii_case(b"nosort");
                    }
                    index += 2;
                } else if a[index].eq_ignore_ascii_case(b"GET") {
                    if let Some(pattern) = a.get(index + 1) {
                        external |= pattern.as_ref() != b"#";
                    }
                    index += 2;
                } else if a[index].eq_ignore_ascii_case(b"STORE") {
                    if let Some(destination) = a.get(index + 1) {
                        keys.push(destination.clone());
                    }
                    index += 2;
                } else {
                    index += 1;
                }
            }
            (keys, external)
        }
        b"LCS" => (
            a.get(1..3).map_or_else(Vec::new, |keys| keys.to_vec()),
            false,
        ),
        b"BITOP" => (a.get(2..).unwrap_or_default().to_vec(), false),
        b"PFCOUNT" | b"PFMERGE" => (a.get(1..).unwrap_or_default().to_vec(), false),
        b"PFDEBUG" => (a.get(2).cloned().into_iter().collect(), false),
        b"SINTER" | b"SUNION" | b"SDIFF" => (a[1..].to_vec(), false),
        b"SINTERSTORE" | b"SUNIONSTORE" | b"SDIFFSTORE" => (a[1..].to_vec(), false),
        b"SINTERCARD" => {
            let count = a
                .get(1)
                .and_then(|value| std::str::from_utf8(value).ok())
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(0);
            if a.len() >= 2 + count {
                (a[2..2 + count].to_vec(), false)
            } else {
                (Vec::new(), false)
            }
        }
        b"XREAD" | b"XREADGROUP" => {
            let Some(streams) = a
                .iter()
                .position(|arg| arg.eq_ignore_ascii_case(b"STREAMS"))
            else {
                return (Vec::new(), false);
            };
            let remaining = a.len().saturating_sub(streams + 1);
            if remaining == 0 || remaining % 2 != 0 {
                return (Vec::new(), false);
            }
            let count = remaining / 2;
            (a[streams + 1..streams + 1 + count].to_vec(), false)
        }
        b"XGROUP" | b"XINFO" => (a.get(2).cloned().into_iter().collect(), false),
        b"XADD" | b"XLEN" | b"XRANGE" | b"XREVRANGE" | b"XDEL" | b"XTRIM" | b"XACK"
        | b"XPENDING" | b"XCLAIM" | b"XAUTOCLAIM" => {
            (a.get(1).cloned().into_iter().collect(), false)
        }
        b"SET" | b"GET" | b"APPEND" | b"STRLEN" | b"GETRANGE" | b"SUBSTR" | b"SETRANGE"
        | b"GETSET" | b"GETDEL" | b"GETEX" | b"SETNX" | b"SETEX" | b"PSETEX" | b"INCRBYFLOAT"
        | b"INCR" | b"DECR" | b"INCRBY" | b"DECRBY" | b"EXPIRE" | b"GETBIT" | b"SETBIT"
        | b"BITCOUNT" | b"BITPOS" | b"BITFIELD" | b"BITFIELD_RO" | b"PFADD" | b"PEXPIRE"
        | b"PERSIST" | b"TTL" | b"PTTL" | b"TYPE" | b"HSET" | b"HSETNX" | b"HGET" | b"HMGET"
        | b"HDEL" | b"HLEN" | b"HEXISTS" | b"HGETALL" | b"HKEYS" | b"HVALS" | b"HSTRLEN"
        | b"HINCRBY" | b"HINCRBYFLOAT" | b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" | b"LPOP"
        | b"RPOP" | b"LLEN" | b"LRANGE" | b"LINDEX" | b"LSET" | b"LTRIM" | b"LREM" | b"ZADD"
        | b"ZINCRBY" | b"ZREM" | b"ZCARD" | b"ZSCORE" | b"ZMSCORE" | b"ZRANK" | b"ZREVRANK"
        | b"ZCOUNT" | b"ZLEXCOUNT" | b"ZRANGE" | b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE"
        | b"ZRANGEBYLEX" | b"ZREVRANGEBYLEX" | b"ZREVRANGE" | b"ZPOPMIN" | b"ZPOPMAX"
        | b"ZREMRANGEBYSCORE" | b"ZREMRANGEBYRANK" | b"ZREMRANGEBYLEX" | b"DUMP" | b"RESTORE"
        | b"SADD" | b"SREM" | b"SISMEMBER" | b"SMISMEMBER" | b"SMEMBERS" | b"SCARD" | b"SPOP"
        | b"SRANDMEMBER" | b"SSCAN" | b"HSCAN" | b"ZSCAN" => {
            (a.get(1).cloned().into_iter().collect(), false)
        }
        b"LMOVE" | b"BLMOVE" | b"SMOVE" => {
            if a.len() >= 3 {
                (vec![a[1].clone(), a[2].clone()], false)
            } else {
                (Vec::new(), false)
            }
        }
        b"BLPOP" | b"BRPOP" | b"BZPOPMIN" | b"BZPOPMAX" => {
            if a.len() >= 3 {
                (a[1..a.len() - 1].to_vec(), false)
            } else {
                (Vec::new(), false)
            }
        }
        b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET" => {
            (a.get(1..).unwrap_or_default().to_vec(), false)
        }
        b"WATCH" => (a[1..].to_vec(), false),
        b"MIGRATE" => match a.get(3) {
            Some(key) if !key.is_empty() => (vec![key.clone()], false),
            Some(_) => {
                let Some(pos) = a.iter().position(|arg| arg.eq_ignore_ascii_case(b"KEYS")) else {
                    return (Vec::new(), false);
                };
                (a.get(pos + 1..).unwrap_or_default().to_vec(), false)
            }
            None => (Vec::new(), false),
        },
        b"DBSIZE" | b"INFO" | b"DEBUG" | b"FLUSHALL" | b"FLUSHDB" | b"SCAN" => (Vec::new(), true),
        _ => (Vec::new(), false),
    }
}

fn coverage_write_keys(name: &[u8], args: &[Bytes]) -> Vec<Bytes> {
    match name {
        b"RENAME" | b"RENAMENX" => args.get(1..3).map_or_else(Vec::new, |keys| keys.to_vec()),
        b"LINSERT" => args.get(1).cloned().into_iter().collect(),
        b"LMPOP" | b"BLMPOP" | b"ZMPOP" | b"BZMPOP" => command_keys(name, args).0,
        b"ZUNIONSTORE" | b"ZINTERSTORE" | b"ZDIFFSTORE" | b"ZRANGESTORE" => {
            args.get(1).cloned().into_iter().collect()
        }
        b"SORT" => args
            .iter()
            .enumerate()
            .find(|(_, arg)| arg.eq_ignore_ascii_case(b"STORE"))
            .and_then(|(index, _)| args.get(index + 1))
            .cloned()
            .into_iter()
            .collect(),
        _ => Vec::new(),
    }
}

pub(crate) fn script_wait_plan<'a>(
    args: &'a [Bytes],
    state: &ConnectionState<'_>,
) -> crate::store::ScriptWaitPlan<'a> {
    let Some(command) = args.first() else {
        return crate::store::ScriptWaitPlan::None;
    };
    if command.eq_ignore_ascii_case(b"EXEC") {
        let Some(multi) = state.multi.as_ref() else {
            return crate::store::ScriptWaitPlan::None;
        };
        let mut keys = state
            .watches
            .iter()
            .map(|token| token.key().clone())
            .collect::<Vec<_>>();
        let mut global = false;
        for command in &multi.commands {
            match command_wait_plan(command) {
                crate::store::ScriptWaitPlan::None => {}
                crate::store::ScriptWaitPlan::Key(key) => keys.push(key.clone()),
                crate::store::ScriptWaitPlan::Keys(mut command_keys) => {
                    keys.append(&mut command_keys)
                }
                crate::store::ScriptWaitPlan::Global => global = true,
            }
        }
        return if global {
            crate::store::ScriptWaitPlan::Global
        } else if keys.is_empty() {
            crate::store::ScriptWaitPlan::None
        } else {
            crate::store::ScriptWaitPlan::Keys(keys)
        };
    }
    if state.in_multi() {
        return crate::store::ScriptWaitPlan::None;
    }
    command_wait_plan(args)
}

fn command_wait_plan(args: &[Bytes]) -> crate::store::ScriptWaitPlan<'_> {
    let Some(command) = args.first() else {
        return crate::store::ScriptWaitPlan::None;
    };
    match command.first().map(|first| first.to_ascii_uppercase()) {
        Some(b'G') if args.len() == 2 && command.eq_ignore_ascii_case(b"GET") => {
            return args.get(1).map_or(
                crate::store::ScriptWaitPlan::None,
                crate::store::ScriptWaitPlan::Key,
            );
        }
        Some(b'S') if args.len() >= 3 && command.eq_ignore_ascii_case(b"SET") => {
            return args.get(1).map_or(
                crate::store::ScriptWaitPlan::None,
                crate::store::ScriptWaitPlan::Key,
            );
        }
        _ => {}
    }
    if command.eq_ignore_ascii_case(b"EVAL")
        || command.eq_ignore_ascii_case(b"EVALSHA")
        || command.eq_ignore_ascii_case(b"EVAL_RO")
        || command.eq_ignore_ascii_case(b"EVALSHA_RO")
    {
        let Some(count) = args
            .get(2)
            .and_then(|value| std::str::from_utf8(value).ok())
            .and_then(|value| value.parse::<usize>().ok())
        else {
            return crate::store::ScriptWaitPlan::None;
        };
        let Some(end) = 3usize.checked_add(count) else {
            return crate::store::ScriptWaitPlan::None;
        };
        if args.len() < end {
            return crate::store::ScriptWaitPlan::None;
        }
        return match count {
            0 => crate::store::ScriptWaitPlan::None,
            1 => crate::store::ScriptWaitPlan::Key(&args[3]),
            _ => crate::store::ScriptWaitPlan::Keys(args[3..end].to_vec()),
        };
    }
    if command.eq_ignore_ascii_case(b"CLUSTER")
        && args.get(1).is_some_and(|subcommand| {
            subcommand.eq_ignore_ascii_case(b"COUNTKEYSINSLOT")
                || subcommand.eq_ignore_ascii_case(b"GETKEYSINSLOT")
        })
    {
        return crate::store::ScriptWaitPlan::Global;
    }
    let name = command.to_ascii_uppercase();
    let (keys, global) = command_keys(&name, args);
    if global {
        crate::store::ScriptWaitPlan::Global
    } else if keys.is_empty() {
        crate::store::ScriptWaitPlan::None
    } else {
        crate::store::ScriptWaitPlan::Keys(keys)
    }
}

pub(crate) fn authorize_before_script_wait(
    args: &[Bytes],
    state: &mut ConnectionState<'_>,
    context: &'static str,
) -> Result<(), String> {
    authorize_acl(args, state, context)?;
    if args
        .first()
        .is_some_and(|name| name.eq_ignore_ascii_case(b"EXEC"))
    {
        let queued = state
            .multi
            .as_ref()
            .map(|multi| multi.commands.clone())
            .unwrap_or_default();
        for command in queued {
            authorize_acl(&command, state, "multi")?;
        }
    }
    Ok(())
}

fn exec_transaction(
    cx: &mut Ctx<'_>,
    out: &mut dyn resp::ReplyOutput,
    tally: &mut Tally,
    state: &mut ConnectionState<'_>,
) -> R {
    let Some(multi) = state.multi.take() else {
        state.clear_watches();
        return Err("ERR EXEC without MULTI".into());
    };
    if multi.dirty {
        state.clear_watches();
        return Err("EXECABORT Transaction discarded because of previous errors.".into());
    }
    if multi
        .commands
        .iter()
        .any(|command| crate::acl::is_write_command(&command[0]))
        && cx.repl.should_reject_writes()
    {
        state.clear_watches();
        return Err("NOREPLICAS Not enough good replicas to write.".into());
    }
    for command in &multi.commands {
        if let Err(error) = authorize_acl(command, state, "multi") {
            state.clear_watches();
            return Err(error);
        }
    }

    let mut keys: Vec<Bytes> = state
        .watches
        .iter()
        .map(|token| token.key().clone())
        .collect();
    let mut global = false;
    for args in &multi.commands {
        let name = args[0].to_vec();
        let name = name.to_ascii_uppercase();
        let (command_keys, command_global) = command_keys(&name, args);
        keys.extend(command_keys);
        global |= command_global;
    }
    let read_only_transaction = state.read_only
        && multi.commands.iter().all(|args| {
            args.first()
                .is_some_and(|name| is_readonly_command(&name.to_ascii_uppercase()))
        });
    let route_result = keys.first().map_or(Ok(()), |key| {
        cluster_route_keys(
            cx,
            state,
            &keys,
            crate::cluster::key_slot(key),
            false,
            if read_only_transaction {
                b"GET"
            } else {
                b"EXEC"
            },
            read_only_transaction,
        )
    });
    if let Err(error) = route_result {
        state.clear_watches();
        return Err(error);
    }

    let mut write_keys = Vec::new();
    let mut global_write = false;
    for args in &multi.commands {
        let name = args[0].to_ascii_uppercase();
        if !is_readonly_command(&name) {
            let (command_keys, _) = command_keys(&name, args);
            write_keys.extend(command_keys);
            global_write |= matches!(&name[..], b"FLUSHALL" | b"FLUSHDB");
        }
    }
    let _write_permit = if global_write {
        None
    } else {
        Some(cx.store.try_write_permit(&write_keys).map_err(store_err)?)
    };

    let mut txn = cx.store.txn(&keys, global);
    if global_write {
        if let Err(error) = txn.check_no_active_writes() {
            state.clear_watches();
            return Err(store_err(error));
        }
    }
    if !txn.watches_valid(&state.watches) {
        txn.unwatch(&state.watches);
        state.watches.clear();
        resp::null_array(out);
        return Ok(());
    }

    if multi.track_reads {
        for args in &multi.commands {
            let name = args[0].to_ascii_uppercase();
            if is_readonly_command(&name) && name != b"WATCH" {
                for key in command_keys(&name, args).0 {
                    cx.store.track_read(state.client_id, &key);
                }
            }
        }
    }

    let mut ready = Vec::new();
    resp::array_len(out, multi.commands.len());
    for args in &multi.commands {
        let name = args[0].to_vec().to_ascii_uppercase();
        match &name[..] {
            b"SET" | b"RESTORE" | b"EXPIRE" | b"PEXPIRE" => ready.push(args[1].clone()),
            b"DEL" | b"UNLINK" => ready.extend(args[1..].iter().cloned()),
            b"MSET" => ready.extend(args[1..].iter().step_by(2).cloned()),
            b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" => ready.push(args[1].clone()),
            b"ZADD" | b"ZINCRBY" => ready.push(args[1].clone()),
            b"XADD" | b"XDEL" | b"XTRIM" => ready.push(args[1].clone()),
            b"XGROUP" => ready.push(args[2].clone()),
            b"LMOVE" | b"BLMOVE" => ready.push(args[2].clone()),
            _ => {}
        }
        ready.extend(coverage_write_keys(&name, args));
        let mut reply = BytesMut::new();
        {
            let mut writer = resp::ProtocolWriter::new(&mut reply, out.protocol());
            if let Err(error) = execute_txn_command(&name, args, cx, &mut txn, &mut writer) {
                tally.record_error(&error);
                resp::error(&mut writer, &error);
            }
        }
        out.buffer().extend_from_slice(&reply);
    }
    txn.unwatch(&state.watches);
    state.watches.clear();
    drop(txn);
    for key in ready {
        cx.store.serve_blocked(&key);
    }
    Ok(())
}

fn emit_zmpop_values(out: &mut dyn resp::ReplyOutput, values: Vec<(Bytes, f64)>) {
    let resp3 = out.protocol() == resp::Protocol::Resp3;
    resp::array_len(out, values.len());
    let mut formatter = ScoreFormatter::new();
    for (member, score) in values {
        resp::array_len(out, 2);
        resp::bulk(out, &member);
        if resp3 {
            resp::double(out, score);
        } else {
            resp::bulk(out, formatter.format(score));
        }
    }
}

fn emit_zset_values(out: &mut dyn resp::ReplyOutput, values: Vec<(Bytes, f64)>, with_scores: bool) {
    let resp3_pairs = with_scores && out.protocol() == resp::Protocol::Resp3;
    resp::array_len(
        out,
        if resp3_pairs {
            values.len()
        } else {
            values.len() * if with_scores { 2 } else { 1 }
        },
    );
    let mut formatter = with_scores.then(ScoreFormatter::new);
    for (member, score) in values {
        if resp3_pairs {
            resp::array_len(out, 2);
        }
        resp::bulk(out, &member);
        if let Some(formatter) = &mut formatter {
            if resp3_pairs {
                resp::double(out, score);
            } else {
                resp::bulk(out, formatter.format(score));
            }
        }
    }
}

fn stream_id_text(id: crate::stream::StreamId) -> String {
    format!("{}-{}", id.ms, id.seq)
}

fn parse_stream_id(value: &[u8]) -> Result<crate::stream::StreamId, String> {
    crate::stream::StreamId::parse(value)
        .or_else(|| {
            std::str::from_utf8(value)
                .ok()?
                .parse::<u64>()
                .ok()
                .map(|ms| crate::stream::StreamId { ms, seq: 0 })
        })
        .ok_or_else(|| "ERR Invalid stream ID specified as stream command argument".into())
}

fn parse_range_bound(
    value: &[u8],
    lower: bool,
) -> Result<Option<(crate::stream::StreamId, bool)>, String> {
    if (lower && value == b"-") || (!lower && value == b"+") {
        return Ok(None);
    }
    let exclusive = value.first() == Some(&b'(');
    let value = if exclusive { &value[1..] } else { value };
    Ok(Some((parse_stream_id(value)?, exclusive)))
}

fn stream_count(value: &[u8]) -> Result<usize, String> {
    let count = int_arg(value)?;
    usize::try_from(count).map_err(|_| "ERR value is out of range, must be positive".into())
}

fn validate_stream_command(name: &[u8], a: &[Bytes]) -> R {
    match name {
        b"XADD" => {
            arity(a, a.len() >= 5)?;
            let mut index = 2;
            loop {
                if index >= a.len() {
                    return Err("ERR syntax error".into());
                }
                if a[index].eq_ignore_ascii_case(b"NOMKSTREAM") {
                    index += 1;
                } else if a[index].eq_ignore_ascii_case(b"MAXLEN")
                    || a[index].eq_ignore_ascii_case(b"MINID")
                {
                    let is_maxlen = a[index].eq_ignore_ascii_case(b"MAXLEN");
                    index += 1;
                    if a.get(index)
                        .is_some_and(|v| v.as_ref() == b"=" || v.as_ref() == b"~")
                    {
                        index += 1;
                    }
                    let threshold = a.get(index).ok_or("ERR syntax error")?;
                    if is_maxlen {
                        stream_count(threshold)?;
                    } else {
                        parse_stream_id(threshold)?;
                    }
                    index += 1;
                    if a.get(index)
                        .is_some_and(|v| v.eq_ignore_ascii_case(b"LIMIT"))
                    {
                        stream_count(a.get(index + 1).ok_or("ERR syntax error")?)?;
                        index += 2;
                    }
                } else {
                    break;
                }
            }
            arity(a, a.len() >= index + 3 && (a.len() - index - 1) % 2 == 0)?;
            crate::stream::StreamId::parse_spec(&a[index])
                .ok_or("ERR Invalid stream ID specified as stream command argument")?;
            Ok(())
        }
        b"XLEN" => arity(a, a.len() == 2),
        b"XRANGE" | b"XREVRANGE" => {
            arity(a, a.len() >= 4)?;
            parse_range_bound(&a[2], name == b"XRANGE")?;
            parse_range_bound(&a[3], name == b"XREVRANGE")?;
            let mut index = 4;
            while index < a.len() {
                if a[index].eq_ignore_ascii_case(b"COUNT") && index + 1 < a.len() {
                    stream_count(&a[index + 1])?;
                    index += 2;
                } else {
                    return Err("ERR syntax error".into());
                }
            }
            Ok(())
        }
        b"XDEL" | b"XACK" => {
            let minimum = if name == b"XDEL" { 3 } else { 4 };
            arity(a, a.len() >= minimum)?;
            let start = if name == b"XDEL" { 2 } else { 3 };
            for id in &a[start..] {
                parse_stream_id(id)?;
            }
            Ok(())
        }
        b"XTRIM" => {
            arity(a, a.len() >= 4)?;
            if a[2].eq_ignore_ascii_case(b"MAXLEN") {
                let mut index = 3;
                if a.get(index)
                    .is_some_and(|v| v.as_ref() == b"=" || v.as_ref() == b"~")
                {
                    index += 1;
                }
                stream_count(a.get(index).ok_or("ERR syntax error")?)?;
                index += 1;
                if a.get(index)
                    .is_some_and(|v| v.eq_ignore_ascii_case(b"LIMIT"))
                {
                    stream_count(a.get(index + 1).ok_or("ERR syntax error")?)?;
                    index += 2;
                }
                arity(a, index == a.len())
            } else if a[2].eq_ignore_ascii_case(b"MINID") {
                let mut index = 3;
                if a.get(index)
                    .is_some_and(|v| v.as_ref() == b"=" || v.as_ref() == b"~")
                {
                    index += 1;
                }
                parse_stream_id(a.get(index).ok_or("ERR syntax error")?)?;
                index += 1;
                if a.get(index)
                    .is_some_and(|v| v.eq_ignore_ascii_case(b"LIMIT"))
                {
                    stream_count(a.get(index + 1).ok_or("ERR syntax error")?)?;
                    index += 2;
                }
                arity(a, index == a.len())
            } else {
                Err("ERR syntax error".into())
            }
        }
        b"XGROUP" => {
            arity(a, a.len() >= 2)?;
            match a[1].to_ascii_uppercase().as_slice() {
                b"CREATE" => arity(a, a.len() >= 5),
                b"SETID" => arity(a, a.len() >= 5),
                b"DESTROY" => arity(a, a.len() == 4),
                b"CREATECONSUMER" | b"DELCONSUMER" => arity(a, a.len() == 5),
                _ => Err("ERR syntax error".into()),
            }
        }
        b"XREAD" | b"XREADGROUP" => {
            let options_at = if name == b"XREADGROUP" {
                arity(a, a.len() >= 7 && a[1].eq_ignore_ascii_case(b"GROUP"))?;
                4
            } else {
                1
            };
            let Some(streams_at) = a
                .iter()
                .enumerate()
                .skip(options_at)
                .find_map(|(i, arg)| arg.eq_ignore_ascii_case(b"STREAMS").then_some(i))
            else {
                return Err("ERR syntax error".into());
            };
            let (keys, ids) = stream_keys_and_ids(a, streams_at)?;
            if keys.is_empty() || keys.len() != ids.len() {
                return Err("ERR syntax error".into());
            }
            for id in ids {
                if id.as_ref() != b"$" && id.as_ref() != b"+" && id.as_ref() != b">" {
                    parse_stream_id(&id)?;
                }
            }
            Ok(())
        }
        b"XPENDING" => arity(a, a.len() >= 3),
        b"XCLAIM" => arity(a, a.len() >= 6),
        b"XAUTOCLAIM" => arity(a, a.len() >= 6),
        b"XINFO" => arity(a, a.len() >= 3),
        _ => Err("ERR unknown command".into()),
    }
}

fn emit_stream_entries(out: &mut dyn resp::ReplyOutput, entries: &[crate::stream::StreamEntry]) {
    resp::array_len(out, entries.len());
    for (id, fields) in entries {
        resp::array_len(out, 2);
        resp::bulk(out, stream_id_text(*id).as_bytes());
        resp::array_len(out, fields.len() * 2);
        for (field, value) in fields.iter() {
            resp::bulk(out, field);
            resp::bulk(out, value);
        }
    }
}

fn trim_stream(
    txn: &mut Txn<'_>,
    key: &[u8],
    max_len: Option<(usize, Option<usize>)>,
    min_id: Option<(crate::stream::StreamId, Option<usize>)>,
    now: Instant,
) -> Result<usize, String> {
    let ids = txn
        .with_stream(key, now, |stream| {
            stream.map_or_else(Vec::new, |stream| match (max_len, min_id) {
                (Some((max_len, limit)), _) => stream.trim_maxlen(max_len, limit),
                (_, Some((min_id, limit))) => stream.trim_minid(min_id, limit),
                _ => Vec::new(),
            })
        })
        .map_err(store_err)?;
    txn.stream_delete_ids(key, &ids, now).map_err(store_err)
}

fn execute_stream_command(
    name: &[u8],
    a: &[Bytes],
    cx: &Ctx<'_>,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let now = cx.now;
    let now_ms = clock().unix_ms(now);
    match name {
        b"XADD" => {
            arity(a, a.len() >= 5)?;
            let mut index = 2;
            let mut no_mkstream = false;
            let mut max_len = None;
            let mut min_id = None;
            let syntax = || "ERR syntax error".to_string();
            loop {
                if index >= a.len() {
                    return Err(syntax());
                }
                if a[index].eq_ignore_ascii_case(b"NOMKSTREAM") && !no_mkstream {
                    no_mkstream = true;
                    index += 1;
                } else if a[index].eq_ignore_ascii_case(b"MAXLEN")
                    || a[index].eq_ignore_ascii_case(b"MINID")
                {
                    if max_len.is_some() || min_id.is_some() {
                        return Err(syntax());
                    }
                    let is_maxlen = a[index].eq_ignore_ascii_case(b"MAXLEN");
                    index += 1;
                    if a.get(index)
                        .is_some_and(|v| v.as_ref() == b"=" || v.as_ref() == b"~")
                    {
                        index += 1;
                    }
                    let threshold = a.get(index).ok_or_else(syntax)?;
                    if is_maxlen {
                        max_len = Some((stream_count(threshold)?, None));
                    } else {
                        min_id = Some((parse_stream_id(threshold)?, None));
                    }
                    index += 1;
                    if a.get(index)
                        .is_some_and(|v| v.eq_ignore_ascii_case(b"LIMIT"))
                    {
                        let limit = stream_count(a.get(index + 1).ok_or_else(syntax)?)?;
                        if let Some((max, _)) = max_len {
                            max_len = Some((max, Some(limit)));
                        }
                        if let Some((min, _)) = min_id {
                            min_id = Some((min, Some(limit)));
                        }
                        index += 2;
                    }
                } else {
                    break;
                }
            }
            arity(a, a.len() >= index + 3 && (a.len() - index - 1) % 2 == 0)?;
            let spec = crate::stream::StreamId::parse_spec(&a[index])
                .ok_or("ERR Invalid stream ID specified as stream command argument")?;
            let key = a[1].clone();
            let created = txn.exists(std::slice::from_ref(&key), now) == 0;
            if no_mkstream
                && !txn
                    .with_stream(&key, now, |stream| stream.is_some())
                    .map_err(store_err)?
            {
                resp::null(out);
                return Ok(());
            }
            let fields = a[index + 1..]
                .chunks(2)
                .map(|pair| (pair[0].clone(), pair[1].clone()))
                .collect::<Vec<_>>()
                .into_boxed_slice();
            let id = txn
                .stream_add(key.clone(), spec, fields, now_ms, now)
                .map_err(store_err)?;
            let trimmed = if max_len.is_some() || min_id.is_some() {
                trim_stream(txn, &key, max_len, min_id, now)?
            } else {
                0
            };
            notify_change(
                cx.store,
                crate::notify::CLASS_STREAM,
                b"xadd",
                &key,
                created,
            );
            if trimmed > 0 {
                cx.store
                    .notify_keyspace_event(crate::notify::CLASS_STREAM, b"xtrim", &key);
            }
            resp::bulk(out, stream_id_text(id).as_bytes());
        }
        b"XLEN" => {
            arity(a, a.len() == 2)?;
            let len = txn
                .with_stream(&a[1], now, |stream| {
                    stream.map_or(0, |stream| stream.entries.len())
                })
                .map_err(store_err)?;
            resp::int(out, len as i64);
        }
        b"XRANGE" | b"XREVRANGE" => {
            arity(a, a.len() >= 4)?;
            let reverse = name == b"XREVRANGE";
            let (min, max) = if reverse {
                (
                    parse_range_bound(&a[3], true)?,
                    parse_range_bound(&a[2], false)?,
                )
            } else {
                (
                    parse_range_bound(&a[2], true)?,
                    parse_range_bound(&a[3], false)?,
                )
            };
            let mut count = None;
            let mut index = 4;
            while index < a.len() {
                if a[index].eq_ignore_ascii_case(b"COUNT") && count.is_none() {
                    count = Some(stream_count(a.get(index + 1).ok_or("ERR syntax error")?)?);
                    index += 2;
                } else {
                    return Err("ERR syntax error".into());
                }
            }
            let entries = txn
                .with_stream(&a[1], now, |stream| {
                    stream.map_or_else(Vec::new, |stream| stream.range(min, max, reverse, count))
                })
                .map_err(store_err)?;
            emit_stream_entries(out, &entries);
        }
        b"XDEL" => {
            arity(a, a.len() >= 3)?;
            let ids = a[2..]
                .iter()
                .map(|id| parse_stream_id(id))
                .collect::<Result<Vec<_>, _>>()?;
            let deleted = txn.stream_delete_ids(&a[1], &ids, now).map_err(store_err)?;
            if deleted > 0 {
                cx.store
                    .notify_keyspace_event(crate::notify::CLASS_STREAM, b"xdel", &a[1]);
            }
            resp::int(out, deleted as i64);
        }
        b"XTRIM" => {
            arity(a, a.len() >= 4)?;
            let is_maxlen = if a[2].eq_ignore_ascii_case(b"MAXLEN") {
                true
            } else if a[2].eq_ignore_ascii_case(b"MINID") {
                false
            } else {
                return Err("ERR syntax error".into());
            };
            let mut index = 3;
            if a.get(index)
                .is_some_and(|v| v.as_ref() == b"=" || v.as_ref() == b"~")
            {
                index += 1;
            }
            let threshold = a.get(index).ok_or("ERR syntax error")?;
            index += 1;
            let limit = if a
                .get(index)
                .is_some_and(|v| v.eq_ignore_ascii_case(b"LIMIT"))
            {
                index += 1;
                Some(stream_count(a.get(index).ok_or("ERR syntax error")?)?)
            } else {
                None
            };
            arity(a, index == a.len())?;
            let removed = if is_maxlen {
                trim_stream(
                    txn,
                    &a[1],
                    Some((stream_count(threshold)?, limit)),
                    None,
                    now,
                )?
            } else {
                trim_stream(
                    txn,
                    &a[1],
                    None,
                    Some((parse_stream_id(threshold)?, limit)),
                    now,
                )?
            };
            if removed > 0 {
                cx.store
                    .notify_keyspace_event(crate::notify::CLASS_STREAM, b"xtrim", &a[1]);
            }
            resp::int(out, removed as i64);
        }
        _ => return execute_stream_group_read_command(name, a, cx.store, txn, out, now, now_ms),
    }
    Ok(())
}

fn group_start_id(
    value: &[u8],
    current: crate::stream::StreamId,
) -> Result<crate::stream::StreamId, String> {
    if value == b"$" {
        Ok(current)
    } else if value == b"0" {
        Ok(crate::stream::StreamId::ZERO)
    } else {
        parse_stream_id(value)
    }
}

fn execute_stream_group_read_command(
    name: &[u8],
    a: &[Bytes],
    store: &Store,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
    now: Instant,
    now_ms: u64,
) -> R {
    match name {
        b"XGROUP" => {
            arity(a, a.len() >= 2)?;
            let sub = a[1].to_ascii_uppercase();
            match sub.as_slice() {
                b"CREATE" => {
                    arity(a, a.len() >= 5)?;
                    let mut mkstream = false;
                    let mut entries_read = None;
                    let mut index = 5;
                    while index < a.len() {
                        if a[index].eq_ignore_ascii_case(b"MKSTREAM") && !mkstream {
                            mkstream = true;
                            index += 1;
                        } else if a[index].eq_ignore_ascii_case(b"ENTRIESREAD")
                            && entries_read.is_none()
                        {
                            let value = int_arg(a.get(index + 1).ok_or("ERR syntax error")?)?;
                            entries_read = Some(
                                u64::try_from(value)
                                    .map_err(|_| "ERR value is out of range, must be positive")?,
                            );
                            index += 2;
                        } else {
                            return Err("ERR syntax error".into());
                        }
                    }
                    let id = if a[4].as_ref() == b"$" {
                        txn.with_stream(&a[2], now, |stream| {
                            stream.map_or(crate::stream::StreamId::ZERO, |s| s.last_id)
                        })
                        .map_err(store_err)?
                    } else {
                        group_start_id(&a[4], crate::stream::StreamId::ZERO)?
                    };
                    let created = txn.exists(std::slice::from_ref(&a[2]), now) == 0;
                    if !mkstream
                        && !txn
                            .with_stream(&a[2], now, |stream| stream.is_some())
                            .map_err(store_err)?
                    {
                        return Err(
                            "ERR The XGROUP subcommand requires the key to exist. Note that you can use XGROUP CREATE with the MKSTREAM option to create it."
                                .into(),
                        );
                    }
                    if !txn
                        .stream_create_group(
                            a[2].clone(),
                            a[3].clone(),
                            id,
                            entries_read,
                            mkstream,
                            now,
                        )
                        .map_err(|error| match error {
                            StoreError::BusyKey => {
                                "BUSYGROUP Consumer Group name already exists".into()
                            }
                            other => store_err(other),
                        })?
                    {
                        return Err("BUSYGROUP Consumer Group name already exists".into());
                    }
                    notify_change(
                        store,
                        crate::notify::CLASS_STREAM,
                        b"xgroup-create",
                        &a[2],
                        created,
                    );
                    resp::simple(out, "OK");
                }
                b"SETID" => {
                    arity(a, a.len() >= 5)?;
                    let current = txn
                        .with_stream(&a[2], now, |stream| {
                            stream.map_or(crate::stream::StreamId::ZERO, |s| s.last_id)
                        })
                        .map_err(store_err)?;
                    let id = group_start_id(&a[4], current)?;
                    let mut entries_read = None;
                    let mut index = 5;
                    if index < a.len() {
                        if a[index].eq_ignore_ascii_case(b"ENTRIESREAD") && index + 1 < a.len() {
                            entries_read = Some(
                                u64::try_from(int_arg(&a[index + 1])?)
                                    .map_err(|_| "ERR value is out of range, must be positive")?,
                            );
                            index += 2;
                        } else {
                            return Err("ERR syntax error".into());
                        }
                    }
                    arity(a, index == a.len())?;
                    txn.stream_group_set_id(&a[2], &a[3], id, entries_read, now)
                        .map_err(store_err)?;
                    store.notify_keyspace_event(
                        crate::notify::CLASS_STREAM,
                        b"xgroup-setid",
                        &a[2],
                    );
                    resp::simple(out, "OK");
                }
                b"DESTROY" => {
                    arity(a, a.len() == 4)?;
                    let destroyed = txn
                        .stream_group_destroy(&a[2], &a[3], now)
                        .map_err(store_err)?;
                    if destroyed {
                        store.notify_keyspace_event(
                            crate::notify::CLASS_STREAM,
                            b"xgroup-destroy",
                            &a[2],
                        );
                    }
                    resp::int(out, i64::from(destroyed));
                }
                b"CREATECONSUMER" => {
                    arity(a, a.len() == 5)?;
                    let created = txn
                        .stream_create_consumer(&a[2], &a[3], a[4].clone(), now_ms, now)
                        .map_err(store_err)?;
                    if created {
                        store.notify_keyspace_event(
                            crate::notify::CLASS_STREAM,
                            b"xgroup-createconsumer",
                            &a[2],
                        );
                    }
                    resp::int(out, i64::from(created));
                }
                b"DELCONSUMER" => {
                    arity(a, a.len() == 5)?;
                    let result = txn
                        .stream_delete_consumer(&a[2], &a[3], &a[4], now)
                        .map_err(store_err)?;
                    if result.is_some() {
                        store.notify_keyspace_event(
                            crate::notify::CLASS_STREAM,
                            b"xgroup-delconsumer",
                            &a[2],
                        );
                    }
                    let deleted = result.unwrap_or(0);
                    resp::int(out, deleted as i64);
                }
                _ => return Err("ERR syntax error".into()),
            }
        }
        b"XACK" => {
            arity(a, a.len() >= 4)?;
            let ids = a[3..]
                .iter()
                .map(|id| parse_stream_id(id))
                .collect::<Result<Vec<_>, _>>()?;
            let acked = txn.stream_ack(&a[1], &a[2], &ids, now).map_err(store_err)?;
            resp::int(out, acked as i64);
        }
        b"XPENDING" => {
            arity(a, a.len() >= 3)?;
            let rows: Option<Vec<(crate::stream::StreamId, crate::stream::Pending)>> = txn
                .with_stream(&a[1], now, |stream| {
                    stream
                        .and_then(|stream| stream.groups.get(&a[2]))
                        .map(|group| group.pel.iter().map(|(id, p)| (*id, p.clone())).collect())
                })
                .map_err(store_err)?;
            let Some(rows) = rows else {
                resp::array_len(out, 4);
                resp::int(out, 0);
                resp::null(out);
                resp::null(out);
                resp::array_len(out, 0);
                return Ok(());
            };
            if a.len() == 3 {
                let mut consumers = std::collections::BTreeMap::<Bytes, usize>::new();
                for (_, pending) in &rows {
                    *consumers.entry(pending.consumer.clone()).or_default() += 1;
                }
                resp::array_len(out, 4);
                resp::int(out, rows.len() as i64);
                if let Some((id, _)) = rows.first() {
                    resp::bulk(out, stream_id_text(*id).as_bytes());
                } else {
                    resp::null(out);
                }
                if let Some((id, _)) = rows.last() {
                    resp::bulk(out, stream_id_text(*id).as_bytes());
                } else {
                    resp::null(out);
                }
                resp::array_len(out, consumers.len());
                for (consumer, count) in consumers {
                    resp::array_len(out, 2);
                    resp::bulk(out, &consumer);
                    let mut buffer = itoa::Buffer::new();
                    resp::bulk(out, buffer.format(count).as_bytes());
                }
            } else {
                let mut index = 3;
                let idle = if a
                    .get(index)
                    .is_some_and(|value| value.eq_ignore_ascii_case(b"IDLE"))
                {
                    index += 1;
                    let ms = stream_count(a.get(index).ok_or("ERR syntax error")?)? as u64;
                    index += 1;
                    Some(ms)
                } else {
                    None
                };
                arity(a, a.len() == index + 3 || a.len() == index + 4)?;
                let min = parse_range_bound(&a[index], true)?;
                let max = parse_range_bound(&a[index + 1], false)?;
                let count = stream_count(&a[index + 2])?;
                let consumer_filter = a.get(index + 3);
                let rows: Vec<_> =
                    rows.into_iter()
                        .filter(|(id, pending)| {
                            min.map_or(
                                true,
                                |(bound, exclusive)| {
                                    if exclusive {
                                        *id > bound
                                    } else {
                                        *id >= bound
                                    }
                                },
                            ) && max.map_or(true, |(bound, exclusive)| {
                                if exclusive {
                                    *id < bound
                                } else {
                                    *id <= bound
                                }
                            }) && idle.map_or(true, |idle| {
                                now_ms.saturating_sub(pending.delivery_ms) >= idle
                            }) && consumer_filter
                                .map_or(true, |consumer| pending.consumer.as_ref() == &consumer[..])
                        })
                        .take(count)
                        .collect();
                resp::array_len(out, rows.len());
                for (id, pending) in rows {
                    resp::array_len(out, 4);
                    resp::bulk(out, stream_id_text(id).as_bytes());
                    resp::bulk(out, &pending.consumer);
                    resp::int(
                        out,
                        now_ms
                            .saturating_sub(pending.delivery_ms)
                            .min(i64::MAX as u64) as i64,
                    );
                    resp::int(out, pending.count.min(i64::MAX as u64) as i64);
                }
            }
        }
        b"XREAD" | b"XREADGROUP" => {
            return execute_stream_read(name, a, store, txn, out, now, now_ms);
        }
        b"XCLAIM" | b"XAUTOCLAIM" | b"XINFO" => {
            return execute_stream_claim_info(name, a, store, txn, out, now, now_ms);
        }
        _ => return Err("ERR unknown command".into()),
    }
    Ok(())
}

fn stream_keys_and_ids(a: &[Bytes], streams_at: usize) -> Result<(Vec<Bytes>, Vec<Bytes>), String> {
    let remaining = a.len().saturating_sub(streams_at + 1);
    if remaining == 0 || remaining % 2 != 0 {
        return Err("ERR syntax error".into());
    }
    let count = remaining / 2;
    Ok((
        a[streams_at + 1..streams_at + 1 + count].to_vec(),
        a[streams_at + 1 + count..].to_vec(),
    ))
}

fn execute_stream_read(
    name: &[u8],
    a: &[Bytes],
    store: &Store,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
    now: Instant,
    now_ms: u64,
) -> R {
    let is_group = name == b"XREADGROUP";
    let (group_name, consumer_name, option_start) = if is_group {
        arity(a, a.len() >= 7 && a[1].eq_ignore_ascii_case(b"GROUP"))?;
        (Some(a[2].clone()), Some(a[3].clone()), 4)
    } else {
        (None, None, 1)
    };
    let Some(streams_at) = a
        .iter()
        .enumerate()
        .skip(option_start)
        .find_map(|(index, arg)| arg.eq_ignore_ascii_case(b"STREAMS").then_some(index))
    else {
        return Err("ERR syntax error".into());
    };
    let (keys, ids) = stream_keys_and_ids(a, streams_at)?;
    let mut count = None;
    let mut noack = false;
    let mut index = option_start;
    while index < streams_at {
        if a[index].eq_ignore_ascii_case(b"COUNT") && count.is_none() {
            count = Some(stream_count(a.get(index + 1).ok_or("ERR syntax error")?)?);
            index += 2;
        } else if a[index].eq_ignore_ascii_case(b"BLOCK") {
            let _ = stream_block_timeout(a.get(index + 1).ok_or("ERR syntax error")?)?;
            index += 2;
        } else if is_group && a[index].eq_ignore_ascii_case(b"NOACK") && !noack {
            noack = true;
            index += 1;
        } else {
            return Err("ERR syntax error".into());
        }
    }
    let mut response = Vec::new();
    let mut created_consumers = Vec::new();
    for (key, id_arg) in keys.iter().zip(ids) {
        if is_group {
            let group = group_name.as_ref().expect("group command has a group");
            let consumer = consumer_name
                .as_ref()
                .expect("group command has a consumer");
            let created = txn
                .stream_create_consumer(key, group, consumer.clone(), now_ms, now)
                .map_err(|error| group_error(error, key, group))?;
            if created {
                created_consumers.push(key.clone());
            }
            let group_state = txn
                .with_stream(key, now, |stream| {
                    stream.and_then(|stream| stream.groups.get(group)).cloned()
                })
                .map_err(store_err)?
                .ok_or_else(|| group_error(StoreError::NoGroup, key, group))?;
            if id_arg.as_ref() == b">" {
                let (entries, entries_added, stream_last_id, max_deleted_id) = txn
                    .with_stream(key, now, |stream| {
                        stream.map_or_else(
                            || {
                                (
                                    Vec::new(),
                                    0,
                                    crate::stream::StreamId::ZERO,
                                    crate::stream::StreamId::ZERO,
                                )
                            },
                            |stream| {
                                (
                                    stream.range(
                                        Some((group_state.last_delivered, true)),
                                        None,
                                        false,
                                        count,
                                    ),
                                    stream.entries_added,
                                    stream.last_id,
                                    stream.max_deleted_id,
                                )
                            },
                        )
                    })
                    .map_err(store_err)?;
                if !entries.is_empty() {
                    let delivered_ids = if noack {
                        Vec::new()
                    } else {
                        entries.iter().map(|(id, _)| *id).collect()
                    };
                    let last_delivered = entries
                        .last()
                        .map_or(group_state.last_delivered, |(id, _)| *id);
                    let entries_read = group_state.entries_read_after_delivery(
                        entries.len(),
                        last_delivered,
                        entries_added,
                        stream_last_id,
                        max_deleted_id,
                    );
                    txn.stream_deliver(
                        key,
                        group,
                        consumer.clone(),
                        &delivered_ids,
                        now_ms,
                        last_delivered,
                        entries_read,
                        now,
                    )
                    .map_err(|error| group_error(error, key, group))?;
                    response.push((key, entries));
                }
            } else {
                let bound = parse_range_bound(&id_arg, true)?;
                let ids = group_state
                    .consumers
                    .get(consumer)
                    .into_iter()
                    .flat_map(|consumer| consumer.pel.iter())
                    .filter(|id| {
                        bound.map_or(true, |(bound, exclusive)| {
                            if exclusive {
                                **id > bound
                            } else {
                                **id >= bound
                            }
                        })
                    })
                    .take(count.unwrap_or(usize::MAX))
                    .filter_map(|id| {
                        group_state
                            .pel
                            .get(id)
                            .map(|pending| (*id, pending.count + 1))
                    })
                    .collect::<Vec<_>>();
                if !ids.is_empty() {
                    let claimed = txn
                        .stream_claim_set(key, group, consumer.clone(), now_ms, &ids, false, now)
                        .map_err(|error| group_error(error, key, group))?;
                    let entries = txn
                        .with_stream(key, now, |stream| {
                            stream.map_or_else(Vec::new, |stream| {
                                claimed
                                    .iter()
                                    .filter_map(|id| {
                                        stream.entries.get(id).map(|fields| (*id, fields.clone()))
                                    })
                                    .collect()
                            })
                        })
                        .map_err(store_err)?;
                    if !entries.is_empty() {
                        response.push((key, entries));
                    }
                }
            }
        } else {
            let parsed_id = if id_arg.as_ref() == b"$" || id_arg.as_ref() == b"+" {
                None
            } else {
                Some(parse_stream_id(&id_arg)?)
            };
            let entries = txn
                .with_stream(key, now, |stream| {
                    let Some(stream) = stream else {
                        return Vec::new();
                    };
                    if id_arg.as_ref() == b"+" {
                        return stream
                            .entries
                            .last_key_value()
                            .map(|(id, fields)| vec![(*id, fields.clone())])
                            .unwrap_or_default();
                    }
                    let boundary = if id_arg.as_ref() == b"$" {
                        stream.last_id
                    } else {
                        parsed_id.expect("stream ID was parsed before reading")
                    };
                    stream.range(Some((boundary, true)), None, false, count)
                })
                .map_err(store_err)?;
            if !entries.is_empty() {
                response.push((key, entries));
            }
        }
    }
    for key in created_consumers {
        store.notify_keyspace_event(crate::notify::CLASS_STREAM, b"xgroup-createconsumer", &key);
    }
    if response.is_empty() {
        resp::null_array(out);
        return Ok(());
    }
    resp::map_len_with_legacy_pairs(out, response.len());
    for (key, entries) in response {
        resp::map_key_with_legacy_pair(out, key);
        emit_stream_entries(out, &entries);
    }
    Ok(())
}

fn group_error(error: StoreError, key: &[u8], group: &[u8]) -> String {
    match error {
        StoreError::NoSuchKey | StoreError::NoGroup => format!(
            "NOGROUP No such key '{}' or consumer group '{}' in XREADGROUP with GROUP option",
            String::from_utf8_lossy(key),
            String::from_utf8_lossy(group)
        ),
        other => store_err(other),
    }
}

fn execute_stream_claim_info(
    name: &[u8],
    a: &[Bytes],
    store: &Store,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
    now: Instant,
    now_ms: u64,
) -> R {
    match name {
        b"XCLAIM" => {
            arity(a, a.len() >= 6)?;
            let min_idle = stream_count(&a[4])? as u64;
            let mut index = 5;
            let mut ids = Vec::new();
            while index < a.len()
                && !matches!(
                    a[index].to_ascii_uppercase().as_slice(),
                    b"IDLE" | b"TIME" | b"RETRYCOUNT" | b"FORCE" | b"JUSTID" | b"LASTID"
                )
            {
                ids.push(parse_stream_id(&a[index])?);
                index += 1;
            }
            if ids.is_empty() {
                return Err("ERR syntax error".into());
            }
            let mut delivery_ms = now_ms;
            let mut retry_count = None;
            let mut force = false;
            let mut just_id = false;
            let mut last_id = None;
            while index < a.len() {
                if a[index].eq_ignore_ascii_case(b"IDLE") {
                    delivery_ms = now_ms.saturating_sub(stream_count(
                        a.get(index + 1).ok_or("ERR syntax error")?,
                    )? as u64);
                    index += 2;
                } else if a[index].eq_ignore_ascii_case(b"TIME") {
                    delivery_ms =
                        u64::try_from(int_arg(a.get(index + 1).ok_or("ERR syntax error")?)?)
                            .map_err(|_| "ERR value is out of range, must be positive")?;
                    index += 2;
                } else if a[index].eq_ignore_ascii_case(b"RETRYCOUNT") {
                    retry_count =
                        Some(stream_count(a.get(index + 1).ok_or("ERR syntax error")?)? as u64);
                    index += 2;
                } else if a[index].eq_ignore_ascii_case(b"FORCE") && !force {
                    force = true;
                    index += 1;
                } else if a[index].eq_ignore_ascii_case(b"JUSTID") && !just_id {
                    just_id = true;
                    index += 1;
                } else if a[index].eq_ignore_ascii_case(b"LASTID") && last_id.is_none() {
                    last_id = Some(parse_stream_id(
                        a.get(index + 1).ok_or("ERR syntax error")?,
                    )?);
                    index += 2;
                } else {
                    return Err("ERR syntax error".into());
                }
            }
            let group = txn
                .with_stream(&a[1], now, |stream| {
                    stream.and_then(|stream| stream.groups.get(&a[2])).cloned()
                })
                .map_err(store_err)?
                .ok_or_else(|| group_error(StoreError::NoGroup, &a[1], &a[2]))?;
            let consumer_created = !group.consumers.contains_key(&a[3]);
            let candidates = ids
                .iter()
                .filter_map(|id| {
                    let existing = group.pel.get(id);
                    let is_entry = txn
                        .with_stream(&a[1], now, |stream| {
                            stream.is_some_and(|stream| stream.entries.contains_key(id))
                        })
                        .ok()?;
                    let count = match existing {
                        Some(pending) if now_ms.saturating_sub(pending.delivery_ms) >= min_idle => {
                            retry_count.unwrap_or_else(|| {
                                pending.count.saturating_add(u64::from(!just_id))
                            })
                        }
                        None if force && is_entry => retry_count.unwrap_or(1),
                        _ => return None,
                    };
                    Some((*id, count))
                })
                .collect::<Vec<_>>();
            let claimed = txn
                .stream_claim_set(
                    &a[1],
                    &a[2],
                    a[3].clone(),
                    delivery_ms,
                    &candidates,
                    force,
                    now,
                )
                .map_err(|error| group_error(error, &a[1], &a[2]))?;
            if let Some(last_id) = last_id {
                txn.stream_group_set_id(&a[1], &a[2], last_id, None, now)
                    .map_err(|error| group_error(error, &a[1], &a[2]))?;
            }
            if consumer_created
                && txn
                    .with_stream(&a[1], now, |stream| {
                        stream
                            .and_then(|stream| stream.groups.get(&a[2]))
                            .is_some_and(|group| group.consumers.contains_key(&a[3]))
                    })
                    .map_err(store_err)?
            {
                store.notify_keyspace_event(
                    crate::notify::CLASS_STREAM,
                    b"xgroup-createconsumer",
                    &a[1],
                );
            }
            if just_id {
                resp::array_len(out, claimed.len());
                for id in claimed {
                    resp::bulk(out, stream_id_text(id).as_bytes());
                }
            } else {
                let entries = txn
                    .with_stream(&a[1], now, |stream| {
                        stream.map_or_else(Vec::new, |stream| {
                            claimed
                                .iter()
                                .filter_map(|id| {
                                    stream.entries.get(id).map(|fields| (*id, fields.clone()))
                                })
                                .collect()
                        })
                    })
                    .map_err(store_err)?;
                emit_stream_entries(out, &entries);
            }
        }
        b"XAUTOCLAIM" => {
            arity(a, a.len() >= 6)?;
            let min_idle = stream_count(&a[4])? as u64;
            let start = parse_stream_id(&a[5])?;
            let mut count = 100;
            let mut just_id = false;
            let mut index = 6;
            while index < a.len() {
                if a[index].eq_ignore_ascii_case(b"COUNT") {
                    count = stream_count(a.get(index + 1).ok_or("ERR syntax error")?)?;
                    index += 2;
                } else if a[index].eq_ignore_ascii_case(b"JUSTID") && !just_id {
                    just_id = true;
                    index += 1;
                } else {
                    return Err("ERR syntax error".into());
                }
            }
            let group = txn
                .with_stream(&a[1], now, |stream| {
                    stream.and_then(|stream| stream.groups.get(&a[2])).cloned()
                })
                .map_err(store_err)?
                .ok_or_else(|| group_error(StoreError::NoGroup, &a[1], &a[2]))?;
            let consumer_created = !group.consumers.contains_key(&a[3]);
            let mut candidates = Vec::new();
            let mut deleted = Vec::new();
            for (id, pending) in group.pel.range(start..) {
                if now_ms.saturating_sub(pending.delivery_ms) < min_idle {
                    continue;
                }
                let exists = txn
                    .with_stream(&a[1], now, |stream| {
                        stream.is_some_and(|stream| stream.entries.contains_key(id))
                    })
                    .map_err(store_err)?;
                if exists {
                    candidates.push((*id, pending.count.saturating_add(u64::from(!just_id))));
                } else {
                    deleted.push(*id);
                }
                if candidates.len() + deleted.len() >= count {
                    break;
                }
            }
            if !deleted.is_empty() {
                txn.stream_ack(&a[1], &a[2], &deleted, now)
                    .map_err(store_err)?;
            }
            let claimed = txn
                .stream_claim_set(&a[1], &a[2], a[3].clone(), now_ms, &candidates, false, now)
                .map_err(|error| group_error(error, &a[1], &a[2]))?;
            if consumer_created
                && txn
                    .with_stream(&a[1], now, |stream| {
                        stream
                            .and_then(|stream| stream.groups.get(&a[2]))
                            .is_some_and(|group| group.consumers.contains_key(&a[3]))
                    })
                    .map_err(store_err)?
            {
                store.notify_keyspace_event(
                    crate::notify::CLASS_STREAM,
                    b"xgroup-createconsumer",
                    &a[1],
                );
            }
            let next = if candidates.len() + deleted.len() >= count {
                candidates
                    .last()
                    .map_or(start, |(id, _)| next_stream_id(*id))
            } else {
                crate::stream::StreamId::ZERO
            };
            resp::array_len(out, 3);
            resp::bulk(out, stream_id_text(next).as_bytes());
            if just_id {
                resp::array_len(out, claimed.len());
                for id in claimed {
                    resp::bulk(out, stream_id_text(id).as_bytes());
                }
            } else {
                let entries = txn
                    .with_stream(&a[1], now, |stream| {
                        stream.map_or_else(Vec::new, |stream| {
                            claimed
                                .iter()
                                .filter_map(|id| {
                                    stream.entries.get(id).map(|fields| (*id, fields.clone()))
                                })
                                .collect()
                        })
                    })
                    .map_err(store_err)?;
                emit_stream_entries(out, &entries);
            }
            resp::array_len(out, deleted.len());
            for id in deleted {
                resp::bulk(out, stream_id_text(id).as_bytes());
            }
        }
        b"XINFO" => {
            arity(a, a.len() >= 3)?;
            if a[1].eq_ignore_ascii_case(b"STREAM") {
                arity(a, a.len() == 3)?;
                txn.with_stream(&a[2], now, |stream| {
                    let Some(stream) = stream else {
                        resp::array_len(out, 0);
                        return;
                    };
                    resp::map_len(out, 10);
                    stream_info_pair(out, b"length", stream.entries.len() as i64);
                    stream_info_pair(out, b"radix-tree-keys", stream.entries.len() as i64);
                    stream_info_pair(
                        out,
                        b"radix-tree-nodes",
                        (stream.entries.len() * 2 + 1) as i64,
                    );
                    stream_info_bulk(
                        out,
                        b"last-generated-id",
                        stream_id_text(stream.last_id).as_bytes(),
                    );
                    stream_info_bulk(
                        out,
                        b"max-deleted-entry-id",
                        stream_id_text(stream.max_deleted_id).as_bytes(),
                    );
                    stream_info_pair(out, b"entries-added", stream.entries_added as i64);
                    stream_info_bulk(
                        out,
                        b"recorded-first-entry-id",
                        stream
                            .entries
                            .first_key_value()
                            .map_or_else(
                                || stream_id_text(crate::stream::StreamId::ZERO),
                                |(id, _)| stream_id_text(*id),
                            )
                            .as_bytes(),
                    );
                    stream_info_pair(out, b"groups", stream.groups.len() as i64);
                    stream_info_entry(out, b"first-entry", stream.entries.first_key_value());
                    stream_info_entry(out, b"last-entry", stream.entries.last_key_value());
                })
                .map_err(store_err)?;
            } else if a[1].eq_ignore_ascii_case(b"GROUPS") {
                arity(a, a.len() == 3)?;
                txn.with_stream(&a[2], now, |stream| {
                    let groups = stream.map_or(0, |stream| stream.groups.len());
                    resp::array_len(out, groups);
                    if let Some(stream) = stream {
                        for (name, group) in &stream.groups {
                            resp::map_len(out, 6);
                            stream_info_bulk(out, b"name", name);
                            stream_info_pair(out, b"consumers", group.consumers.len() as i64);
                            stream_info_pair(out, b"pending", group.pel.len() as i64);
                            stream_info_bulk(
                                out,
                                b"last-delivered-id",
                                stream_id_text(group.last_delivered).as_bytes(),
                            );
                            stream_info_int_or_null(out, b"entries-read", group.entries_read);
                            let lag = group
                                .entries_read
                                .map(|entries_read| {
                                    stream.entries_added.saturating_sub(entries_read)
                                })
                                .or_else(|| {
                                    if stream.max_deleted_id != crate::stream::StreamId::ZERO {
                                        None
                                    } else if group.last_delivered == stream.last_id {
                                        Some(0)
                                    } else if group.last_delivered == crate::stream::StreamId::ZERO
                                    {
                                        Some(stream.entries_added)
                                    } else {
                                        None
                                    }
                                });
                            stream_info_int_or_null(out, b"lag", lag);
                        }
                    }
                })
                .map_err(store_err)?;
            } else if a[1].eq_ignore_ascii_case(b"CONSUMERS") {
                arity(a, a.len() == 4)?;
                let result = txn
                    .with_stream(&a[2], now, |stream| {
                        stream
                            .and_then(|stream| stream.groups.get(&a[3]))
                            .map(|group| {
                                group
                                    .consumers
                                    .iter()
                                    .map(|(name, consumer)| {
                                        (
                                            name.clone(),
                                            consumer.pel.len(),
                                            now_ms.saturating_sub(consumer.active_ms),
                                            now_ms.saturating_sub(consumer.seen_ms),
                                        )
                                    })
                                    .collect::<Vec<_>>()
                            })
                    })
                    .map_err(store_err)?;
                let consumers =
                    result.ok_or_else(|| group_error(StoreError::NoGroup, &a[2], &a[3]))?;
                resp::array_len(out, consumers.len());
                for (name, pending, idle, inactive) in consumers {
                    resp::map_len(out, 4);
                    stream_info_bulk(out, b"name", &name);
                    stream_info_pair(out, b"pending", pending as i64);
                    stream_info_pair(out, b"idle", idle.min(i64::MAX as u64) as i64);
                    stream_info_pair(out, b"inactive", inactive.min(i64::MAX as u64) as i64);
                }
            } else {
                return Err("ERR syntax error".into());
            }
        }
        _ => return Err("ERR unknown command".into()),
    }
    Ok(())
}

fn next_stream_id(id: crate::stream::StreamId) -> crate::stream::StreamId {
    if id.seq == u64::MAX {
        crate::stream::StreamId {
            ms: id.ms.saturating_add(1),
            seq: 0,
        }
    } else {
        crate::stream::StreamId {
            ms: id.ms,
            seq: id.seq + 1,
        }
    }
}

fn stream_info_pair(out: &mut dyn resp::ReplyOutput, name: &[u8], value: i64) {
    resp::bulk(out, name);
    resp::int(out, value);
}

fn stream_info_bulk(out: &mut dyn resp::ReplyOutput, name: &[u8], value: &[u8]) {
    resp::bulk(out, name);
    resp::bulk(out, value);
}

fn stream_info_int_or_null(out: &mut dyn resp::ReplyOutput, name: &[u8], value: Option<u64>) {
    resp::bulk(out, name);
    match value {
        Some(value) => resp::int(out, value.min(i64::MAX as u64) as i64),
        None => resp::null(out),
    }
}

fn stream_info_entry(
    out: &mut dyn resp::ReplyOutput,
    name: &[u8],
    entry: Option<crate::stream::StreamEntryRef<'_>>,
) {
    resp::bulk(out, name);
    match entry {
        Some((id, fields)) => {
            resp::array_len(out, 2);
            resp::bulk(out, stream_id_text(*id).as_bytes());
            resp::array_len(out, fields.len() * 2);
            for (field, value) in fields.iter() {
                resp::bulk(out, field);
                resp::bulk(out, value);
            }
        }
        None => resp::null_array(out),
    }
}
fn execute_zset_command(
    name: &[u8],
    args: &[Bytes],
    store: &Store,
    txn: &mut Txn<'_>,
    now: Instant,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    match name {
        b"ZADD" => {
            let (options, pairs) = parse_zadd_args(args)?;
            let created = txn.exists(std::slice::from_ref(&args[1]), now) == 0;
            let result = txn
                .zadd(args[1].clone(), &pairs, options, now)
                .map_err(store_err)?;
            if result.changed > 0 {
                notify_change(store, crate::notify::CLASS_ZSET, b"zadd", &args[1], created);
            }
            if options.incr {
                match result.incremented {
                    Some(score) => resp::double(out, score),
                    None => resp::null(out),
                }
            } else {
                resp::int(
                    out,
                    if options.ch {
                        result.changed
                    } else {
                        result.added
                    } as i64,
                );
            }
        }
        b"ZINCRBY" => {
            arity(args, args.len() == 4)?;
            let increment = zset_score(&args[2])?;
            let created = txn.exists(std::slice::from_ref(&args[1]), now) == 0;
            let options = ZAddOptions {
                incr: true,
                ..ZAddOptions::default()
            };
            let result = txn
                .zadd(
                    args[1].clone(),
                    &[(increment, args[3].clone())],
                    options,
                    now,
                )
                .map_err(store_err)?;
            if result.changed > 0 {
                notify_change(
                    store,
                    crate::notify::CLASS_ZSET,
                    b"zincr",
                    &args[1],
                    created,
                );
            }
            resp::double(
                out,
                result
                    .incremented
                    .ok_or_else(|| "ERR resulting score is not a number (NaN)".to_string())?,
            );
        }
        b"ZREM" => {
            arity(args, args.len() >= 3)?;
            let removed = txn.zrem(&args[1], &args[2..], now).map_err(store_err)?;
            if removed > 0 {
                store.notify_keyspace_event(crate::notify::CLASS_ZSET, b"zrem", &args[1]);
                if txn.zcard(&args[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(store, &args[1]);
                }
            }
            resp::int(out, removed);
        }
        b"ZCARD" => {
            arity(args, args.len() == 2)?;
            resp::int(out, txn.zcard(&args[1], now).map_err(store_err)? as i64);
        }
        b"ZSCORE" => {
            arity(args, args.len() == 3)?;
            match txn.zscore(&args[1], &args[2], now).map_err(store_err)? {
                Some(score) => resp::double(out, score),
                None => resp::null(out),
            }
        }
        b"ZMSCORE" => {
            arity(args, args.len() >= 3)?;
            resp::array_len(out, args.len() - 2);
            for member in &args[2..] {
                match txn.zscore(&args[1], member, now).map_err(store_err)? {
                    Some(score) => resp::double(out, score),
                    None => resp::null(out),
                }
            }
        }
        b"ZRANK" | b"ZREVRANK" => {
            arity(args, args.len() == 3 || args.len() == 4)?;
            let with_score = args.len() == 4 && args[3].eq_ignore_ascii_case(b"WITHSCORE");
            if args.len() == 4 && !with_score {
                return Err("ERR syntax error".into());
            }
            let reverse = name == b"ZREVRANK";
            match txn
                .zrank(&args[1], &args[2], reverse, now)
                .map_err(store_err)?
            {
                Some(rank) if with_score => {
                    let score = txn
                        .zscore(&args[1], &args[2], now)
                        .map_err(store_err)?
                        .expect("ranked member has a score");
                    resp::array_len(out, 2);
                    resp::int(out, rank as i64);
                    resp::double(out, score);
                }
                Some(rank) => resp::int(out, rank as i64),
                None => resp::null(out),
            }
        }
        b"ZCOUNT" => {
            arity(args, args.len() == 4)?;
            let (min, min_exclusive) = zset_score_bound(&args[2])?;
            let (max, max_exclusive) = zset_score_bound(&args[3])?;
            let count = txn
                .zrange_score(
                    &args[1],
                    min,
                    min_exclusive,
                    max,
                    max_exclusive,
                    false,
                    0,
                    None,
                    now,
                )
                .map_err(store_err)?
                .len();
            resp::int(out, count as i64);
        }
        b"ZLEXCOUNT" => {
            arity(args, args.len() == 4)?;
            let min = zset_lex_bound(&args[2])?;
            let max = zset_lex_bound(&args[3])?;
            let count = txn
                .zrange_lex(&args[1], min, max, false, 0, None, now)
                .map_err(store_err)?
                .len();
            resp::int(out, count as i64);
        }
        b"ZRANGE" => {
            arity(args, args.len() >= 4)?;
            let mut by_score = false;
            let mut by_lex = false;
            let mut reverse = false;
            let mut with_scores = false;
            let mut limit = None;
            let mut offset = 0;
            let mut index = 4;
            while index < args.len() {
                if args[index].eq_ignore_ascii_case(b"BYSCORE") && !by_score && !by_lex {
                    by_score = true;
                } else if args[index].eq_ignore_ascii_case(b"BYLEX") && !by_score && !by_lex {
                    by_lex = true;
                } else if args[index].eq_ignore_ascii_case(b"REV") && !reverse {
                    reverse = true;
                } else if args[index].eq_ignore_ascii_case(b"WITHSCORES") && !with_scores {
                    with_scores = true;
                } else if args[index].eq_ignore_ascii_case(b"LIMIT") && limit.is_none() {
                    let Some(count) = args.get(index + 2) else {
                        return Err("ERR syntax error".into());
                    };
                    (offset, limit) = zset_limit(&args[index + 1], count)?;
                    index += 2;
                } else {
                    return Err("ERR syntax error".into());
                }
                index += 1;
            }
            let values = if by_score {
                let (min_arg, max_arg) = if reverse {
                    (&args[3], &args[2])
                } else {
                    (&args[2], &args[3])
                };
                let (min, min_exclusive) = zset_score_bound(min_arg)?;
                let (max, max_exclusive) = zset_score_bound(max_arg)?;
                txn.zrange_score(
                    &args[1],
                    min,
                    min_exclusive,
                    max,
                    max_exclusive,
                    reverse,
                    offset,
                    limit,
                    now,
                )
                .map_err(store_err)?
            } else if by_lex {
                let (min_arg, max_arg) = if reverse {
                    (&args[3], &args[2])
                } else {
                    (&args[2], &args[3])
                };
                let min = zset_lex_bound(min_arg)?;
                let max = zset_lex_bound(max_arg)?;
                txn.zrange_lex(&args[1], min, max, reverse, offset, limit, now)
                    .map_err(store_err)?
            } else {
                if limit.is_some() {
                    return Err("ERR syntax error".into());
                }
                let start = int_arg(&args[2])?;
                let stop = int_arg(&args[3])?;
                let len = txn.zcard(&args[1], now).map_err(store_err)?;
                match normalize_rank_range(start, stop, len, reverse) {
                    Some((start, stop)) => txn
                        .zrange_rank(&args[1], start, stop, reverse, 0, None, now)
                        .map_err(store_err)?,
                    None => Vec::new(),
                }
            };
            emit_zset_values(out, values, with_scores);
        }
        b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE" => {
            arity(args, args.len() >= 4)?;
            let reverse = name == b"ZREVRANGEBYSCORE";
            let (min_arg, max_arg) = if reverse {
                (&args[3], &args[2])
            } else {
                (&args[2], &args[3])
            };
            let (min, min_exclusive) = zset_score_bound(min_arg)?;
            let (max, max_exclusive) = zset_score_bound(max_arg)?;
            let mut with_scores = false;
            let mut offset = 0;
            let mut limit = None;
            let mut index = 4;
            while index < args.len() {
                if args[index].eq_ignore_ascii_case(b"WITHSCORES") && !with_scores {
                    with_scores = true;
                } else if args[index].eq_ignore_ascii_case(b"LIMIT") && limit.is_none() {
                    let Some(count) = args.get(index + 2) else {
                        return Err("ERR syntax error".into());
                    };
                    (offset, limit) = zset_limit(&args[index + 1], count)?;
                    index += 2;
                } else {
                    return Err("ERR syntax error".into());
                }
                index += 1;
            }
            let values = txn
                .zrange_score(
                    &args[1],
                    min,
                    min_exclusive,
                    max,
                    max_exclusive,
                    reverse,
                    offset,
                    limit,
                    now,
                )
                .map_err(store_err)?;
            emit_zset_values(out, values, with_scores);
        }
        b"ZRANGEBYLEX" | b"ZREVRANGEBYLEX" => {
            arity(args, args.len() >= 4)?;
            let reverse = name == b"ZREVRANGEBYLEX";
            let (min_arg, max_arg) = if reverse {
                (&args[3], &args[2])
            } else {
                (&args[2], &args[3])
            };
            let min = zset_lex_bound(min_arg)?;
            let max = zset_lex_bound(max_arg)?;
            let mut offset = 0;
            let mut limit = None;
            let mut index = 4;
            while index < args.len() {
                if args[index].eq_ignore_ascii_case(b"LIMIT") && limit.is_none() {
                    let Some(count) = args.get(index + 2) else {
                        return Err("ERR syntax error".into());
                    };
                    (offset, limit) = zset_limit(&args[index + 1], count)?;
                    index += 2;
                } else {
                    return Err("ERR syntax error".into());
                }
                index += 1;
            }
            let values = txn
                .zrange_lex(&args[1], min, max, reverse, offset, limit, now)
                .map_err(store_err)?;
            emit_zset_values(out, values, false);
        }
        b"ZREVRANGE" => {
            arity(args, args.len() == 4 || args.len() == 5)?;
            let with_scores = args.len() == 5 && args[4].eq_ignore_ascii_case(b"WITHSCORES");
            if args.len() == 5 && !with_scores {
                return Err("ERR syntax error".into());
            }
            let start = int_arg(&args[2])?;
            let stop = int_arg(&args[3])?;
            let len = txn.zcard(&args[1], now).map_err(store_err)?;
            let values = match normalize_rank_range(start, stop, len, true) {
                Some((start, stop)) => txn
                    .zrange_rank(&args[1], start, stop, true, 0, None, now)
                    .map_err(store_err)?,
                None => Vec::new(),
            };
            emit_zset_values(out, values, with_scores);
        }
        b"ZPOPMIN" | b"ZPOPMAX" => {
            arity(args, args.len() == 2 || args.len() == 3)?;
            let count = if args.len() == 3 {
                list_count(&args[2])?
            } else {
                1
            };
            let values = txn
                .zpop(&args[1], count, name == b"ZPOPMIN", now)
                .map_err(store_err)?;
            if !values.is_empty() {
                let event = if name == b"ZPOPMIN" {
                    b"zpopmin".as_slice()
                } else {
                    b"zpopmax".as_slice()
                };
                store.notify_keyspace_event(crate::notify::CLASS_ZSET, event, &args[1]);
                if txn.zcard(&args[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(store, &args[1]);
                }
            }
            let resp3_pairs = args.len() == 3 && out.protocol() == resp::Protocol::Resp3;
            resp::array_len(
                out,
                if resp3_pairs {
                    values.len()
                } else {
                    values.len() * 2
                },
            );
            for (member, score) in values {
                if resp3_pairs {
                    resp::array_len(out, 2);
                }
                resp::bulk(out, &member);
                resp::double(out, score);
            }
        }
        b"BZPOPMIN" | b"BZPOPMAX" => {
            arity(args, args.len() >= 3)?;
            validate_block_timeout(&args[args.len() - 1])?;
            let min = name == b"BZPOPMIN";
            let mut found = None;
            for key in &args[1..args.len() - 1] {
                if let Some((member, score)) = txn
                    .zpop(key, 1, min, now)
                    .map_err(store_err)?
                    .into_iter()
                    .next()
                {
                    found = Some((key, member, score));
                    break;
                }
            }
            match found {
                Some((key, member, score)) => {
                    let event = if min {
                        b"zpopmin".as_slice()
                    } else {
                        b"zpopmax".as_slice()
                    };
                    store.notify_keyspace_event(crate::notify::CLASS_ZSET, event, key);
                    if txn.zcard(key, now).map_err(store_err)? == 0 {
                        notify_deleted_key(store, key);
                    }
                    resp::array_len(out, 3);
                    resp::bulk(out, key);
                    resp::bulk(out, &member);
                    resp::double(out, score);
                }
                None => resp::null_array(out),
            }
        }
        b"ZREMRANGEBYSCORE" => {
            arity(args, args.len() == 4)?;
            let (min, min_exclusive) = zset_score_bound(&args[2])?;
            let (max, max_exclusive) = zset_score_bound(&args[3])?;
            let values = txn
                .zrange_score(
                    &args[1],
                    min,
                    min_exclusive,
                    max,
                    max_exclusive,
                    false,
                    0,
                    None,
                    now,
                )
                .map_err(store_err)?;
            let members: Vec<_> = values.into_iter().map(|(member, _)| member).collect();
            let removed = txn.zrem(&args[1], &members, now).map_err(store_err)?;
            if removed > 0 {
                store.notify_keyspace_event(
                    crate::notify::CLASS_ZSET,
                    b"zremrangebyscore",
                    &args[1],
                );
                if txn.zcard(&args[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(store, &args[1]);
                }
            }
            resp::int(out, removed);
        }
        b"ZREMRANGEBYRANK" => {
            arity(args, args.len() == 4)?;
            let start = int_arg(&args[2])?;
            let stop = int_arg(&args[3])?;
            let len = txn.zcard(&args[1], now).map_err(store_err)?;
            let values = match normalize_rank_range(start, stop, len, false) {
                Some((start, stop)) => txn
                    .zrange_rank(&args[1], start, stop, false, 0, None, now)
                    .map_err(store_err)?,
                None => Vec::new(),
            };
            let members: Vec<_> = values.into_iter().map(|(member, _)| member).collect();
            let removed = txn.zrem(&args[1], &members, now).map_err(store_err)?;
            if removed > 0 {
                store.notify_keyspace_event(
                    crate::notify::CLASS_ZSET,
                    b"zremrangebyrank",
                    &args[1],
                );
                if txn.zcard(&args[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(store, &args[1]);
                }
            }
            resp::int(out, removed);
        }
        b"ZREMRANGEBYLEX" => {
            arity(args, args.len() == 4)?;
            let min = zset_lex_bound(&args[2])?;
            let max = zset_lex_bound(&args[3])?;
            let values = txn
                .zrange_lex(&args[1], min, max, false, 0, None, now)
                .map_err(store_err)?;
            let members: Vec<_> = values.into_iter().map(|(member, _)| member).collect();
            let removed = txn.zrem(&args[1], &members, now).map_err(store_err)?;
            if removed > 0 {
                store.notify_keyspace_event(crate::notify::CLASS_ZSET, b"zremrangebylex", &args[1]);
                if txn.zcard(&args[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(store, &args[1]);
                }
            }
            resp::int(out, removed);
        }
        _ => return Err("ERR command is not supported in MULTI".into()),
    }
    Ok(())
}

fn execute_collection_scan_command(
    name: &[u8],
    args: &[Bytes],
    txn: &mut Txn<'_>,
    now: Instant,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let parsed = parse_collection_scan_args(name, args)?;
    let kind = match name {
        b"SSCAN" => crate::store::CollectionScanKind::Set,
        b"HSCAN" => crate::store::CollectionScanKind::Hash,
        b"ZSCAN" => crate::store::CollectionScanKind::ZSet,
        _ => return Err("ERR syntax error".into()),
    };
    let (cursor, values) = txn
        .collection_scan(
            &args[1],
            crate::store::CollectionScanOptions {
                cursor: parsed.cursor,
                count: parsed.count,
                pattern: parsed.pattern.as_deref(),
                no_values: parsed.no_values,
                kind,
            },
            now,
        )
        .map_err(store_err)?;
    resp::array_len(out, 2);
    let mut cursor_buf = itoa::Buffer::new();
    resp::bulk(out, cursor_buf.format(cursor).as_bytes());
    let flat = name != b"SSCAN" && !(name == b"HSCAN" && parsed.no_values);
    resp::array_len(out, values.len() * if flat { 2 } else { 1 });
    for (member, value) in values {
        resp::bulk(out, &member);
        if flat {
            if let Some(value) = value {
                resp::bulk(out, &value);
            }
        }
    }
    Ok(())
}

fn execute_set_command(
    name: &[u8],
    args: &[Bytes],
    store: &Store,
    txn: &mut Txn<'_>,
    now: Instant,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    match name {
        b"SADD" => {
            arity(args, args.len() >= 3)?;
            let created = txn.exists(std::slice::from_ref(&args[1]), now) == 0;
            let added = txn
                .sadd(args[1].clone(), &args[2..], now)
                .map_err(store_err)?;
            if added > 0 {
                notify_change(store, crate::notify::CLASS_SET, b"sadd", &args[1], created);
            }
            resp::int(out, added);
        }
        b"SREM" => {
            arity(args, args.len() >= 3)?;
            let removed = txn.srem(&args[1], &args[2..], now).map_err(store_err)?;
            if removed > 0 {
                store.notify_keyspace_event(crate::notify::CLASS_SET, b"srem", &args[1]);
                if txn.scard(&args[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(store, &args[1]);
                }
            }
            resp::int(out, removed);
        }
        b"SISMEMBER" => {
            arity(args, args.len() == 3)?;
            resp::int(
                out,
                txn.sismember(&args[1], &args[2], now).map_err(store_err)? as i64,
            );
        }
        b"SMISMEMBER" => {
            arity(args, args.len() >= 3)?;
            let values = txn
                .smismember(&args[1], &args[2..], now)
                .map_err(store_err)?;
            resp::array_len(out, values.len());
            for value in values {
                resp::int(out, value as i64);
            }
        }
        b"SMEMBERS" | b"SINTER" | b"SUNION" | b"SDIFF" => {
            let members = match name {
                b"SMEMBERS" => {
                    arity(args, args.len() == 2)?;
                    txn.smembers(&args[1], now)
                }
                b"SINTER" => {
                    arity(args, args.len() >= 2)?;
                    txn.sinter(&args[1..], now)
                }
                b"SUNION" => {
                    arity(args, args.len() >= 2)?;
                    txn.sunion(&args[1..], now)
                }
                _ => {
                    arity(args, args.len() >= 2)?;
                    txn.sdiff(&args[1..], now)
                }
            }
            .map_err(store_err)?;
            resp::set_len(out, members.len());
            for member in members {
                resp::bulk(out, &member);
            }
        }
        b"SCARD" => {
            arity(args, args.len() == 2)?;
            resp::int(out, txn.scard(&args[1], now).map_err(store_err)? as i64);
        }
        b"SPOP" => {
            arity(args, args.len() == 2 || args.len() == 3)?;
            let values = txn
                .spop(
                    &args[1],
                    if args.len() == 3 {
                        usize::try_from(int_arg(&args[2])?)
                            .map_err(|_| "ERR value is out of range, must be positive")?
                    } else {
                        1
                    },
                    now,
                )
                .map_err(store_err)?;
            if !values.is_empty() {
                store.notify_keyspace_event(crate::notify::CLASS_SET, b"spop", &args[1]);
                if txn.scard(&args[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(store, &args[1]);
                }
            }
            if args.len() == 2 {
                match values.first() {
                    Some(value) => resp::bulk(out, value),
                    None => resp::null(out),
                }
            } else {
                resp::set_len(out, values.len());
                for value in values {
                    resp::bulk(out, &value);
                }
            }
        }
        b"SRANDMEMBER" => {
            arity(args, args.len() == 2 || args.len() == 3)?;
            let count = if args.len() == 3 {
                int_arg(&args[2])?
            } else {
                1
            };
            let values = txn.srandmember(&args[1], count, now).map_err(store_err)?;
            if args.len() == 2 {
                match values.first() {
                    Some(value) => resp::bulk(out, value),
                    None => resp::null(out),
                }
            } else {
                resp::array_len(out, values.len());
                for value in values {
                    resp::bulk(out, &value);
                }
            }
        }
        b"SMOVE" => {
            arity(args, args.len() == 4)?;
            let destination_created = txn.exists(std::slice::from_ref(&args[2]), now) == 0;
            let destination_has_member =
                txn.sismember(&args[2], &args[3], now).map_err(store_err)?;
            let moved = txn
                .smove(&args[1], &args[2], args[3].clone(), now)
                .map_err(store_err)?;
            if moved {
                store.notify_keyspace_event(crate::notify::CLASS_SET, b"srem", &args[1]);
                if txn.scard(&args[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(store, &args[1]);
                }
                if !destination_has_member {
                    notify_change(
                        store,
                        crate::notify::CLASS_SET,
                        b"sadd",
                        &args[2],
                        destination_created,
                    );
                }
            }
            resp::int(out, moved as i64);
        }
        b"SINTERCARD" => {
            let (keys, limit) = parse_sintercard_args(args)?;
            resp::int(
                out,
                txn.sintercard(&keys, limit, now).map_err(store_err)? as i64,
            );
        }
        b"SINTERSTORE" | b"SUNIONSTORE" | b"SDIFFSTORE" => {
            arity(args, args.len() >= 3)?;
            let missing_sources = txn_key_misses(store, txn, &args[2..], now);
            let members = match name {
                b"SINTERSTORE" => txn.sinter(&args[2..], now),
                b"SUNIONSTORE" => txn.sunion(&args[2..], now),
                _ => txn.sdiff(&args[2..], now),
            }
            .map_err(store_err)?;
            let destination_existed = txn.exists(std::slice::from_ref(&args[1]), now) != 0;
            let previous = if txn.key_type(&args[1], now) == Some(ValueType::Set) {
                Some(txn.smembers(&args[1], now).map_err(store_err)?)
            } else {
                None
            };
            let changed = previous.as_ref() != Some(&members);
            let count = txn
                .set_store(args[1].clone(), &members, now)
                .map_err(store_err)?;
            notify_key_misses(store, &missing_sources);
            if count > 0 || destination_existed {
                if count == 0 {
                    notify_deleted_key(store, &args[1]);
                } else if changed {
                    let event = match name {
                        b"SINTERSTORE" => b"sinterstore".as_slice(),
                        b"SUNIONSTORE" => b"sunionstore".as_slice(),
                        _ => b"sdiffstore".as_slice(),
                    };
                    notify_change(
                        store,
                        crate::notify::CLASS_SET,
                        event,
                        &args[1],
                        !destination_existed,
                    );
                }
            }
            resp::int(out, count as i64);
        }
        _ => return Err("ERR command is not supported".into()),
    }
    Ok(())
}

fn execute_txn_command(
    name: &[u8],
    a: &[Bytes],
    cx: &mut Ctx<'_>,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let result = execute_txn_command_inner(name, a, cx, txn, out);
    if result.is_ok() {
        notify_txn_read_misses(name, a, cx.store, txn, cx.now);
    }
    result
}

fn execute_txn_command_inner(
    name: &[u8],
    a: &[Bytes],
    cx: &mut Ctx<'_>,
    txn: &mut Txn<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    if matches!(
        name,
        b"SUBSCRIBE" | b"PSUBSCRIBE" | b"UNSUBSCRIBE" | b"PUNSUBSCRIBE" | b"PUBLISH" | b"PUBSUB"
    ) {
        return dispatch(name, a, cx, out);
    }
    let st = cx.store;
    let now = cx.now;
    if cx.repl.is_replica()
        && matches!(
            name,
            b"SET"
                | b"DEL"
                | b"UNLINK"
                | b"INCR"
                | b"DECR"
                | b"INCRBY"
                | b"DECRBY"
                | b"MSET"
                | b"APPEND"
                | b"SETRANGE"
                | b"GETSET"
                | b"GETDEL"
                | b"GETEX"
                | b"SETNX"
                | b"SETEX"
                | b"PSETEX"
                | b"MSETNX"
                | b"INCRBYFLOAT"
                | b"SETBIT"
                | b"BITFIELD"
                | b"BITOP"
                | b"PFADD"
                | b"PFMERGE"
                | b"PFDEBUG"
                | b"HSET"
                | b"HSETNX"
                | b"HDEL"
                | b"HINCRBY"
                | b"HINCRBYFLOAT"
                | b"ZADD"
                | b"ZINCRBY"
                | b"ZREM"
                | b"ZPOPMIN"
                | b"ZPOPMAX"
                | b"BZPOPMIN"
                | b"BZPOPMAX"
                | b"ZREMRANGEBYSCORE"
                | b"ZREMRANGEBYRANK"
                | b"ZREMRANGEBYLEX"
                | b"XADD"
                | b"XDEL"
                | b"XTRIM"
                | b"XGROUP"
                | b"XREADGROUP"
                | b"XACK"
                | b"XCLAIM"
                | b"XAUTOCLAIM"
                | b"LPUSH"
                | b"RPUSH"
                | b"LPUSHX"
                | b"RPUSHX"
                | b"LPOP"
                | b"RPOP"
                | b"LSET"
                | b"LTRIM"
                | b"LREM"
                | b"LMOVE"
                | b"BLPOP"
                | b"BRPOP"
                | b"BLMOVE"
                | b"EXPIRE"
                | b"PEXPIRE"
                | b"PERSIST"
                | b"SADD"
                | b"SREM"
                | b"SPOP"
                | b"SMOVE"
                | b"SINTERSTORE"
                | b"SUNIONSTORE"
                | b"SDIFFSTORE"
                | b"FLUSHALL"
                | b"FLUSHDB"
        )
    {
        return Err("READONLY You can't write against a read only replica.".into());
    }
    if cx.repl.is_loading()
        && matches!(
            name,
            b"GET"
                | b"MGET"
                | b"STRLEN"
                | b"GETRANGE"
                | b"SUBSTR"
                | b"LCS"
                | b"GETBIT"
                | b"BITCOUNT"
                | b"BITPOS"
                | b"BITFIELD_RO"
                | b"PFCOUNT"
                | b"EXISTS"
                | b"TTL"
                | b"PTTL"
                | b"DBSIZE"
                | b"SCAN"
                | b"DEBUG"
                | b"TYPE"
                | b"HGET"
                | b"HMGET"
                | b"HLEN"
                | b"HEXISTS"
                | b"HGETALL"
                | b"HKEYS"
                | b"HVALS"
                | b"HSTRLEN"
                | b"HSCAN"
                | b"SISMEMBER"
                | b"SMISMEMBER"
                | b"SMEMBERS"
                | b"SCARD"
                | b"SRANDMEMBER"
                | b"SINTER"
                | b"SINTERCARD"
                | b"SUNION"
                | b"SDIFF"
                | b"SSCAN"
                | b"LLEN"
                | b"LRANGE"
                | b"LINDEX"
                | b"ZCARD"
                | b"ZSCORE"
                | b"ZMSCORE"
                | b"ZRANK"
                | b"ZREVRANK"
                | b"ZCOUNT"
                | b"ZLEXCOUNT"
                | b"ZRANGE"
                | b"ZRANGEBYSCORE"
                | b"ZREVRANGEBYSCORE"
                | b"ZRANGEBYLEX"
                | b"ZREVRANGEBYLEX"
                | b"ZREVRANGE"
                | b"XLEN"
                | b"XRANGE"
                | b"XREVRANGE"
                | b"XREAD"
                | b"XPENDING"
                | b"XINFO"
                | b"ZSCAN"
        )
    {
        return Err("LOADING kvd is loading the dataset from its leader".into());
    }
    if is_coverage_command(name) {
        return execute_coverage_command(name, a, cx, txn, out);
    }
    if is_stream_command(name) {
        return execute_stream_command(name, a, cx, txn, out);
    }
    if is_zset_command(name) {
        return execute_zset_command(name, a, st, txn, now, out);
    }
    if is_collection_scan_command(name) {
        return execute_collection_scan_command(name, a, txn, now, out);
    }
    if is_set_command(name) {
        return execute_set_command(name, a, st, txn, now, out);
    }
    if is_string_command(name) {
        return execute_string_command(name, a, st, txn, now, out);
    }
    if is_bitmap_command(name) {
        return execute_bitmap_command(name, a, st, txn, now, out);
    }
    if is_hll_command(name) {
        return execute_hll_command(name, a, st, txn, now, out);
    }
    match name {
        b"PING" => {
            arity(a, a.len() <= 2)?;
            match a.get(1) {
                Some(message) => resp::bulk(out, message),
                None => resp::simple(out, "PONG"),
            }
        }
        b"ECHO" => {
            arity(a, a.len() == 2)?;
            resp::bulk(out, &a[1]);
        }
        b"SCAN" => scan_command(a, now, out, |cursor, count, pattern, type_filter, now| {
            txn.scan(cursor, count, pattern, type_filter, now)
        })?,
        b"GET" => match txn.get_checked(&a[1], now).map_err(store_err)? {
            Some(value) => resp::bulk(out, &value),
            None => resp::null(out),
        },
        b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" => {
            arity(a, a.len() >= 3)?;
            let created = txn.exists(std::slice::from_ref(&a[1]), now) == 0;
            let side = if name == b"LPUSH" || name == b"LPUSHX" {
                ListSide::Left
            } else {
                ListSide::Right
            };
            let only_existing = name == b"LPUSHX" || name == b"RPUSHX";
            let len = txn
                .list_push(a[1].clone(), a[2..].to_vec(), side, only_existing, now)
                .map_err(store_err)?;
            if len.is_some() {
                let event = if side == ListSide::Left {
                    b"lpush".as_slice()
                } else {
                    b"rpush".as_slice()
                };
                notify_change(st, crate::notify::CLASS_LIST, event, &a[1], created);
            }
            resp::int(out, len.unwrap_or(0) as i64);
        }
        b"LPOP" | b"RPOP" => {
            arity(a, a.len() == 2 || a.len() == 3)?;
            let count = if a.len() == 3 { list_count(&a[2])? } else { 1 };
            let side = if name == b"LPOP" {
                ListSide::Left
            } else {
                ListSide::Right
            };
            let values = txn.list_pop(&a[1], count, side, now).map_err(store_err)?;
            if values.as_ref().is_some_and(|values| !values.is_empty()) {
                let event = if side == ListSide::Left {
                    b"lpop".as_slice()
                } else {
                    b"rpop".as_slice()
                };
                st.notify_keyspace_event(crate::notify::CLASS_LIST, event, &a[1]);
                if txn.list_len(&a[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(st, &a[1]);
                }
            }
            match values {
                None if a.len() == 3 => resp::null_array(out),
                None => resp::null(out),
                Some(values) if a.len() == 3 => {
                    resp::array_len(out, values.len());
                    for value in values {
                        resp::bulk(out, &value);
                    }
                }
                Some(values) => match values.first() {
                    Some(value) => resp::bulk(out, value),
                    None => resp::null(out),
                },
            }
        }
        b"LLEN" => {
            arity(a, a.len() == 2)?;
            resp::int(out, txn.list_len(&a[1], now).map_err(store_err)? as i64);
        }
        b"LRANGE" => {
            arity(a, a.len() == 4)?;
            let values = txn
                .list_range(&a[1], int_arg(&a[2])?, int_arg(&a[3])?, now)
                .map_err(store_err)?;
            resp::array_len(out, values.len());
            for value in values {
                resp::bulk(out, &value);
            }
        }
        b"LINDEX" => {
            arity(a, a.len() == 3)?;
            match txn
                .list_index(&a[1], int_arg(&a[2])?, now)
                .map_err(store_err)?
            {
                Some(value) => resp::bulk(out, &value),
                None => resp::null(out),
            }
        }
        b"LSET" => {
            arity(a, a.len() == 4)?;
            txn.list_set(&a[1], int_arg(&a[2])?, a[3].clone(), now)
                .map_err(store_err)?;
            st.notify_keyspace_event(crate::notify::CLASS_LIST, b"lset", &a[1]);
            resp::simple(out, "OK");
        }
        b"LTRIM" => {
            arity(a, a.len() == 4)?;
            let old_len = txn.list_len(&a[1], now).map_err(store_err)?;
            txn.list_trim(&a[1], int_arg(&a[2])?, int_arg(&a[3])?, now)
                .map_err(store_err)?;
            let new_len = txn.list_len(&a[1], now).map_err(store_err)?;
            if old_len > 0 {
                st.notify_keyspace_event(crate::notify::CLASS_LIST, b"ltrim", &a[1]);
                if new_len == 0 {
                    notify_deleted_key(st, &a[1]);
                }
            }
            resp::simple(out, "OK");
        }
        b"LREM" => {
            arity(a, a.len() == 4)?;
            let removed = txn
                .list_rem(&a[1], int_arg(&a[2])?, &a[3], now)
                .map_err(store_err)?;
            if removed > 0 {
                st.notify_keyspace_event(crate::notify::CLASS_LIST, b"lrem", &a[1]);
                if txn.list_len(&a[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(st, &a[1]);
                }
            }
            resp::int(out, removed as i64);
        }
        b"LMOVE" | b"BLMOVE" => {
            arity(a, a.len() == if name == b"LMOVE" { 5 } else { 6 })?;
            if name == b"BLMOVE" {
                validate_block_timeout(&a[5])?;
            }
            let source_side = list_side(&a[3])?;
            let destination_side = list_side(&a[4])?;
            let destination_created = txn.exists(std::slice::from_ref(&a[2]), now) == 0;
            let value = txn
                .list_move(&a[1], &a[2], source_side, destination_side, now)
                .map_err(store_err)?;
            if value.is_some() {
                let push = if destination_side == ListSide::Left {
                    b"lpush".as_slice()
                } else {
                    b"rpush".as_slice()
                };
                let pop = if source_side == ListSide::Left {
                    b"lpop".as_slice()
                } else {
                    b"rpop".as_slice()
                };
                if a[1] == a[2] {
                    st.notify_keyspace_event(crate::notify::CLASS_LIST, push, &a[2]);
                } else {
                    notify_change(
                        st,
                        crate::notify::CLASS_LIST,
                        push,
                        &a[2],
                        destination_created,
                    );
                }
                st.notify_keyspace_event(crate::notify::CLASS_LIST, pop, &a[1]);
                if a[1] != a[2] && txn.list_len(&a[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(st, &a[1]);
                }
            }
            match value {
                Some(value) => resp::bulk(out, &value),
                None => resp::null(out),
            }
        }
        b"BLPOP" | b"BRPOP" => {
            arity(a, a.len() >= 3)?;
            let timeout = &a[a.len() - 1];
            validate_block_timeout(timeout)?;
            let side = if name == b"BLPOP" {
                ListSide::Left
            } else {
                ListSide::Right
            };
            let mut found = None;
            for key in &a[1..a.len() - 1] {
                if let Some(values) = txn.list_pop(key, 1, side, now).map_err(store_err)? {
                    if let Some(value) = values.into_iter().next() {
                        found = Some((key, value));
                        break;
                    }
                }
            }
            match found {
                Some((key, value)) => {
                    let event = if side == ListSide::Left {
                        b"lpop".as_slice()
                    } else {
                        b"rpop".as_slice()
                    };
                    st.notify_keyspace_event(crate::notify::CLASS_LIST, event, key);
                    if txn.list_len(key, now).map_err(store_err)? == 0 {
                        notify_deleted_key(st, key);
                    }
                    resp::array_len(out, 2);
                    resp::bulk(out, key);
                    resp::bulk(out, &value);
                }
                None => resp::null_array(out),
            }
        }
        b"TYPE" => {
            let kind = match txn.key_type(&a[1], now) {
                None => "none",
                Some(ValueType::String) => "string",
                Some(ValueType::Hash) => "hash",
                Some(ValueType::Set) => "set",
                Some(ValueType::List) => "list",
                Some(ValueType::ZSet) => "zset",
                Some(ValueType::Stream) => "stream",
            };
            resp::simple(out, kind);
        }
        b"SET" => {
            let (opts, get) = parse_set_options(a, now)?;
            let old = if get {
                txn.get_checked(&a[1], now).map_err(store_err)?
            } else {
                None
            };
            let has_ttl = opts.expires_at.is_some();
            let (ok, previous) = txn
                .set(a[1].clone(), a[2].clone(), opts, now)
                .map_err(store_err)?;
            if get && old.is_none() {
                st.notify_keyspace_event(crate::notify::CLASS_KEYMISS, b"keymiss", &a[1]);
            }
            if ok {
                notify_change(
                    st,
                    crate::notify::CLASS_STRING,
                    b"set",
                    &a[1],
                    previous.is_none(),
                );
                if has_ttl {
                    st.notify_keyspace_event(crate::notify::CLASS_GENERIC, b"expire", &a[1]);
                }
            }
            if get {
                match old {
                    Some(value) => resp::bulk(out, &value),
                    None => resp::null(out),
                }
            } else if ok {
                resp::simple(out, "OK");
            } else {
                resp::null(out);
            }
        }
        b"DEL" | b"UNLINK" => {
            let mut seen = std::collections::HashSet::new();
            let mut deleted = Vec::new();
            for key in &a[1..] {
                if seen.insert(key.clone()) && txn.exists(std::slice::from_ref(key), now) != 0 {
                    deleted.push(key.clone());
                }
            }
            let count = txn.del(&a[1..], now);
            for key in deleted {
                notify_deleted_key(st, &key);
            }
            resp::int(out, count);
        }
        b"EXISTS" => resp::int(out, txn.exists(&a[1..], now)),
        b"INCR" | b"DECR" => {
            let delta = if name == b"INCR" { 1 } else { -1 };
            let created = txn.exists(std::slice::from_ref(&a[1]), now) == 0;
            let value = txn.incr_by(&a[1], delta, now).map_err(store_err)?;
            notify_change(st, crate::notify::CLASS_STRING, b"incrby", &a[1], created);
            resp::int(out, value);
        }
        b"INCRBY" | b"DECRBY" => {
            let mut delta = int_arg(&a[2])?;
            if name == b"DECRBY" {
                delta = delta
                    .checked_neg()
                    .ok_or_else(|| store_err(StoreError::Overflow))?;
            }
            let created = txn.exists(std::slice::from_ref(&a[1]), now) == 0;
            let value = txn.incr_by(&a[1], delta, now).map_err(store_err)?;
            notify_change(st, crate::notify::CLASS_STRING, b"incrby", &a[1], created);
            resp::int(out, value);
        }
        b"MGET" => {
            let values = txn.mget_checked(&a[1..], now).map_err(store_err)?;
            resp::array_len(out, values.len());
            for value in values {
                match value {
                    Some(value) => resp::bulk(out, &value),
                    None => resp::null(out),
                }
            }
        }
        b"MSET" => {
            let pairs = a[1..]
                .chunks(2)
                .map(|pair| (pair[0].clone(), pair[1].clone()))
                .collect::<Vec<_>>();
            let keys = pairs.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>();
            let created = keys
                .iter()
                .map(|key| txn.exists(std::slice::from_ref(key), now) == 0)
                .collect::<Vec<_>>();
            txn.mset(pairs, now).map_err(store_err)?;
            for (key, created) in keys.iter().zip(created) {
                notify_change(st, crate::notify::CLASS_STRING, b"set", key, created);
            }
            resp::simple(out, "OK");
        }
        b"HSET" => {
            let created = txn.exists(std::slice::from_ref(&a[1]), now) == 0;
            let fields = a[2..]
                .chunks(2)
                .map(|pair| (pair[0].clone(), pair[1].clone()))
                .collect();
            let added = txn.hset(a[1].clone(), fields, now).map_err(store_err)?;
            notify_change(st, crate::notify::CLASS_HASH, b"hset", &a[1], created);
            resp::int(out, added);
        }
        b"HSETNX" => {
            let created = txn.exists(std::slice::from_ref(&a[1]), now) == 0;
            let added = txn
                .hsetnx(a[1].clone(), a[2].clone(), a[3].clone(), now)
                .map_err(store_err)?;
            if added {
                notify_change(st, crate::notify::CLASS_HASH, b"hset", &a[1], created);
            }
            resp::int(out, added as i64);
        }
        b"HGET" => match txn.hget(&a[1], &a[2], now).map_err(store_err)? {
            Some(value) => resp::bulk(out, &value),
            None => resp::null(out),
        },
        b"HMGET" => {
            let fields = a[2..].to_vec();
            let values = txn.hmget(&a[1], &fields, now).map_err(store_err)?;
            resp::array_len(out, values.len());
            for value in values {
                match value {
                    Some(value) => resp::bulk(out, &value),
                    None => resp::null(out),
                }
            }
        }
        b"HDEL" => {
            let removed = txn.hdel(&a[1], &a[2..], now).map_err(store_err)?;
            if removed > 0 {
                st.notify_keyspace_event(crate::notify::CLASS_HASH, b"hdel", &a[1]);
                if txn.hlen(&a[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(st, &a[1]);
                }
            }
            resp::int(out, removed);
        }
        b"HLEN" => resp::int(out, txn.hlen(&a[1], now).map_err(store_err)? as i64),
        b"HEXISTS" => resp::int(
            out,
            txn.hexists(&a[1], &a[2], now).map_err(store_err)? as i64,
        ),
        b"HGETALL" | b"HKEYS" | b"HVALS" => {
            let fields = txn.hgetall(&a[1], now).map_err(store_err)?;
            match name {
                b"HGETALL" => {
                    resp::map_len(out, fields.len());
                    for (field, value) in fields {
                        resp::bulk(out, &field);
                        resp::bulk(out, &value);
                    }
                }
                b"HKEYS" => {
                    resp::array_len(out, fields.len());
                    for (field, _) in fields {
                        resp::bulk(out, &field);
                    }
                }
                _ => {
                    resp::array_len(out, fields.len());
                    for (_, value) in fields {
                        resp::bulk(out, &value);
                    }
                }
            }
        }
        b"HSTRLEN" => resp::int(
            out,
            txn.hget(&a[1], &a[2], now)
                .map_err(store_err)?
                .map_or(0, |value| value.len()) as i64,
        ),
        b"HINCRBY" => {
            let created = txn.exists(std::slice::from_ref(&a[1]), now) == 0;
            let value = txn
                .hincrby(a[1].clone(), a[2].clone(), int_arg(&a[3])?, now)
                .map_err(store_err)?;
            notify_change(st, crate::notify::CLASS_HASH, b"hincrby", &a[1], created);
            resp::int(out, value);
        }
        b"HINCRBYFLOAT" => {
            let created = txn.exists(std::slice::from_ref(&a[1]), now) == 0;
            let value = txn
                .hincrbyfloat(a[1].clone(), a[2].clone(), float_arg(&a[3])?, now)
                .map_err(store_err)?;
            notify_change(
                st,
                crate::notify::CLASS_HASH,
                b"hincrbyfloat",
                &a[1],
                created,
            );
            resp::bulk(out, &value);
        }
        b"EXPIRE" | b"PEXPIRE" => {
            let amount = int_arg(&a[2])?;
            let millis = name == b"PEXPIRE";
            let duration = Duration::from_millis(if millis {
                amount.max(0) as u64
            } else {
                (amount.max(0) as u64).saturating_mul(1000)
            });
            let at = if amount <= 0 {
                now
            } else {
                now.checked_add(duration).ok_or("ERR invalid expire time")?
            };
            let applied = txn.expire_at(&a[1], at, now);
            if applied && amount > 0 {
                st.notify_keyspace_event(crate::notify::CLASS_GENERIC, b"expire", &a[1]);
            }
            resp::int(out, applied as i64);
        }
        b"TTL" | b"PTTL" => resp::int(
            out,
            match txn.ttl(&a[1], now) {
                Ttl::Missing => -2,
                Ttl::Persistent => -1,
                Ttl::Expires(duration) if name == b"PTTL" => duration.as_millis() as i64,
                Ttl::Expires(duration) => (duration.as_millis() as i64 + 500) / 1000,
            },
        ),
        b"PERSIST" => {
            let changed = txn.persist(&a[1], now);
            if changed {
                st.notify_keyspace_event(crate::notify::CLASS_GENERIC, b"persist", &a[1]);
            }
            resp::int(out, changed as i64);
        }
        b"DBSIZE" => resp::int(out, txn.len() as i64),
        b"FLUSHALL" | b"FLUSHDB" => {
            txn.flush();
            resp::simple(out, "OK");
        }
        b"SELECT" => resp::simple(out, "OK"),
        b"INFO" => info_command(a, cx, out)?,
        b"DEBUG" => {
            let (keys, digest) = txn.digest();
            resp::simple(out, &format!("{keys}:{digest:016x}"));
        }
        b"LASTSAVE" => resp::int(
            out,
            cx.metrics
                .persist
                .last_save_unix
                .load(std::sync::atomic::Ordering::Relaxed) as i64,
        ),
        b"SLOWLOG" => slowlog_command(a, cx, out)?,
        b"COMMAND" => command_command(a, out)?,
        b"CONFIG" => config_command(a, cx, out)?,
        _ => return Err("ERR command is not supported in MULTI".into()),
    }
    Ok(())
}

fn script_command(args: &[Bytes], out: &mut dyn resp::ReplyOutput) -> R {
    let subcommand = args.get(1).map(|value| value.to_ascii_uppercase());
    match subcommand.as_deref() {
        Some(b"LOAD") => {
            arity(args, args.len() == 3)?;
            let sha = crate::scripting::load(&args[2])?;
            resp::bulk(out, sha.as_bytes());
        }
        Some(b"EXISTS") => {
            let exists = crate::scripting::exists(&args[2..]);
            resp::array_len(out, exists.len());
            for exists in exists {
                resp::int(out, i64::from(exists));
            }
        }
        Some(b"FLUSH") => {
            arity(
                args,
                args.len() == 2
                    || (args.len() == 3
                        && (args[2].eq_ignore_ascii_case(b"ASYNC")
                            || args[2].eq_ignore_ascii_case(b"SYNC"))),
            )?;
            crate::scripting::flush();
            resp::simple(out, "OK");
        }
        Some(b"KILL") => {
            arity(args, args.len() == 2)?;
            crate::scripting::kill()?;
            resp::simple(out, "OK");
        }
        _ => return Err("ERR Unknown subcommand or wrong number of arguments for SCRIPT".into()),
    }
    Ok(())
}

fn command_command(args: &[Bytes], out: &mut dyn resp::ReplyOutput) -> R {
    match args
        .get(1)
        .map(|value| value.to_ascii_uppercase())
        .as_deref()
    {
        Some(b"GETKEYS") => {
            arity(args, args.len() >= 3)?;
            let name = args[2].to_ascii_uppercase();
            let keys = command_keys(&name, &args[2..]).0;
            resp::array_len(out, keys.len());
            for key in keys {
                resp::bulk(out, &key);
            }
            Ok(())
        }
        _ => {
            resp::array_len(out, 0);
            Ok(())
        }
    }
}

fn eval_command(
    args: &[Bytes],
    cx: &Ctx<'_>,
    state: &mut ConnectionState<'_>,
    out: &mut dyn resp::ReplyOutput,
    track_reads: bool,
) -> R {
    let _tracking_origin = state
        .tracking_enabled
        .then(|| crate::tracking::set_origin(state.client_id));
    let tracking_client = state.client_id;
    let track_script_reads = track_reads && state.tracking_enabled;
    arity(args, args.len() >= 3)?;
    let key_count = usize::try_from(int_arg(&args[2])?)
        .map_err(|_| "ERR Number of keys can't be greater than number of args")?;
    if args.len() < 3 + key_count {
        return Err("ERR Number of keys can't be greater than number of args".into());
    }
    let keys = &args[3..3 + key_count];
    let argv = &args[3 + key_count..];
    let read_only =
        args[0].eq_ignore_ascii_case(b"EVAL_RO") || args[0].eq_ignore_ascii_case(b"EVALSHA_RO");
    let source = (!args[0].eq_ignore_ascii_case(b"EVAL")
        && !args[0].eq_ignore_ascii_case(b"EVAL_RO"))
    .then_some(args[1].as_ref());
    let body = source.is_none().then_some(args[1].as_ref());
    let txn_started = LUA_PROFILE_SAMPLE.with(Cell::get).map(|_| Instant::now());
    let mut txn = cx.store.txn(keys, false);
    if let Some(started) = txn_started {
        LUA_PROFILE_TXN_NS.with(|txn| txn.set(started.elapsed().as_nanos()));
    }
    let mut script_session = cx.pubsub.session();
    script_session.set_protocol(cx.session.protocol());
    let mut script_cx = Ctx {
        store: cx.store,
        metrics: cx.metrics,
        now: cx.now,
        persist: cx.persist,
        repl: cx.repl,
        journal: cx.journal,
        cluster: cx.cluster,
        pubsub: cx.pubsub,
        session: &mut script_session,
        lua_time_limit: cx.lua_time_limit,
        lua_maxmemory: cx.lua_maxmemory,
    };
    let mut run_script = || {
        crate::scripting::eval(
            crate::scripting::EvalOptions {
                source: body,
                sha: source,
                keys,
                args: argv,
                read_only,
                time_limit: cx.lua_time_limit,
                memory_limit: cx.lua_maxmemory,
            },
            |call_args, _, resp_version, control| {
                if call_args.is_empty() {
                    return Err("ERR wrong number of arguments for redis.call".into());
                }
                let mut call_args = call_args.to_vec();
                call_args[0] =
                    Bytes::from(String::from_utf8_lossy(&call_args[0]).to_ascii_uppercase());
                let name = call_args[0].as_ref();
                if matches!(
                    name,
                    b"EVAL" | b"EVALSHA" | b"EVAL_RO" | b"EVALSHA_RO" | b"SCRIPT"
                ) {
                    return Err("ERR command is not supported in scripts".into());
                }
                authorize_acl(&call_args, state, "user_script")?;
                validate_queued(name, &call_args, &script_cx).map_err(|error| {
                    if error.starts_with("ERR wrong number of arguments for '") {
                        "ERR Wrong number of args calling Redis command from script".to_owned()
                    } else {
                        error
                    }
                })?;
                let (command_keys, global) = command_keys(name, &call_args);
                let is_sort = matches!(name, b"SORT" | b"SORT_RO");
                if global && !is_sort {
                    return Err("ERR command is not supported in scripts".into());
                }
                let mut access_keys = command_keys.clone();
                if is_sort {
                    access_keys.extend(sort_accessed_keys(&mut txn, &call_args, cx.now)?);
                }
                if track_script_reads && is_readonly_command(name) {
                    for key in &access_keys {
                        cx.store.track_read(tracking_client, key);
                    }
                }
                for key in &access_keys {
                    if is_sort && !keys.iter().any(|declared| declared == key) {
                        return Err(if cx.cluster.is_some() {
                            "ERR Script attempted to access a non local key".into()
                        } else {
                            "ERR Script attempted to access key not declared in KEYS".into()
                        });
                    }
                    if cx.cluster.is_some() {
                        if !keys.iter().any(|declared| declared == key) {
                            return Err("ERR Script attempted to access a non local key".into());
                        }
                    } else {
                        let shard = cx.store.shard_of(key);
                        if !keys
                            .iter()
                            .any(|declared| cx.store.shard_of(declared) == shard)
                        {
                            return Err(
                                "ERR Script attempted to access key not declared in KEYS".into()
                            );
                        }
                    }
                }
                if read_only && !is_readonly_command(name) {
                    return Err("ERR Write commands are not allowed from read-only scripts.".into());
                }
                if !is_readonly_command(name) {
                    control.mark_write()?;
                }
                let mut output = BytesMut::new();
                let protocol = if resp_version == 3 {
                    resp::Protocol::Resp3
                } else {
                    resp::Protocol::Resp2
                };
                let command_started = LUA_PROFILE_SAMPLE.with(Cell::get).map(|_| Instant::now());
                {
                    let mut writer = resp::ProtocolWriter::new(&mut output, protocol);
                    execute_txn_command(name, &call_args, &mut script_cx, &mut txn, &mut writer)?;
                }
                if let (Some(seq), Some(started)) =
                    (LUA_PROFILE_SAMPLE.with(Cell::get), command_started)
                {
                    eprintln!(
                        "lua_inner_command_profile seq={seq} execute_txn_command_ns={}",
                        started.elapsed().as_nanos()
                    );
                }
                crate::scripting::parse_reply(output)
            },
            |owner| cx.store.mark_script_shards(keys, owner),
        )
    };
    let offloaded = LUA_SCRIPT_OFFLOADED.with(Cell::get);
    let multi_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|handle| handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    let reply = if offloaded {
        run_script()?
    } else if multi_thread {
        tokio::task::block_in_place(run_script)?
    } else {
        run_script()?
    };
    append_reply(out, reply);
    Ok(())
}

fn append_reply(out: &mut dyn resp::ReplyOutput, reply: resp::Reply) {
    match reply {
        resp::Reply::Simple(value) => resp::simple(out, &value),
        resp::Reply::Error(value) => resp::error(out, &value),
        resp::Reply::Int(value) => resp::int(out, value),
        resp::Reply::Bulk(Some(value)) => resp::bulk(out, &value),
        resp::Reply::Bulk(None) => resp::null(out),
        resp::Reply::Array(Some(values)) => {
            resp::array_len(out, values.len());
            for value in values {
                append_reply(out, value);
            }
        }
        resp::Reply::Array(None) => resp::null_array(out),
        resp::Reply::Map(values) => {
            resp::map_len(out, values.len());
            for (key, value) in values {
                append_reply(out, key);
                append_reply(out, value);
            }
        }
        resp::Reply::Set(values) => {
            resp::set_len(out, values.len());
            for value in values {
                append_reply(out, value);
            }
        }
        resp::Reply::Push(values) => {
            resp::push(out, values.len());
            for value in values {
                append_reply(out, value);
            }
        }
        resp::Reply::Double(value) => match value.parse::<f64>() {
            Ok(value) => resp::double(out, value),
            Err(_) => resp::bulk(out, value.as_bytes()),
        },
        resp::Reply::Boolean(value) => resp::boolean(out, value),
        resp::Reply::Null => resp::null(out),
        resp::Reply::Verbatim(value) => resp::bulk(out, &value),
    }
}

fn config_command(args: &[Bytes], cx: &Ctx<'_>, out: &mut dyn resp::ReplyOutput) -> R {
    #[derive(Clone)]
    enum Update {
        Notify(Bytes),
        SlowThreshold(i64),
        SlowMaxLen(usize),
        MaxClients(usize),
        Timeout(Option<u64>),
    }

    let Some(subcommand) = args.get(1) else {
        return Err("ERR wrong number of arguments for 'config' command".into());
    };
    match subcommand.to_ascii_uppercase().as_slice() {
        b"GET" => {
            arity(args, args.len() >= 3)?;
            let persist_config = cx.persist.map(|persist| persist.config());
            let repl_config = cx.repl.config();
            let timeout = cx.metrics.introspection.timeout_millis().unwrap_or(0) / 1000;
            let dir = persist_config.map_or_else(
                || {
                    std::env::current_dir()
                        .unwrap_or_default()
                        .display()
                        .to_string()
                },
                |config| config.dir.display().to_string(),
            );
            let values = vec![
                (
                    "appendfsync",
                    persist_config
                        .map_or("everysec", |c| c.fsync.as_str())
                        .to_owned(),
                ),
                (
                    "appendonly",
                    if persist_config.is_some_and(|c| c.appendonly) {
                        "yes"
                    } else {
                        "no"
                    }
                    .to_owned(),
                ),
                ("bind", cx.metrics.introspection.bind()),
                (
                    "cluster-enabled",
                    if cx.cluster.is_some() { "yes" } else { "no" }.to_owned(),
                ),
                ("databases", "1".to_owned()),
                ("dir", dir),
                ("lua-maxmemory", cx.lua_maxmemory.to_string()),
                ("lua-time-limit", cx.lua_time_limit.as_millis().to_string()),
                (
                    "maxclients",
                    cx.metrics
                        .introspection
                        .max_clients
                        .load(std::sync::atomic::Ordering::Relaxed)
                        .to_string(),
                ),
                ("maxmemory", cx.store.maxmemory().to_string()),
                (
                    "maxmemory-policy",
                    cx.store.eviction_policy().as_str().to_owned(),
                ),
                (
                    "min-replicas-max-lag",
                    repl_config.min_replicas_max_lag.as_secs().to_string(),
                ),
                (
                    "min-replicas-to-write",
                    repl_config.min_replicas_to_write.to_string(),
                ),
                (
                    "notify-keyspace-events",
                    cx.store.keyspace_events().canonical_flags(),
                ),
                (
                    "port",
                    cx.metrics
                        .introspection
                        .port
                        .load(std::sync::atomic::Ordering::Relaxed)
                        .to_string(),
                ),
                ("save", String::new()),
                (
                    "slowlog-log-slower-than",
                    cx.metrics
                        .introspection
                        .slowlog_threshold_usec()
                        .to_string(),
                ),
                (
                    "slowlog-max-len",
                    cx.metrics.introspection.slowlog_max_len().to_string(),
                ),
                ("timeout", timeout.to_string()),
                (
                    "tracking-table-max-keys",
                    cx.store.tracking_table_max_keys().to_string(),
                ),
            ];
            let mut matched = Vec::new();
            let mut seen = std::collections::HashSet::new();
            for (key, value) in values {
                if args
                    .iter()
                    .skip(2)
                    .any(|pattern| config_pattern_matches(pattern, key.as_bytes()))
                    && seen.insert(key)
                {
                    matched.push((key, value));
                }
            }
            resp::map_len(out, matched.len());
            for (key, value) in matched {
                resp::bulk(out, key.as_bytes());
                resp::bulk(out, value.as_bytes());
            }
        }
        b"SET" => {
            if args.len() < 4 || args.len() % 2 != 0 {
                return Err("ERR CONFIG SET requires one or more parameter-value pairs".into());
            }
            let mut updates = Vec::new();
            let mut maxmemory = cx.store.maxmemory();
            let mut policy = cx.store.eviction_policy();
            for pair in args[2..].chunks_exact(2) {
                let option = String::from_utf8_lossy(&pair[0]).to_ascii_lowercase();
                match option.as_str() {
                    "maxmemory" => {
                        maxmemory = parse_config_memory(&pair[1]).map_err(|error| {
                            format!("ERR CONFIG SET failed (possibly related to argument 'maxmemory') - {error}")
                        })?;
                    }
                    "maxmemory-policy" => {
                        policy = match pair[1].to_ascii_lowercase().as_slice() {
                            b"noeviction" => crate::store::Eviction::NoEviction,
                            b"allkeys-lru" => crate::store::Eviction::AllKeysLru,
                            b"volatile-lru" => crate::store::Eviction::VolatileLru,
                            b"allkeys-random" => crate::store::Eviction::AllKeysRandom,
                            _ => {
                                return Err("ERR CONFIG SET failed (possibly related to argument 'maxmemory-policy') - argument(s) must be one of the following: volatile-lru, volatile-lfu, volatile-random, volatile-ttl, allkeys-lru, allkeys-lfu, allkeys-random, noeviction".into())
                            }
                        };
                    }
                    "notify-keyspace-events" => {
                        crate::notify::KeyspaceEvents::parse_flags(&pair[1]).map_err(|error| {
                            format!("ERR CONFIG SET failed (possibly related to argument 'notify-keyspace-events') - {error}")
                        })?;
                        updates.push(Update::Notify(pair[1].clone()));
                    }
                    "slowlog-log-slower-than" => {
                        let value = std::str::from_utf8(&pair[1])
                            .ok()
                            .and_then(|value| value.parse::<i64>().ok())
                            .ok_or("ERR CONFIG SET failed (possibly related to argument 'slowlog-log-slower-than') - argument couldn't be parsed into an integer")?;
                        if value < -1 {
                            return Err("ERR CONFIG SET failed (possibly related to argument 'slowlog-log-slower-than') - argument must be between -1 and 9223372036854775807 inclusive".into());
                        }
                        updates.push(Update::SlowThreshold(value));
                    }
                    "slowlog-max-len" => {
                        let value = std::str::from_utf8(&pair[1])
                            .ok()
                            .and_then(|value| value.parse::<i64>().ok())
                            .ok_or("ERR CONFIG SET failed (possibly related to argument 'slowlog-max-len') - argument couldn't be parsed into an integer")?;
                        if value < 0 {
                            return Err("ERR CONFIG SET failed (possibly related to argument 'slowlog-max-len') - argument must be between 0 and 9223372036854775807 inclusive".into());
                        }
                        updates.push(Update::SlowMaxLen(value as usize));
                    }
                    "maxclients" => {
                        let value = std::str::from_utf8(&pair[1])
                            .ok()
                            .and_then(|value| value.parse::<u64>().ok())
                            .ok_or("ERR CONFIG SET failed (possibly related to argument 'maxclients') - argument couldn't be parsed into an integer")?;
                        if !(1..=u32::MAX as u64).contains(&value) {
                            return Err("ERR CONFIG SET failed (possibly related to argument 'maxclients') - argument must be between 1 and 4294967295 inclusive".into());
                        }
                        updates.push(Update::MaxClients(value as usize));
                    }
                    "timeout" => {
                        let value = std::str::from_utf8(&pair[1])
                            .ok()
                            .and_then(|value| value.parse::<u64>().ok())
                            .ok_or("ERR CONFIG SET failed (possibly related to argument 'timeout') - argument couldn't be parsed into an integer")?;
                        if value > i32::MAX as u64 {
                            return Err("ERR CONFIG SET failed (possibly related to argument 'timeout') - argument must be between 0 and 2147483647 inclusive".into());
                        }
                        updates.push(Update::Timeout((value > 0).then_some(value * 1000)));
                    }
                    _ => {
                        return Err(format!(
                            "ERR Unknown option or number of arguments for CONFIG SET - '{}'",
                            String::from_utf8_lossy(&pair[0])
                        ));
                    }
                }
            }
            cx.store.set_memory_config(maxmemory, policy);
            for update in updates {
                match update {
                    Update::Notify(value) => {
                        let flags = crate::notify::KeyspaceEvents::parse_flags(&value)
                            .expect("validated notification events");
                        cx.store.keyspace_events().set_flags(flags);
                    }
                    Update::SlowThreshold(value) => {
                        cx.metrics.introspection.set_slowlog_threshold_usec(value);
                    }
                    Update::SlowMaxLen(value) => {
                        cx.metrics.introspection.set_slowlog_max_len(value);
                    }
                    Update::MaxClients(value) => {
                        cx.metrics.introspection.set_max_clients(value);
                    }
                    Update::Timeout(value) => {
                        cx.metrics.introspection.set_timeout_millis(value);
                    }
                }
            }
            resp::simple(out, "OK");
        }
        b"RESETSTAT" => {
            arity(args, args.len() == 2)?;
            cx.metrics.introspection.reset_stats();
            cx.metrics.introspection.stats_reset_metrics(cx.metrics);
            cx.store.reset_stats();
            resp::simple(out, "OK");
        }
        b"REWRITE" => {
            arity(args, args.len() == 2)?;
            return Err("ERR The server is running without a config file".into());
        }
        b"HELP" => {
            arity(args, args.len() == 2)?;
            const HELP: &[&str] = &[
                "CONFIG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "GET <pattern>",
                "    Return parameters matching the glob-like <pattern>.",
                "SET <directive> <value>",
                "    Set the configuration <directive> to <value>.",
                "RESETSTAT",
                "    Reset statistics reported by INFO.",
                "REWRITE",
                "    Rewrite the configuration file.",
                "HELP",
                "    Prints this help.",
            ];
            resp::array_len(out, HELP.len());
            for line in HELP {
                resp::bulk(out, line.as_bytes());
            }
        }
        _ => {
            return Err(
                "ERR Unknown subcommand or wrong number of arguments for 'CONFIG'. Try CONFIG HELP."
                    .into(),
            );
        }
    }
    Ok(())
}

fn parse_config_memory(value: &[u8]) -> Result<usize, String> {
    let text = std::str::from_utf8(value)
        .map_err(|_| "argument must be a memory value".to_owned())?
        .trim()
        .to_ascii_lowercase();
    let split = text
        .find(|character: char| !character.is_ascii_digit())
        .unwrap_or(text.len());
    let number = text[..split]
        .parse::<u64>()
        .map_err(|_| "argument must be a memory value".to_owned())?;
    let suffix = &text[split..];
    let multiplier = match suffix {
        "" => 1,
        "k" => 1_000,
        "kb" => 1 << 10,
        "m" => 1_000_000,
        "mb" => 1 << 20,
        "g" => 1_000_000_000,
        "gb" => 1 << 30,
        "t" => 1_000_000_000_000,
        "tb" => 1 << 40,
        _ => return Err("argument must be a memory value".into()),
    };
    usize::try_from(
        number
            .checked_mul(multiplier)
            .ok_or_else(|| "argument must be a memory value".to_owned())?,
    )
    .map_err(|_| "argument must be a memory value".to_owned())
}

fn slowlog_command(args: &[Bytes], cx: &Ctx<'_>, out: &mut dyn resp::ReplyOutput) -> R {
    arity(args, args.len() >= 2)?;
    match args[1].to_ascii_uppercase().as_slice() {
        b"GET" => {
            arity(args, args.len() == 2 || args.len() == 3)?;
            let count = match args.get(2) {
                None => 10,
                Some(value) => {
                    let count = int_arg(value)?;
                    if count < -1 {
                        return Err("ERR count should be greater than or equal to -1".into());
                    }
                    if count == -1 {
                        usize::MAX
                    } else {
                        count as usize
                    }
                }
            };
            let entries = cx.metrics.introspection.slowlog_get(count);
            resp::array_len(out, entries.len());
            for entry in entries {
                resp::array_len(out, 6);
                resp::int(out, entry.id as i64);
                resp::int(out, entry.timestamp as i64);
                resp::int(out, entry.usec as i64);
                resp::array_len(out, entry.argv.len());
                for arg in entry.argv {
                    resp::bulk(out, arg.as_bytes());
                }
                resp::bulk(out, entry.addr.as_bytes());
                resp::bulk(out, entry.name.as_bytes());
            }
        }
        b"LEN" => {
            arity(args, args.len() == 2)?;
            resp::int(out, cx.metrics.introspection.slowlog_len() as i64);
        }
        b"RESET" => {
            arity(args, args.len() == 2)?;
            cx.metrics.introspection.slowlog_reset();
            resp::simple(out, "OK");
        }
        b"HELP" => {
            arity(args, args.len() == 2)?;
            const HELP: &[&str] = &[
                "SLOWLOG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "GET [<count>]",
                "    Return top <count> entries from the slowlog (default: 10, -1 mean all).",
                "    Entries are made of:",
                "    id, timestamp, time in microseconds, arguments array, client IP and port,",
                "    client name",
                "LEN",
                "    Return the length of the slowlog.",
                "RESET",
                "    Reset the slowlog.",
                "HELP",
                "    Print this help.",
            ];
            resp::array_len(out, HELP.len());
            for line in HELP {
                resp::bulk(out, line.as_bytes());
            }
        }
        _ => {
            let subcommand = String::from_utf8_lossy(&args[1]);
            return Err(format!(
                "ERR unknown subcommand '{subcommand}'. Try SLOWLOG HELP."
            ));
        }
    }
    Ok(())
}

fn info_command(args: &[Bytes], cx: &Ctx<'_>, out: &mut dyn resp::ReplyOutput) -> R {
    const SECTIONS: &[&str] = &[
        "server",
        "clients",
        "memory",
        "persistence",
        "stats",
        "replication",
        "cpu",
        "modules",
        "commandstats",
        "errorstats",
        "latencystats",
        "cluster",
        "keyspace",
    ];
    let requested = args
        .iter()
        .skip(1)
        .map(|section| String::from_utf8_lossy(section).to_ascii_lowercase())
        .collect::<Vec<_>>();
    let all = requested
        .iter()
        .any(|section| matches!(section.as_str(), "all" | "everything"));
    let default = requested.is_empty()
        || requested
            .iter()
            .any(|section| section.as_str() == "default");
    let selected = requested
        .iter()
        .filter(|section| !matches!(section.as_str(), "default" | "all" | "everything"))
        .collect::<std::collections::HashSet<_>>();
    let mut info = String::with_capacity(4096);
    let clients = cx.metrics.introspection.clients();
    let snapshots = clients
        .iter()
        .map(|client| (client, client.snapshot()))
        .collect::<Vec<_>>();
    let (keys, expires) = cx.store.keyspace_counts(cx.now);
    let used_memory = cx.store.try_keyspace_stats().1;
    let maxmemory = cx.store.maxmemory();
    let uptime = cx.metrics.introspection.uptime().as_secs();
    let timeout_configured = cx.metrics.introspection.timeout_millis().is_some();
    let command_total = cx
        .metrics
        .commands_total
        .load(std::sync::atomic::Ordering::Relaxed);
    let client_count = snapshots
        .iter()
        .filter(|(_, snapshot)| snapshot.role_flag.is_none())
        .count();

    for section in SECTIONS {
        let default_section = !matches!(*section, "commandstats" | "latencystats");
        if !all
            && !(default && default_section)
            && !selected
                .iter()
                .any(|requested| requested.as_str() == *section)
        {
            continue;
        }
        match *section {
            "server" => {
                let exe = std::env::current_exe()
                    .ok()
                    .map(|path| path.display().to_string())
                    .unwrap_or_default();
                info.push_str(&format!(
                    "# Server\r\nredis_version:7.4.0\r\nkvd_version:{}\r\nrhcs_version:{}\r\nredis_mode:{}\r\nos:{}\r\narch_bits:{}\r\nprocess_id:{}\r\nrun_id:{}\r\ntcp_port:{}\r\nuptime_in_seconds:{}\r\nuptime_in_days:{}\r\nexecutable:{}\r\nconfig_file:\r\n",
                    env!("CARGO_PKG_VERSION"),
                    env!("CARGO_PKG_VERSION"),
                    if cx.cluster.is_some() { "cluster" } else { "standalone" },
                    std::env::consts::OS,
                    usize::BITS,
                    std::process::id(),
                    cx.metrics.introspection.run_id(),
                    cx.metrics.introspection.port.load(std::sync::atomic::Ordering::Relaxed),
                    uptime,
                    uptime / 86_400,
                    exe
                ));
            }
            "clients" => {
                let blocked = snapshots
                    .iter()
                    .filter(|(_, snapshot)| snapshot.blocked)
                    .count();
                let pubsub_clients = snapshots
                    .iter()
                    .filter(|(_, snapshot)| snapshot.sub + snapshot.psub + snapshot.ssub > 0)
                    .count();
                let watching = snapshots.iter().filter(|(_, s)| s.watch > 0).count();
                let watched_keys = snapshots.iter().map(|(_, s)| s.watch).sum::<usize>();
                info.push_str(&format!(
                    "# Clients\r\nconnected_clients:{}\r\nmaxclients:{}\r\nblocked_clients:{}\r\npubsub_clients:{}\r\nwatching_clients:{}\r\nclients_in_timeout_table:{}\r\ntotal_watched_keys:{}\r\ntotal_blocking_keys:{}\r\n",
                    client_count,
                    cx.metrics.introspection.max_clients.load(std::sync::atomic::Ordering::Relaxed),
                    blocked,
                    pubsub_clients,
                    watching,
                    if timeout_configured { client_count } else { 0 },
                    watched_keys,
                    blocked
                ));
            }
            "memory" => {
                info.push_str(&format!(
                    "# Memory\r\nused_memory:{}\r\nused_memory_human:{}\r\nused_memory_peak:{}\r\nmaxmemory:{}\r\nmaxmemory_human:{}\r\nmaxmemory_policy:{}\r\nshards:{}\r\nscan_cursor_bytes:{}\r\n",
                    used_memory,
                    crate::introspection::human_bytes(used_memory),
                    used_memory,
                    maxmemory,
                    crate::introspection::human_bytes(maxmemory),
                    cx.store.eviction_policy(),
                    cx.store.shard_count(),
                    cx.store.scan_cursor_bytes()
                ));
            }
            "persistence" => {
                let config = cx.persist.map(|persist| persist.config());
                info.push_str(&format!(
                    "# Persistence\r\nloading:0\r\nrdb_bgsave_in_progress:0\r\nrdb_last_save_time:{}\r\naof_enabled:{}\r\naof_rewrite_in_progress:0\r\nappendfsync:{}\r\ndir:{}\r\nkv_aof_size_bytes:{}\r\nkv_aof_fsyncs_total:{}\r\nkv_aof_write_errors_total:{}\r\nkv_snapshot_size_bytes:{}\r\nkv_rewrites_total:{}\r\nkv_rewrite_failures_total:{}\r\nkv_last_save_timestamp_seconds:{}\r\nkv_recovery_snapshot_keys:{}\r\nkv_recovery_aof_records:{}\r\nkv_recovery_truncated_bytes:{}\r\n",
                    cx.metrics.persist.last_save_unix.load(std::sync::atomic::Ordering::Relaxed),
                    u8::from(config.is_some_and(|config| config.appendonly)),
                    config.map_or("everysec", |config| config.fsync.as_str()),
                    config.map_or_else(String::new, |config| config.dir.display().to_string()),
                    cx.metrics.persist.aof_size.load(std::sync::atomic::Ordering::Relaxed),
                    cx.metrics.persist.aof_fsyncs.load(std::sync::atomic::Ordering::Relaxed),
                    cx.metrics.persist.aof_write_errors.load(std::sync::atomic::Ordering::Relaxed),
                    cx.metrics.persist.snapshot_size.load(std::sync::atomic::Ordering::Relaxed),
                    cx.metrics.persist.rewrites.load(std::sync::atomic::Ordering::Relaxed),
                    cx.metrics.persist.rewrite_failures.load(std::sync::atomic::Ordering::Relaxed),
                    cx.metrics.persist.last_save_unix.load(std::sync::atomic::Ordering::Relaxed),
                    cx.metrics.persist.loaded_keys.load(std::sync::atomic::Ordering::Relaxed),
                    cx.metrics.persist.replayed_records.load(std::sync::atomic::Ordering::Relaxed),
                    cx.metrics.persist.truncated_bytes.load(std::sync::atomic::Ordering::Relaxed)
                ));
            }
            "stats" => {
                let (channels, patterns) = cx.pubsub.counts();
                info.push_str(&format!(
                    "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\ninstantaneous_ops_per_sec:{}\r\ntotal_net_input_bytes:{}\r\ntotal_net_output_bytes:{}\r\nrejected_connections:{}\r\nexpired_keys:{}\r\nevicted_keys:{}\r\nkeyspace_hits:0\r\nkeyspace_misses:0\r\npubsub_channels:{}\r\npubsub_patterns:{}\r\nkeyspace_notifications_total:{}\r\n",
                    cx.metrics.connections_total.load(std::sync::atomic::Ordering::Relaxed),
                    command_total,
                    command_total / uptime.max(1),
                    cx.metrics.bytes_read_total.load(std::sync::atomic::Ordering::Relaxed),
                    cx.metrics.bytes_written_total.load(std::sync::atomic::Ordering::Relaxed),
                    cx.metrics.connections_rejected.load(std::sync::atomic::Ordering::Relaxed),
                    cx.store.expired_total(),
                    cx.store.evicted_total(),
                    channels,
                    patterns,
                    cx.store.keyspace_notifications_total()
                ));
            }
            "replication" => {
                info.push_str(&cx.repl.info(cx.journal.offset()));
            }
            "cpu" => {
                let (system, user) = crate::introspection::cpu_times_seconds();
                info.push_str(&format!(
                    "# CPU\r\nused_cpu_sys:{system:.2}\r\nused_cpu_user:{user:.2}\r\n"
                ));
            }
            "modules" => info.push_str("# Modules\r\n"),
            "latencystats" => info.push_str("# Latencystats\r\n"),
            "errorstats" => {
                info.push_str("# Errorstats\r\n");
                for (prefix, count) in cx.metrics.introspection.error_stats() {
                    info.push_str(&format!(
                        "errorstat_{}:count={count}\r\n",
                        prefix.to_ascii_uppercase()
                    ));
                }
            }
            "cluster" => {
                info.push_str(&format!(
                    "# Cluster\r\ncluster_enabled:{}\r\n",
                    u8::from(cx.cluster.is_some())
                ));
            }
            "keyspace" => {
                info.push_str("# Keyspace\r\n");
                if keys > 0 {
                    info.push_str(&format!("db0:keys={keys},expires={expires},avg_ttl=0\r\n"));
                }
            }
            "commandstats" => {
                info.push_str("# Commandstats\r\n");
                let mut stats = cx.metrics.introspection.command_stats();
                stats.sort_unstable_by_key(|entry| entry.0);
                for (name, calls, usec, rejected, failed) in stats {
                    let per_call = usec as f64 / calls as f64;
                    info.push_str(&format!(
                        "cmdstat_{name}:calls={calls},usec={usec},usec_per_call={per_call:.2},rejected_calls={rejected},failed_calls={failed}\r\n"
                    ));
                }
            }
            _ => unreachable!(),
        }
    }
    resp::bulk(out, info.as_bytes());
    Ok(())
}

fn config_pattern_matches(pattern: &[u8], value: &[u8]) -> bool {
    let mut previous = vec![false; value.len() + 1];
    previous[0] = true;
    for token in pattern {
        let mut current = vec![false; value.len() + 1];
        if *token == b'*' {
            current[0] = previous[0];
            for index in 1..=value.len() {
                current[index] = previous[index] || current[index - 1];
            }
        } else {
            for index in 1..=value.len() {
                current[index] = previous[index - 1]
                    && (*token == b'?' || token.eq_ignore_ascii_case(&value[index - 1]));
            }
        }
        previous = current;
    }
    previous[value.len()]
}

fn dispatch(name: &[u8], a: &[Bytes], cx: &mut Ctx<'_>, out: &mut dyn resp::ReplyOutput) -> R {
    let result = dispatch_inner(name, a, cx, out);
    if result.is_ok() {
        notify_read_misses(name, a, cx.store, cx.now);
    }
    result
}

fn dispatch_inner(
    name: &[u8],
    a: &[Bytes],
    cx: &mut Ctx<'_>,
    out: &mut dyn resp::ReplyOutput,
) -> R {
    let st = cx.store;
    let now = cx.now;
    if is_stream_command(name) {
        let keys = command_keys(name, a).0;
        let mut txn = st.txn(&keys, false);
        let result = execute_stream_command(name, a, cx, &mut txn, out);
        drop(txn);
        if result.is_ok() && matches!(name, b"XADD" | b"XDEL" | b"XTRIM" | b"XGROUP") {
            for key in keys {
                st.serve_blocked(&key);
            }
        }
        return result;
    }
    if is_zset_command(name) {
        let keys = if matches!(name, b"BZPOPMIN" | b"BZPOPMAX") {
            if a.len() > 2 {
                a[1..a.len() - 1].to_vec()
            } else {
                Vec::new()
            }
        } else {
            a.get(1).cloned().into_iter().collect()
        };
        let mut txn = st.txn(&keys, false);
        let result = execute_zset_command(name, a, st, &mut txn, now, out);
        drop(txn);
        if result.is_ok() && matches!(name, b"ZADD" | b"ZINCRBY") && a.len() > 1 {
            st.serve_blocked(&a[1]);
        }
        return result;
    }
    if is_coverage_command(name) {
        let (keys, global) = command_keys(name, a);
        let mut txn = st.txn(&keys, global);
        let result = execute_coverage_command(name, a, cx, &mut txn, out);
        drop(txn);
        if result.is_ok() {
            for key in coverage_write_keys(name, a) {
                st.serve_blocked(&key);
            }
        }
        return result;
    }
    if is_collection_scan_command(name) || is_set_command(name) {
        let keys = command_keys(name, a).0;
        let mut txn = st.txn(&keys, false);
        let result = if is_collection_scan_command(name) {
            execute_collection_scan_command(name, a, &mut txn, now, out)
        } else {
            execute_set_command(name, a, st, &mut txn, now, out)
        };
        drop(txn);
        return result;
    }
    if is_string_command(name) {
        let keys = command_keys(name, a).0;
        let mut txn = st.txn(&keys, false);
        let result = execute_string_command(name, a, st, &mut txn, now, out);
        drop(txn);
        return result;
    }
    if is_bitmap_command(name) {
        let keys = command_keys(name, a).0;
        let mut txn = st.txn(&keys, false);
        let result = execute_bitmap_command(name, a, st, &mut txn, now, out);
        drop(txn);
        return result;
    }
    if is_hll_command(name) {
        let keys = command_keys(name, a).0;
        let mut txn = st.txn(&keys, false);
        let result = execute_hll_command(name, a, st, &mut txn, now, out);
        drop(txn);
        return result;
    }
    match name {
        b"PING" => {
            arity(a, a.len() <= 2)?;
            if cx.session.is_subscribed() && cx.session.protocol() == resp::Protocol::Resp2 {
                resp::array_len(out, 2);
                resp::bulk(out, b"pong");
                resp::bulk(out, a.get(1).map_or(&[], |m| &m[..]));
            } else {
                match a.get(1) {
                    Some(m) => resp::bulk(out, m),
                    None => resp::simple(out, "PONG"),
                }
            }
        }
        b"SUBSCRIBE" | b"PSUBSCRIBE" => {
            arity(a, a.len() >= 2)?;
            if name == b"SUBSCRIBE" {
                cx.session.subscribe_channels(&a[1..], out);
            } else {
                cx.session.subscribe_patterns(&a[1..], out);
            }
        }
        b"UNSUBSCRIBE" | b"PUNSUBSCRIBE" => {
            if name == b"UNSUBSCRIBE" {
                cx.session.unsubscribe_channels(&a[1..], out);
            } else {
                cx.session.unsubscribe_patterns(&a[1..], out);
            }
        }
        b"PUBLISH" => {
            arity(a, a.len() == 3)?;
            resp::int(out, cx.pubsub.publish(&a[1], &a[2]) as i64);
        }
        b"PUBSUB" => {
            arity(a, a.len() >= 2)?;
            if a[1].eq_ignore_ascii_case(b"CHANNELS") {
                arity(a, a.len() == 2 || a.len() == 3)?;
                let channels = cx.pubsub.channels(a.get(2));
                resp::array_len(out, channels.len());
                for channel in channels {
                    resp::bulk(out, &channel);
                }
            } else if a[1].eq_ignore_ascii_case(b"NUMSUB") {
                let subscriptions = cx.pubsub.numsub(&a[2..]);
                resp::array_len(out, subscriptions.len() * 2);
                for (channel, count) in subscriptions {
                    resp::bulk(out, &channel);
                    resp::int(out, count as i64);
                }
            } else if a[1].eq_ignore_ascii_case(b"NUMPAT") {
                arity(a, a.len() == 2)?;
                resp::int(out, cx.pubsub.numpat() as i64);
            } else {
                return Err("ERR unknown PUBSUB subcommand".into());
            }
        }
        b"ECHO" => {
            arity(a, a.len() == 2)?;
            resp::bulk(out, &a[1]);
        }
        b"SCAN" => scan_command(a, now, out, |cursor, count, pattern, type_filter, now| {
            st.scan(cursor, count, pattern, type_filter, now)
        })?,
        b"GET" => {
            arity(a, a.len() == 2)?;
            match st.get_checked(&a[1], now).map_err(store_err)? {
                Some(v) => resp::bulk(out, &v),
                None => resp::null(out),
            }
        }
        b"TYPE" => {
            arity(a, a.len() == 2)?;
            let kind = match st.key_type(&a[1], now) {
                None => "none",
                Some(ValueType::String) => "string",
                Some(ValueType::Hash) => "hash",
                Some(ValueType::Set) => "set",
                Some(ValueType::List) => "list",
                Some(ValueType::ZSet) => "zset",
                Some(ValueType::Stream) => "stream",
            };
            resp::simple(out, kind);
        }
        b"DUMP" => {
            arity(a, a.len() == 2)?;
            match st.dump_value(&a[1], now).map_err(store_err)? {
                Some((value, expires_at)) => {
                    let payload = dump_payload(&value, expires_at)?;
                    resp::bulk(out, &payload);
                }
                None => resp::null(out),
            }
        }
        b"RESTORE" => {
            arity(a, a.len() >= 4)?;
            let ttl = int_arg(&a[2])?;
            if ttl < 0 {
                return Err("ERR invalid TTL value, must be >= 0".into());
            }
            let mut replace = false;
            let mut absolute_ttl = false;
            for option in &a[4..] {
                if option.eq_ignore_ascii_case(b"REPLACE") && !replace {
                    replace = true;
                } else if option.eq_ignore_ascii_case(b"ABSTTL") && !absolute_ttl {
                    absolute_ttl = true;
                } else {
                    return Err("ERR syntax error".into());
                }
            }
            let (value, payload_expiry) = decode_dump_payload(&a[3])?;
            let expires_at = if absolute_ttl {
                Some(ttl as u64)
            } else if ttl > 0 {
                Some(
                    clock()
                        .unix_ms(now)
                        .checked_add(ttl as u64)
                        .ok_or_else(|| "ERR invalid TTL value, must be >= 0".to_string())?,
                )
            } else {
                payload_expiry
            };
            let created = st.exists(std::slice::from_ref(&a[1]), now) == 0;
            st.restore_value(a[1].clone(), value, expires_at, replace, now)
                .map_err(store_err)?;
            notify_change(st, crate::notify::CLASS_GENERIC, b"restore", &a[1], created);
            resp::simple(out, "OK");
        }
        b"SET" => {
            let (opts, get) = parse_set_options(a, now)?;
            let old = if get {
                st.get_checked(&a[1], now).map_err(store_err)?
            } else {
                None
            };
            let has_ttl = opts.expires_at.is_some();
            let (ok, previous) = st
                .set(a[1].clone(), a[2].clone(), opts, now)
                .map_err(store_err)?;
            if get && old.is_none() {
                st.notify_keyspace_event(crate::notify::CLASS_KEYMISS, b"keymiss", &a[1]);
            }
            if ok {
                notify_change(
                    st,
                    crate::notify::CLASS_STRING,
                    b"set",
                    &a[1],
                    previous.is_none(),
                );
                if has_ttl {
                    st.notify_keyspace_event(crate::notify::CLASS_GENERIC, b"expire", &a[1]);
                }
            }
            if get {
                match old {
                    Some(value) => resp::bulk(out, &value),
                    None => resp::null(out),
                }
            } else if ok {
                resp::simple(out, "OK");
            } else {
                resp::null(out);
            }
        }
        b"DEL" | b"UNLINK" => {
            arity(a, a.len() >= 2)?;
            let mut seen = std::collections::HashSet::new();
            let mut deleted = Vec::new();
            for key in &a[1..] {
                if seen.insert(key.clone()) && st.exists(std::slice::from_ref(key), now) != 0 {
                    deleted.push(key.clone());
                }
            }
            let count = st.del(&a[1..], now);
            for key in deleted {
                notify_deleted_key(st, &key);
            }
            resp::int(out, count);
        }
        b"EXISTS" => {
            arity(a, a.len() >= 2)?;
            resp::int(out, st.exists(&a[1..], now));
        }
        b"INCR" | b"DECR" => {
            arity(a, a.len() == 2)?;
            let d = if name == b"INCR" { 1 } else { -1 };
            let created = st.exists(std::slice::from_ref(&a[1]), now) == 0;
            let value = st.incr_by(&a[1], d, now).map_err(store_err)?;
            notify_change(st, crate::notify::CLASS_STRING, b"incrby", &a[1], created);
            resp::int(out, value);
        }
        b"INCRBY" | b"DECRBY" => {
            arity(a, a.len() == 3)?;
            let mut d = int_arg(&a[2])?;
            if name == b"DECRBY" {
                d = d
                    .checked_neg()
                    .ok_or_else(|| store_err(StoreError::Overflow))?;
            }
            let created = st.exists(std::slice::from_ref(&a[1]), now) == 0;
            let value = st.incr_by(&a[1], d, now).map_err(store_err)?;
            notify_change(st, crate::notify::CLASS_STRING, b"incrby", &a[1], created);
            resp::int(out, value);
        }
        b"MGET" => {
            arity(a, a.len() >= 2)?;
            let vals = st.mget_checked(&a[1..], now).map_err(store_err)?;
            resp::array_len(out, vals.len());
            for v in vals {
                match v {
                    Some(v) => resp::bulk(out, &v),
                    None => resp::null(out),
                }
            }
        }
        b"MSET" => {
            arity(a, a.len() >= 3 && a.len() % 2 == 1)?;
            let pairs = a[1..]
                .chunks(2)
                .map(|pair| (pair[0].clone(), pair[1].clone()))
                .collect::<Vec<_>>();
            let keys = pairs.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>();
            let mut txn = st.txn(&keys, false);
            let created = keys
                .iter()
                .map(|key| txn.exists(std::slice::from_ref(key), now) == 0)
                .collect::<Vec<_>>();
            txn.mset(pairs, now).map_err(store_err)?;
            for (key, created) in keys.iter().zip(created) {
                notify_change(st, crate::notify::CLASS_STRING, b"set", key, created);
            }
            resp::simple(out, "OK");
        }
        b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" => {
            arity(a, a.len() >= 3)?;
            let created = st.exists(std::slice::from_ref(&a[1]), now) == 0;
            let side = if name == b"LPUSH" || name == b"LPUSHX" {
                ListSide::Left
            } else {
                ListSide::Right
            };
            let only_existing = name == b"LPUSHX" || name == b"RPUSHX";
            let len = st
                .list_push(a[1].clone(), a[2..].to_vec(), side, only_existing, now)
                .map_err(store_err)?;
            if len.is_some() {
                let event = if side == ListSide::Left {
                    b"lpush".as_slice()
                } else {
                    b"rpush".as_slice()
                };
                notify_change(st, crate::notify::CLASS_LIST, event, &a[1], created);
            }
            resp::int(out, len.unwrap_or(0) as i64);
        }
        b"LPOP" | b"RPOP" => {
            arity(a, a.len() == 2 || a.len() == 3)?;
            let count = if a.len() == 3 { list_count(&a[2])? } else { 1 };
            let side = if name == b"LPOP" {
                ListSide::Left
            } else {
                ListSide::Right
            };
            let values = st.list_pop(&a[1], count, side, now).map_err(store_err)?;
            if values.as_ref().is_some_and(|values| !values.is_empty()) {
                let event = if side == ListSide::Left {
                    b"lpop".as_slice()
                } else {
                    b"rpop".as_slice()
                };
                st.notify_keyspace_event(crate::notify::CLASS_LIST, event, &a[1]);
                if st.list_len(&a[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(st, &a[1]);
                }
            }
            match values {
                None if a.len() == 3 => resp::null_array(out),
                None => resp::null(out),
                Some(values) if a.len() == 3 => {
                    resp::array_len(out, values.len());
                    for value in values {
                        resp::bulk(out, &value);
                    }
                }
                Some(values) => match values.first() {
                    Some(value) => resp::bulk(out, value),
                    None => resp::null(out),
                },
            }
        }
        b"LLEN" => {
            arity(a, a.len() == 2)?;
            resp::int(out, st.list_len(&a[1], now).map_err(store_err)? as i64);
        }
        b"LRANGE" => {
            arity(a, a.len() == 4)?;
            let values = st
                .list_range(&a[1], int_arg(&a[2])?, int_arg(&a[3])?, now)
                .map_err(store_err)?;
            resp::array_len(out, values.len());
            for value in values {
                resp::bulk(out, &value);
            }
        }
        b"LINDEX" => {
            arity(a, a.len() == 3)?;
            match st
                .list_index(&a[1], int_arg(&a[2])?, now)
                .map_err(store_err)?
            {
                Some(value) => resp::bulk(out, &value),
                None => resp::null(out),
            }
        }
        b"LSET" => {
            arity(a, a.len() == 4)?;
            st.list_set(&a[1], int_arg(&a[2])?, a[3].clone(), now)
                .map_err(store_err)?;
            st.notify_keyspace_event(crate::notify::CLASS_LIST, b"lset", &a[1]);
            resp::simple(out, "OK");
        }
        b"LTRIM" => {
            arity(a, a.len() == 4)?;
            let old_len = st.list_len(&a[1], now).map_err(store_err)?;
            st.list_trim(&a[1], int_arg(&a[2])?, int_arg(&a[3])?, now)
                .map_err(store_err)?;
            let new_len = st.list_len(&a[1], now).map_err(store_err)?;
            if old_len > 0 {
                st.notify_keyspace_event(crate::notify::CLASS_LIST, b"ltrim", &a[1]);
                if new_len == 0 {
                    notify_deleted_key(st, &a[1]);
                }
            }
            resp::simple(out, "OK");
        }
        b"LREM" => {
            arity(a, a.len() == 4)?;
            let removed = st
                .list_rem(&a[1], int_arg(&a[2])?, &a[3], now)
                .map_err(store_err)?;
            if removed > 0 {
                st.notify_keyspace_event(crate::notify::CLASS_LIST, b"lrem", &a[1]);
                if st.list_len(&a[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(st, &a[1]);
                }
            }
            resp::int(out, removed as i64);
        }
        b"LMOVE" | b"BLMOVE" => {
            arity(a, a.len() == if name == b"LMOVE" { 5 } else { 6 })?;
            if name == b"BLMOVE" {
                validate_block_timeout(&a[5])?;
            }
            let source_side = list_side(&a[3])?;
            let destination_side = list_side(&a[4])?;
            let destination_created = st.exists(std::slice::from_ref(&a[2]), now) == 0;
            let value = st
                .list_move(
                    a[1].clone(),
                    a[2].clone(),
                    source_side,
                    destination_side,
                    now,
                )
                .map_err(store_err)?;
            if value.is_some() {
                let push = if destination_side == ListSide::Left {
                    b"lpush".as_slice()
                } else {
                    b"rpush".as_slice()
                };
                let pop = if source_side == ListSide::Left {
                    b"lpop".as_slice()
                } else {
                    b"rpop".as_slice()
                };
                if a[1] == a[2] {
                    st.notify_keyspace_event(crate::notify::CLASS_LIST, push, &a[2]);
                } else {
                    notify_change(
                        st,
                        crate::notify::CLASS_LIST,
                        push,
                        &a[2],
                        destination_created,
                    );
                }
                st.notify_keyspace_event(crate::notify::CLASS_LIST, pop, &a[1]);
                if a[1] != a[2] && st.list_len(&a[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(st, &a[1]);
                }
            }
            match value {
                Some(value) => resp::bulk(out, &value),
                None => resp::null(out),
            }
        }
        b"BLPOP" | b"BRPOP" => {
            arity(a, a.len() >= 3)?;
            validate_block_timeout(&a[a.len() - 1])?;
            let side = if name == b"BLPOP" {
                ListSide::Left
            } else {
                ListSide::Right
            };
            let mut found = None;
            for key in &a[1..a.len() - 1] {
                if let Some(values) = st.list_pop(key, 1, side, now).map_err(store_err)? {
                    if let Some(value) = values.into_iter().next() {
                        found = Some((key, value));
                        break;
                    }
                }
            }
            match found {
                Some((key, value)) => {
                    let event = if side == ListSide::Left {
                        b"lpop".as_slice()
                    } else {
                        b"rpop".as_slice()
                    };
                    st.notify_keyspace_event(crate::notify::CLASS_LIST, event, key);
                    if st.list_len(key, now).map_err(store_err)? == 0 {
                        notify_deleted_key(st, key);
                    }
                    resp::array_len(out, 2);
                    resp::bulk(out, key);
                    resp::bulk(out, &value);
                }
                None => resp::null_array(out),
            }
        }
        b"HSET" => {
            arity(a, a.len() >= 4 && a.len() % 2 == 0)?;
            let created = st.exists(std::slice::from_ref(&a[1]), now) == 0;
            let fields = a[2..]
                .chunks(2)
                .map(|pair| (pair[0].clone(), pair[1].clone()))
                .collect();
            let added = st.hset(a[1].clone(), fields, now).map_err(store_err)?;
            notify_change(st, crate::notify::CLASS_HASH, b"hset", &a[1], created);
            resp::int(out, added);
        }
        b"HSETNX" => {
            arity(a, a.len() == 4)?;
            let created = st.exists(std::slice::from_ref(&a[1]), now) == 0;
            let added = st
                .hsetnx(a[1].clone(), a[2].clone(), a[3].clone(), now)
                .map_err(store_err)?;
            if added {
                notify_change(st, crate::notify::CLASS_HASH, b"hset", &a[1], created);
            }
            resp::int(out, added as i64);
        }
        b"HGET" => {
            arity(a, a.len() == 3)?;
            match st.hget(&a[1], &a[2], now).map_err(store_err)? {
                Some(value) => resp::bulk(out, &value),
                None => resp::null(out),
            }
        }
        b"HMGET" => {
            arity(a, a.len() >= 3)?;
            let fields = a[2..].to_vec();
            let values = st.hmget(&a[1], &fields, now).map_err(store_err)?;
            resp::array_len(out, values.len());
            for value in values {
                match value {
                    Some(value) => resp::bulk(out, &value),
                    None => resp::null(out),
                }
            }
        }
        b"HDEL" => {
            arity(a, a.len() >= 3)?;
            let removed = st.hdel(&a[1], &a[2..], now).map_err(store_err)?;
            if removed > 0 {
                st.notify_keyspace_event(crate::notify::CLASS_HASH, b"hdel", &a[1]);
                if st.hlen(&a[1], now).map_err(store_err)? == 0 {
                    notify_deleted_key(st, &a[1]);
                }
            }
            resp::int(out, removed);
        }
        b"HLEN" => {
            arity(a, a.len() == 2)?;
            resp::int(out, st.hlen(&a[1], now).map_err(store_err)? as i64);
        }
        b"HEXISTS" => {
            arity(a, a.len() == 3)?;
            resp::int(
                out,
                st.hexists(&a[1], &a[2], now).map_err(store_err)? as i64,
            );
        }
        b"HGETALL" | b"HKEYS" | b"HVALS" => {
            arity(a, a.len() == 2)?;
            let fields = st.hgetall(&a[1], now).map_err(store_err)?;
            match name {
                b"HGETALL" => {
                    resp::map_len(out, fields.len());
                    for (field, value) in fields {
                        resp::bulk(out, &field);
                        resp::bulk(out, &value);
                    }
                }
                b"HKEYS" => {
                    resp::array_len(out, fields.len());
                    for (field, _) in fields {
                        resp::bulk(out, &field);
                    }
                }
                _ => {
                    resp::array_len(out, fields.len());
                    for (_, value) in fields {
                        resp::bulk(out, &value);
                    }
                }
            }
        }
        b"HSTRLEN" => {
            arity(a, a.len() == 3)?;
            resp::int(
                out,
                st.hget(&a[1], &a[2], now)
                    .map_err(store_err)?
                    .map_or(0, |value| value.len()) as i64,
            );
        }
        b"HINCRBY" => {
            arity(a, a.len() == 4)?;
            let created = st.exists(std::slice::from_ref(&a[1]), now) == 0;
            let value = st
                .hincrby(a[1].clone(), a[2].clone(), int_arg(&a[3])?, now)
                .map_err(store_err)?;
            notify_change(st, crate::notify::CLASS_HASH, b"hincrby", &a[1], created);
            resp::int(out, value);
        }
        b"HINCRBYFLOAT" => {
            arity(a, a.len() == 4)?;
            let created = st.exists(std::slice::from_ref(&a[1]), now) == 0;
            let value = st
                .hincrbyfloat(a[1].clone(), a[2].clone(), float_arg(&a[3])?, now)
                .map_err(store_err)?;
            notify_change(
                st,
                crate::notify::CLASS_HASH,
                b"hincrbyfloat",
                &a[1],
                created,
            );
            resp::bulk(out, &value);
        }
        b"EXPIRE" | b"PEXPIRE" => {
            arity(a, a.len() == 3)?;
            let n = int_arg(&a[2])?;
            let ms = name == b"PEXPIRE";
            let d = Duration::from_millis(if ms {
                n.max(0) as u64
            } else {
                (n.max(0) as u64).saturating_mul(1000)
            });
            let at = if n <= 0 {
                now
            } else {
                now.checked_add(d).ok_or("ERR invalid expire time")?
            };
            let applied = st.expire_at(&a[1], at, now);
            if applied && n > 0 {
                st.notify_keyspace_event(crate::notify::CLASS_GENERIC, b"expire", &a[1]);
            }
            resp::int(out, applied as i64);
        }
        b"TTL" | b"PTTL" => {
            arity(a, a.len() == 2)?;
            resp::int(
                out,
                match st.ttl(&a[1], now) {
                    Ttl::Missing => -2,
                    Ttl::Persistent => -1,
                    Ttl::Expires(d) if name == b"PTTL" => d.as_millis() as i64,
                    Ttl::Expires(d) => (d.as_millis() as i64 + 500) / 1000,
                },
            );
        }
        b"PERSIST" => {
            arity(a, a.len() == 2)?;
            let changed = st.persist(&a[1], now);
            if changed {
                st.notify_keyspace_event(crate::notify::CLASS_GENERIC, b"persist", &a[1]);
            }
            resp::int(out, changed as i64);
        }
        b"DBSIZE" => {
            arity(a, a.len() == 1)?;
            resp::int(out, st.len() as i64);
        }
        b"FLUSHALL" | b"FLUSHDB" => {
            st.flush_checked().map_err(store_err)?;
            resp::simple(out, "OK");
        }
        b"SELECT" => {
            arity(a, a.len() == 2)?;
            if &a[1][..] != b"0" {
                return Err("ERR DB index is out of range".into());
            }
            resp::simple(out, "OK");
        }
        b"INFO" => info_command(a, cx, out)?,
        // Enough for redis-cli and redis-benchmark handshakes.
        b"BGSAVE" | b"BGREWRITEAOF" => {
            let p = cx
                .persist
                .ok_or("ERR persistence is disabled (start with --dir)")?;
            p.request_rewrite();
            resp::simple(out, "Background saving started");
        }
        b"REPLICAOF" | b"SLAVEOF" => {
            arity(a, a.len() == 3)?;
            if a[1].eq_ignore_ascii_case(b"NO") && a[2].eq_ignore_ascii_case(b"ONE") {
                cx.repl.replicaof(st, None);
            } else {
                let host = String::from_utf8(a[1].to_vec()).map_err(|_| "ERR Invalid host")?;
                let port = std::str::from_utf8(&a[2])
                    .ok()
                    .and_then(|p| p.parse::<u16>().ok())
                    .ok_or("ERR Invalid master port")?;
                cx.repl.replicaof(st, Some((host, port)));
            }
            resp::simple(out, "OK");
        }
        b"REPLCONF" => resp::simple(out, "OK"),
        b"DEBUG" => {
            arity(a, a.len() == 2 && a[1].eq_ignore_ascii_case(b"DIGEST"))?;
            let (keys, digest) = st.digest();
            resp::simple(out, &format!("{keys}:{digest:016x}"));
        }
        b"LASTSAVE" => {
            arity(a, a.len() == 1)?;
            let t = &cx.metrics.persist.last_save_unix;
            resp::int(out, t.load(std::sync::atomic::Ordering::Relaxed) as i64);
        }
        b"COMMAND" => command_command(a, out)?,
        b"CONFIG" => config_command(a, cx, out)?,
        b"QUIT" => resp::simple(out, "OK"),
        _ => {
            return Err(format!(
                "ERR unknown command '{}'",
                String::from_utf8_lossy(&a[0][..a[0].len().min(64)])
            ))
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resp::{parse_reply, Reply};

    fn run(st: &Store, cmds: &[&[&str]]) -> Vec<Reply> {
        let m = Metrics::default();
        let repl = Replication::new(Default::default(), st, m.repl.clone());
        let pubsub = PubSub::new(1024);
        let mut session = pubsub.session();
        let mut cx = Ctx {
            store: st,
            metrics: &m,
            now: Instant::now(),
            persist: None,
            repl: &repl,
            journal: &Journal::new(),
            cluster: None,
            pubsub: &pubsub,
            session: &mut session,
            lua_time_limit: Duration::from_millis(5000),
            lua_maxmemory: 64 << 20,
        };
        let mut out = BytesMut::new();
        let mut t = Tally::default();
        let acl = crate::acl::Acl::new(Default::default()).unwrap();
        let mut state = ConnectionState::new(st, &acl);
        for c in cmds {
            let args: Vec<Bytes> = c
                .iter()
                .map(|s| Bytes::copy_from_slice(s.as_bytes()))
                .collect();
            execute(&args, &mut cx, &mut out, &mut t, &mut state);
        }
        let mut v = Vec::new();
        while let Some(r) = parse_reply(&mut out).unwrap() {
            v.push(r);
        }
        v
    }

    fn err(s: &str) -> Reply {
        Reply::Error(s.into())
    }

    #[test]
    fn dump_payload_roundtrips_all_types_and_rejects_foreign_data() {
        let mut zset = crate::zset::ZSet::new();
        zset.insert(2.5, Bytes::from_static(b"member"));
        let values = [
            Value::Str(Bytes::from_static(b"string")),
            Value::Hash(std::collections::HashMap::from([(
                Bytes::from_static(b"field"),
                Bytes::from_static(b"value"),
            )])),
            Value::Set(std::collections::HashSet::from([Bytes::from_static(
                b"member",
            )])),
            Value::List(std::collections::VecDeque::from(vec![
                Bytes::from_static(b"left"),
                Bytes::from_static(b"right"),
            ])),
            Value::ZSet(zset),
        ];
        for value in values {
            let expires_at = Some(1_700_000_000_000);
            let payload = dump_payload(&value, expires_at).unwrap();
            let decoded_expiry = if matches!(&value, Value::Str(_)) {
                None
            } else {
                expires_at
            };
            assert_eq!(decode_dump_payload(&payload), Ok((value, decoded_expiry)));
            let mut corrupt = payload.to_vec();
            corrupt[2] ^= 1;
            assert_eq!(
                decode_dump_payload(&corrupt),
                Err("ERR DUMP payload version or checksum are wrong".into())
            );
        }
        assert_eq!(
            decode_dump_payload(b"REDIS0009"),
            Err("ERR DUMP payload version or checksum are wrong".into())
        );
    }

    #[test]
    fn string_dump_uses_redis_74_rdb_format() {
        let value = Value::Str(Bytes::from_static(b"value"));
        let payload = dump_payload(&value, None).unwrap();
        assert_eq!(
            payload.as_ref(),
            &[
                0, 5, b'v', b'a', b'l', b'u', b'e', 12, 0, 0x4a, 0x80, 0xf5, 0xf8, 0x3b, 0x80,
                0x05, 0x27
            ]
        );
        assert_eq!(decode_dump_payload(&payload), Ok((value, None)));
    }

    #[test]
    fn large_stream_dump_fits_a_resp_bulk() {
        let payload_value = Bytes::from(vec![b'x'; (16 << 20) + 1]);
        let mut stream = crate::stream::Stream::default();
        let id = crate::stream::StreamId { ms: 1, seq: 0 };
        stream
            .add(
                id,
                vec![(Bytes::from_static(b"field"), payload_value)].into_boxed_slice(),
            )
            .unwrap();
        let value = Value::Stream(Box::new(stream));
        let payload = dump_payload(&value, None).unwrap();
        assert!(payload.len() > 16 << 20);
        assert_eq!(decode_dump_payload(&payload), Ok((value, None)));

        let mut frame = BytesMut::new();
        resp::encode_command(
            &mut frame,
            &[&b"RESTORE"[..], b"large-stream", b"0", payload.as_ref()],
        );
        let parsed = resp::parse_command(&mut frame, &resp::Limits::default())
            .unwrap()
            .unwrap();
        assert_eq!(parsed[3], payload);
    }

    #[test]
    fn restore_preserves_all_types_and_absolute_expiry() {
        let store = Store::new(4);
        let now = Instant::now();
        let expires_at = Some(clock().unix_ms(now + Duration::from_secs(60)));
        let mut zset = crate::zset::ZSet::new();
        zset.insert(1.5, Bytes::from_static(b"member"));
        let values = [
            Value::Str(Bytes::from_static(b"string")),
            Value::Hash(std::collections::HashMap::from([(
                Bytes::from_static(b"field"),
                Bytes::from_static(b"value"),
            )])),
            Value::Set(std::collections::HashSet::from([Bytes::from_static(
                b"member",
            )])),
            Value::List(std::collections::VecDeque::from(vec![
                Bytes::from_static(b"left"),
                Bytes::from_static(b"right"),
            ])),
            Value::ZSet(zset),
        ];
        for (index, value) in values.into_iter().enumerate() {
            let key = Bytes::from(format!("restore-type-{index}"));
            let payload = dump_payload(&value, expires_at).unwrap();
            let (decoded, decoded_expiry) = decode_dump_payload(&payload).unwrap();
            let restore_expiry = if matches!(&value, Value::Str(_)) {
                expires_at
            } else {
                decoded_expiry
            };
            store
                .restore_value(key.clone(), decoded, restore_expiry, false, now)
                .unwrap();
            assert_eq!(
                store.dump_value(&key, now).unwrap(),
                Some((value, expires_at))
            );
        }
    }

    #[test]
    fn restore_preserves_stream_metadata_pel_and_consumer_timestamps() {
        let store = Store::new(2);
        let key = Bytes::from_static(b"restored-stream");
        let id = crate::stream::StreamId { ms: 1, seq: 0 };
        let last_id = crate::stream::StreamId { ms: 2, seq: 0 };
        let mut stream = crate::stream::Stream::default();
        stream
            .add(
                id,
                vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v"))].into_boxed_slice(),
            )
            .unwrap();
        stream.last_id = last_id;
        stream.entries_added = 4;
        stream.max_deleted_id = id;
        let consumer_name = Bytes::from_static(b"worker");
        let mut group = crate::stream::Group {
            last_delivered: last_id,
            entries_read: Some(4),
            ..Default::default()
        };
        group.pel.insert(
            id,
            crate::stream::Pending {
                consumer: consumer_name.clone(),
                delivery_ms: 77,
                count: 3,
            },
        );
        group.consumers.insert(
            consumer_name,
            crate::stream::Consumer {
                seen_ms: 55,
                active_ms: 77,
                pel: std::collections::BTreeSet::from([id]),
            },
        );
        stream.groups.insert(Bytes::from_static(b"workers"), group);
        let value = Value::Stream(Box::new(stream));
        let payload = dump_payload(&value, None).unwrap();
        let (decoded, expires_at) = decode_dump_payload(&payload).unwrap();

        store
            .restore_value(key.clone(), decoded, expires_at, false, Instant::now())
            .unwrap();

        assert_eq!(
            store.dump_value(&key, Instant::now()).unwrap(),
            Some((value, None))
        );
    }

    #[test]
    fn restore_supports_binary_payload_replace_and_busykey_error() {
        let store = Store::new(4);
        let payload = dump_payload(&Value::Str(Bytes::from_static(b"restored")), None).unwrap();
        let metrics = Metrics::default();
        let repl = Replication::new(Default::default(), &store, metrics.repl.clone());
        let journal = Journal::new();
        let pubsub = PubSub::new(1024);
        let mut session = pubsub.session();
        let mut cx = Ctx {
            store: &store,
            metrics: &metrics,
            now: Instant::now(),
            persist: None,
            repl: &repl,
            journal: &journal,
            cluster: None,
            pubsub: &pubsub,
            session: &mut session,
            lua_time_limit: Duration::from_millis(5000),
            lua_maxmemory: 64 << 20,
        };
        let acl = crate::acl::Acl::new(Default::default()).unwrap();
        let mut state = ConnectionState::new(&store, &acl);
        let mut out = BytesMut::new();
        let mut tally = Tally::default();
        let args = [
            Bytes::from_static(b"RESTORE"),
            Bytes::from_static(b"restored-key"),
            Bytes::from_static(b"0"),
            payload.clone(),
        ];
        execute(&args, &mut cx, &mut out, &mut tally, &mut state);
        assert_eq!(parse_reply(&mut out).unwrap(), Some(Reply::ok()));
        assert_eq!(
            store.get(b"restored-key", Instant::now()).unwrap(),
            Bytes::from_static(b"restored")
        );
        execute(&args, &mut cx, &mut out, &mut tally, &mut state);
        assert_eq!(
            parse_reply(&mut out).unwrap(),
            Some(err("BUSYKEY Target key name already exists."))
        );
        let replace = [
            args[0].clone(),
            args[1].clone(),
            args[2].clone(),
            payload,
            Bytes::from_static(b"REPLACE"),
        ];
        execute(&replace, &mut cx, &mut out, &mut tally, &mut state);
        assert_eq!(parse_reply(&mut out).unwrap(), Some(Reply::ok()));
    }

    #[test]
    fn replies_match_redis() {
        let st = Store::new(4);
        let got = run(
            &st,
            &[
                &["ping"],
                &["PING", "hi"],
                &["SET", "k", "v"],
                &["get", "k"],
                &["GET", "nope"],
                &["SET", "k", "w", "NX"],
                &["SET", "k", "w", "XX", "GET"],
                &["SET", "k", "x", "NX", "XX"],
                &["SET", "k", "x", "EX", "0"],
                &["SET", "k", "x", "EX"],
                &["SET", "t", "x", "EX", "100"],
                &["TTL", "t"],
                &["PTTL", "k"],
                &["TTL", "missing"],
                &["INCR", "n"],
                &["INCRBY", "n", "41"],
                &["DECRBY", "n", "2"],
                &["INCR", "k"],
                &["INCRBY", "n", "x"],
                &["MSET", "a", "1", "b"],
                &["MSET", "a", "1", "b", "2"],
                &["MGET", "a", "zz", "b"],
                &["DEL", "a", "b", "zz"],
                &["EXISTS", "k", "k"],
                &["EXPIRE", "k", "-1"],
                &["EXISTS", "k"],
                &["GET"],
                &["NOPE", "x"],
            ],
        );
        let want = vec![
            Reply::Simple("PONG".into()),
            Reply::bulk("hi"),
            Reply::ok(),
            Reply::bulk("v"),
            Reply::Bulk(None),
            Reply::Bulk(None),
            Reply::bulk("v"),
            err("ERR syntax error"),
            err("ERR invalid expire time in 'set' command"),
            err("ERR syntax error"),
            Reply::ok(),
            Reply::Int(100),
            Reply::Int(-1),
            Reply::Int(-2),
            Reply::Int(1),
            Reply::Int(42),
            Reply::Int(40),
            err(NOT_INT),
            err(NOT_INT),
            err("ERR wrong number of arguments for 'mset' command"),
            Reply::ok(),
            Reply::Array(Some(vec![
                Reply::bulk("1"),
                Reply::Bulk(None),
                Reply::bulk("2"),
            ])),
            Reply::Int(2),
            Reply::Int(2),
            Reply::Int(1),
            Reply::Int(0),
            err("ERR wrong number of arguments for 'get' command"),
            err("ERR unknown command 'NOPE'"),
        ];
        assert_eq!(got.len(), want.len());
        for (i, (g, w)) in got.iter().zip(&want).enumerate() {
            assert_eq!(g, w, "reply #{i}");
        }
    }

    #[test]
    fn multi_queues_executes_and_aborts_on_queue_errors() {
        let st = Store::new(4);
        let got = run(
            &st,
            &[
                &["MULTI"],
                &["SET", "k", "v"],
                &["GET", "k"],
                &["EXEC"],
                &["MULTI"],
                &["SET", "x", "1"],
                &["NOPE"],
                &["EXEC"],
                &["GET", "k"],
            ],
        );
        assert_eq!(
            got,
            vec![
                Reply::ok(),
                Reply::Simple("QUEUED".into()),
                Reply::Simple("QUEUED".into()),
                Reply::Array(Some(vec![Reply::ok(), Reply::bulk("v")])),
                Reply::ok(),
                Reply::Simple("QUEUED".into()),
                err("ERR unknown command 'NOPE'"),
                err("EXECABORT Transaction discarded because of previous errors."),
                Reply::bulk("v"),
            ]
        );
        assert_eq!(st.get(b"x", Instant::now()), None);
    }

    #[test]
    fn exec_runtime_errors_do_not_rollback_other_commands() {
        let st = Store::new(4);
        let got = run(
            &st,
            &[
                &["SET", "n", "not-an-integer"],
                &["MULTI"],
                &["INCR", "n"],
                &["SET", "ok", "yes"],
                &["EXEC"],
            ],
        );
        assert_eq!(got[1], Reply::ok());
        assert_eq!(got[2], Reply::Simple("QUEUED".into()));
        assert_eq!(got[3], Reply::Simple("QUEUED".into()));
        assert_eq!(got[4], Reply::Array(Some(vec![err(NOT_INT), Reply::ok(),])));
        assert_eq!(
            st.get(b"ok", Instant::now()),
            Some(Bytes::from_static(b"yes"))
        );
    }

    #[test]
    fn watched_key_aborts_but_same_shard_unrelated_write_does_not() {
        let st = Store::new(8);
        let watched = Bytes::from_static(b"watched");
        st.set(
            watched.clone(),
            Bytes::from_static(b"old"),
            SetOpts::default(),
            Instant::now(),
        )
        .unwrap();
        let unrelated = (0..1000)
            .map(|i| Bytes::from(format!("other-{i}")))
            .find(|key| st.shard_of(key) == st.shard_of(&watched))
            .unwrap();
        let metrics = Metrics::default();
        let repl = Replication::new(Default::default(), &st, metrics.repl.clone());
        let pubsub = PubSub::new(1024);
        let mut session = pubsub.session();
        let mut cx = Ctx {
            store: &st,
            metrics: &metrics,
            now: Instant::now(),
            persist: None,
            repl: &repl,
            journal: &Journal::new(),
            cluster: None,
            pubsub: &pubsub,
            session: &mut session,
            lua_time_limit: Duration::from_millis(5000),
            lua_maxmemory: 64 << 20,
        };
        let acl = crate::acl::Acl::new(Default::default()).unwrap();
        let mut state = ConnectionState::new(&st, &acl);
        let mut out = BytesMut::new();
        let mut tally = Tally::default();
        for command in [["WATCH", "watched"], ["MULTI", ""], ["GET", "watched"]] {
            let args: Vec<_> = command
                .iter()
                .take_while(|part| !part.is_empty())
                .map(|part| Bytes::from((*part).to_string()))
                .collect();
            execute(&args, &mut cx, &mut out, &mut tally, &mut state);
        }
        st.set(
            unrelated,
            Bytes::from_static(b"x"),
            SetOpts::default(),
            Instant::now(),
        )
        .unwrap();
        execute(
            &[Bytes::from_static(b"EXEC")],
            &mut cx,
            &mut out,
            &mut tally,
            &mut state,
        );
        let mut replies = Vec::new();
        while let Some(reply) = parse_reply(&mut out).unwrap() {
            replies.push(reply);
        }
        assert_eq!(
            replies,
            vec![
                Reply::ok(),
                Reply::ok(),
                Reply::Simple("QUEUED".into()),
                Reply::Array(Some(vec![Reply::bulk("old")]))
            ]
        );

        let acl = crate::acl::Acl::new(Default::default()).unwrap();
        let mut state = ConnectionState::new(&st, &acl);
        let mut out = BytesMut::new();
        for command in [["WATCH", "watched"], ["MULTI", ""], ["GET", "watched"]] {
            let args: Vec<_> = command
                .iter()
                .take_while(|part| !part.is_empty())
                .map(|part| Bytes::from((*part).to_string()))
                .collect();
            execute(&args, &mut cx, &mut out, &mut tally, &mut state);
        }
        st.set(
            watched,
            Bytes::from_static(b"new"),
            SetOpts::default(),
            Instant::now(),
        )
        .unwrap();
        execute(
            &[Bytes::from_static(b"EXEC")],
            &mut cx,
            &mut out,
            &mut tally,
            &mut state,
        );
        let mut replies = Vec::new();
        while let Some(reply) = parse_reply(&mut out).unwrap() {
            replies.push(reply);
        }
        assert_eq!(replies.last(), Some(&Reply::Array(None)));
    }

    #[test]
    fn string_bitmap_and_hll_commands_execute_with_expected_key_semantics() {
        let store = Store::new(4);
        let replies = run(
            &store,
            &[
                &["APPEND", "string", "ab"],
                &["APPEND", "string", "c"],
                &["STRLEN", "string"],
                &["GETRANGE", "string", "-2", "-1"],
                &["SETBIT", "bitmap", "7", "1"],
                &["GETBIT", "bitmap", "7"],
                &["BITCOUNT", "bitmap"],
                &["PFADD", "hll", "one", "two", "three"],
                &["PFADD", "hll", "one", "two", "three"],
                &["PFDEBUG", "ENCODING", "hll"],
                &["PFCOUNT", "hll"],
                &["PFDEBUG", "TODENSE", "hll"],
                &["PFDEBUG", "ENCODING", "hll"],
                &["PFMERGE", "union", "hll", "missing"],
                &["PFCOUNT", "union", "hll"],
                &["SET", "ordinary", "value"],
                &["PFCOUNT", "ordinary"],
            ],
        );
        assert_eq!(
            &replies[..10],
            &[
                Reply::Int(2),
                Reply::Int(3),
                Reply::Int(3),
                Reply::bulk("bc"),
                Reply::Int(0),
                Reply::Int(1),
                Reply::Int(1),
                Reply::Int(1),
                Reply::Int(0),
                Reply::Simple("sparse".into()),
            ]
        );
        assert!(matches!(&replies[10], Reply::Int(_)));
        assert_eq!(replies[11], Reply::Int(1));
        assert_eq!(replies[12], Reply::Simple("dense".into()));
        assert_eq!(replies[13], Reply::ok());
        assert!(matches!(&replies[14], Reply::Int(_)));
        assert_eq!(replies[15], Reply::ok());
        assert_eq!(
            replies[16],
            err("WRONGTYPE Key is not a valid HyperLogLog string value.")
        );
        assert_eq!(
            crate::hll::encoding(&store.get(b"hll", Instant::now()).unwrap()).unwrap(),
            crate::hll::Encoding::Dense
        );
    }

    #[test]
    fn new_mutation_commands_are_rejected_on_replicas() {
        for command in [
            b"APPEND".as_slice(),
            b"SETRANGE",
            b"GETSET",
            b"GETDEL",
            b"GETEX",
            b"SETNX",
            b"SETEX",
            b"PSETEX",
            b"MSETNX",
            b"INCRBYFLOAT",
            b"SETBIT",
            b"BITOP",
            b"BITFIELD",
            b"PFADD",
            b"PFMERGE",
            b"PFDEBUG",
        ] {
            assert!(
                crate::acl::is_write_command(command),
                "{}",
                String::from_utf8_lossy(command)
            );
        }
        for command in [
            b"GETRANGE".as_slice(),
            b"GETBIT",
            b"BITCOUNT",
            b"BITPOS",
            b"BITFIELD_RO",
            b"PFCOUNT",
        ] {
            assert!(
                !crate::acl::is_write_command(command),
                "{}",
                String::from_utf8_lossy(command)
            );
        }
    }
}
