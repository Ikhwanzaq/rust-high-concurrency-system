//! Command dispatch: one function from parsed arguments to a reply.

use std::future::Future;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::cluster::{ClusterState, ClusterViewCache};
use crate::journal::{clock, Journal};
use crate::metrics::Metrics;
use crate::persist::Persistence;
use crate::replication::Replication;
use crate::resp;
use crate::store::{
    parse_i64, Cond, ListSide, SetOpts, Store, StoreError, Ttl, Txn, Value, ValueType, WatchToken,
};
use crate::zset::{format_score, parse_score, ScoreFormatter, ZAddOptions};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Continue,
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
}

/// Per-batch counters, published to [`Metrics`] by the connection.
#[derive(Default)]
pub struct Tally {
    pub commands: u64,
    pub errors: u64,
}

struct MultiQueue {
    commands: Vec<Vec<Bytes>>,
    dirty: bool,
    slot: Option<u16>,
}

pub struct ConnectionState<'a> {
    store: &'a Store,
    multi: Option<MultiQueue>,
    watches: Vec<WatchToken>,
    asking: bool,
    read_only: bool,
    cluster_view: ClusterViewCache,
}

impl<'a> ConnectionState<'a> {
    pub fn new(store: &'a Store) -> ConnectionState<'a> {
        ConnectionState {
            store,
            multi: None,
            watches: Vec::new(),
            asking: false,
            read_only: false,
            cluster_view: ClusterViewCache::default(),
        }
    }

    pub fn in_multi(&self) -> bool {
        self.multi.is_some()
    }

    fn clear_watches(&mut self) {
        for token in self.watches.drain(..) {
            self.store.unwatch(token);
        }
    }
}

impl Drop for ConnectionState<'_> {
    fn drop(&mut self) {
        self.clear_watches();
    }
}

const NOT_INT: &str = "ERR value is not an integer or out of range";

/// Executes one command and appends its reply to `out`.
pub fn execute(
    args: &[Bytes],
    cx: &Ctx<'_>,
    out: &mut BytesMut,
    tally: &mut Tally,
    state: &mut ConnectionState<'_>,
) -> Outcome {
    tally.commands += 1;
    if args.is_empty() {
        tally.errors += 1;
        resp::error(out, "ERR Protocol error: empty command");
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
                        tally.errors += 1;
                        resp::error(out, "CROSSSLOT Keys in request don't hash to the same slot");
                        return Outcome::Continue;
                    }
                    multi.slot = Some(slot);
                }
            }
            Err(error) => {
                if let Some(multi) = state.multi.as_mut() {
                    multi.dirty = true;
                }
                tally.errors += 1;
                resp::error(out, &error);
                return Outcome::Continue;
            }
        }
    }
    let _write_permit = if !state.in_multi() && name != b"MIGRATE" && !is_readonly_command(name) {
        let (keys, _) = command_keys(name, args);
        if !keys.is_empty() {
            match cx.store.try_write_permit(&keys) {
                Ok(permit) => Some(permit),
                Err(error) => {
                    tally.errors += 1;
                    resp::error(out, &store_err(error));
                    return Outcome::Continue;
                }
            }
        } else {
            None
        }
    } else {
        None
    };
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
            _ => match name {
                b"SET" | b"DEL" | b"UNLINK" | b"INCR" | b"DECR" | b"INCRBY" | b"DECRBY"
                | b"MSET" | b"HSET" | b"HSETNX" | b"HDEL" | b"HINCRBY" | b"HINCRBYFLOAT"
                | b"ZADD" | b"ZINCRBY" | b"ZREM" | b"ZPOPMIN" | b"ZPOPMAX" | b"BZPOPMIN"
                | b"BZPOPMAX" | b"ZREMRANGEBYSCORE" | b"ZREMRANGEBYRANK" | b"ZREMRANGEBYLEX"
                | b"EXPIRE" | b"PEXPIRE" | b"PERSIST" | b"FLUSHALL" | b"FLUSHDB" | b"LPUSH"
                | b"RPUSH" | b"LPUSHX" | b"RPUSHX" | b"LPOP" | b"RPOP" | b"LSET" | b"LTRIM"
                | b"LREM" | b"LMOVE" | b"BLPOP" | b"BRPOP" | b"BLMOVE"
                    if cx.repl.is_replica() =>
                {
                    Err("READONLY You can't write against a read only replica.".into())
                }
                b"GET" | b"MGET" | b"EXISTS" | b"TTL" | b"PTTL" | b"DBSIZE" | b"DEBUG"
                | b"TYPE" | b"HGET" | b"HMGET" | b"HLEN" | b"HEXISTS" | b"HGETALL" | b"HKEYS"
                | b"HVALS" | b"HSTRLEN" | b"LLEN" | b"LRANGE" | b"LINDEX" | b"ZCARD"
                | b"ZSCORE" | b"ZMSCORE" | b"ZRANK" | b"ZREVRANK" | b"ZCOUNT" | b"ZLEXCOUNT"
                | b"ZRANGE" | b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE" | b"ZRANGEBYLEX"
                | b"ZREVRANGEBYLEX" | b"ZREVRANGE"
                    if cx.repl.is_loading() =>
                {
                    Err("LOADING kvd is loading the dataset from its leader".into())
                }
                _ => dispatch(name, args, cx, out),
            },
        }
    })();
    if let Err(e) = r {
        tally.errors += 1;
        resp::error(out, &e);
    }
    if name == b"QUIT" && !state.in_multi() {
        Outcome::Close
    } else {
        Outcome::Continue
    }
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
        b"GET"
            | b"MGET"
            | b"EXISTS"
            | b"TTL"
            | b"PTTL"
            | b"TYPE"
            | b"HGET"
            | b"HMGET"
            | b"HLEN"
            | b"HEXISTS"
            | b"HGETALL"
            | b"HKEYS"
            | b"HVALS"
            | b"HSTRLEN"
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
            | b"DUMP"
            | b"WATCH"
    )
}

fn cluster_command(args: &[Bytes], cx: &Ctx<'_>, out: &mut BytesMut) -> R {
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
    args.first().is_some_and(|name| {
        name.eq_ignore_ascii_case(b"BLPOP")
            || name.eq_ignore_ascii_case(b"BRPOP")
            || name.eq_ignore_ascii_case(b"BLMOVE")
            || name.eq_ignore_ascii_case(b"BZPOPMIN")
            || name.eq_ignore_ascii_case(b"BZPOPMAX")
            || name.eq_ignore_ascii_case(b"MIGRATE")
    })
}

pub async fn execute_blocking(
    args: &[Bytes],
    cx: &Ctx<'_>,
    out: &mut BytesMut,
    tally: &mut Tally,
    state: &mut ConnectionState<'_>,
) {
    tally.commands += 1;
    let asking = std::mem::replace(&mut state.asking, false);
    let result = async {
        let name = args.first().ok_or("ERR Protocol error: empty command")?;
        let normalized = name.to_ascii_uppercase();
        if cx.cluster.is_some() {
            cluster_command_slot(&normalized, args, cx, state, asking, false, false)?;
        }
        if cx.repl.is_replica() {
            return Err("READONLY You can't write against a read only replica.".into());
        }
        if name.eq_ignore_ascii_case(b"MIGRATE") {
            execute_migrate(args, cx).await?;
            resp::simple(out, "OK");
        } else if name.eq_ignore_ascii_case(b"BZPOPMIN") || name.eq_ignore_ascii_case(b"BZPOPMAX") {
            arity(args, args.len() >= 3)?;
            let timeout = blocking_timeout(&args[args.len() - 1])?;
            let keys = args[1..args.len() - 1].to_vec();
            let future =
                cx.store
                    .blocking_zpop(keys, name.eq_ignore_ascii_case(b"BZPOPMIN"), timeout);
            match await_blocking(cx, &normalized, args, &mut state.cluster_view, future).await? {
                Some((key, member, score)) => {
                    resp::array_len(out, 3);
                    resp::bulk(out, &key);
                    resp::bulk(out, &member);
                    resp::bulk(out, format_score(score).as_bytes());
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
            let future = cx.store.blocking_pop(keys, side, timeout);
            match await_blocking(cx, &normalized, args, &mut state.cluster_view, future).await? {
                Some((key, value)) => {
                    resp::array_len(out, 2);
                    resp::bulk(out, &key);
                    resp::bulk(out, &value);
                }
                None => resp::null_array(out),
            }
        } else {
            arity(args, args.len() == 6)?;
            let timeout = blocking_timeout(&args[5])?;
            let future = cx.store.blocking_move(
                args[1].clone(),
                args[2].clone(),
                list_side(&args[3])?,
                list_side(&args[4])?,
                timeout,
            );
            match await_blocking(cx, &normalized, args, &mut state.cluster_view, future).await? {
                Some(value) => resp::bulk(out, &value),
                None => resp::null(out),
            }
        }
        Ok::<(), String>(())
    }
    .await;
    if let Err(error) = result {
        tally.errors += 1;
        resp::error(out, &error);
    }
}

async fn await_blocking<T, F>(
    cx: &Ctx<'_>,
    name: &[u8],
    args: &[Bytes],
    cache: &mut ClusterViewCache,
    future: F,
) -> Result<T, String>
where
    F: Future<Output = Result<T, StoreError>>,
{
    let Some(cluster) = cx.cluster else {
        return future.await.map_err(store_err);
    };
    let mut revision = cluster.subscribe();
    tokio::pin!(future);
    loop {
        tokio::select! {
            result = &mut future => return result.map_err(store_err),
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
    let mut keys = Vec::new();
    let mut index = 6;
    while index < args.len() {
        if args[index].eq_ignore_ascii_case(b"COPY") && !copy {
            copy = true;
            index += 1;
        } else if args[index].eq_ignore_ascii_case(b"REPLACE") && !replace {
            replace = true;
            index += 1;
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

    let pooled_stream = cx.repl.migrate_connection(host, port, wait).await?;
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
                        for (_, token, _) in transfers {
                            if let Some(token) = token {
                                cx.store.unwatch(token);
                            }
                        }
                        return Err(error);
                    }
                };
                transfers.push((key, token, Some(payload)));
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
        .map(|(key, _, payload)| (key.clone(), payload.clone()))
        .collect();
    if let Err(error) =
        migrate_send(&mut stream, &initial, cx.cluster.is_some(), replace, wait).await
    {
        cx.repl
            .discard_migrate_connection(host, port, &pooled_stream);
        for (_, token, _) in transfers {
            if let Some(token) = token {
                cx.store.unwatch(token);
            }
        }
        return Err(error);
    }
    if copy {
        return Ok(());
    }

    for (key, mut token, _) in transfers {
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
                let payload = match cx.store.dump_value(&key, cx.now).map_err(store_err)? {
                    Some((value, expires_at)) => Some(dump_payload(&value, expires_at)?),
                    None => None,
                };
                if let Err(error) = migrate_send(
                    &mut stream,
                    &[(key.clone(), payload)],
                    cx.cluster.is_some(),
                    true,
                    remaining,
                )
                .await
                {
                    cx.repl
                        .discard_migrate_connection(host, port, &pooled_stream);
                    return Err(error);
                }
                let _ = fence.delete(cx.now);
                completed = true;
                break;
            }
            token = cx.store.watch(&key);
            let payload = match cx.store.dump_value(&key, cx.now).map_err(store_err)? {
                Some((value, expires_at)) => match dump_payload(&value, expires_at) {
                    Ok(payload) => Some(payload),
                    Err(error) => {
                        cx.store.unwatch(token);
                        return Err(error);
                    }
                },
                None => None,
            };
            if let Err(error) = migrate_send(
                &mut stream,
                &[(key.clone(), payload)],
                cx.cluster.is_some(),
                true,
                wait,
            )
            .await
            {
                cx.repl
                    .discard_migrate_connection(host, port, &pooled_stream);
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

async fn migrate_send(
    stream: &mut TcpStream,
    transfers: &[(Bytes, Option<Bytes>)],
    cluster: bool,
    replace: bool,
    wait: Duration,
) -> R {
    let mut request = BytesMut::new();
    for (key, payload) in transfers {
        if cluster {
            resp::encode_command(&mut request, &[b"ASKING"]);
        }
        match payload {
            Some(payload) => {
                if replace {
                    resp::encode_command(
                        &mut request,
                        &[
                            &b"RESTORE"[..],
                            key.as_ref(),
                            &b"0"[..],
                            payload.as_ref(),
                            &b"REPLACE"[..],
                        ],
                    );
                } else {
                    resp::encode_command(
                        &mut request,
                        &[&b"RESTORE"[..], key.as_ref(), &b"0"[..], payload.as_ref()],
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
    for (_, payload) in transfers {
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

fn store_err(e: StoreError) -> String {
    match e {
        StoreError::NotInteger => NOT_INT.into(),
        StoreError::Overflow => "ERR increment or decrement would overflow".into(),
        StoreError::Oom => "OOM command not allowed when used memory > 'maxmemory'.".into(),
        StoreError::BusyKey => "BUSYKEY Target key name already exists.".into(),
        StoreError::WrongType => {
            "WRONGTYPE Operation against a key holding the wrong kind of value".into()
        }
        StoreError::NoSuchKey => "ERR no such key".into(),
        StoreError::IndexOutOfRange => "ERR index out of range".into(),
        StoreError::Migrating => "TRYAGAIN key is being migrated".into(),
        StoreError::HashNotInteger => "ERR hash value is not an integer".into(),
        StoreError::HashNotFloat => "ERR hash value is not a valid float".into(),
        StoreError::HashFloatNonFinite => "ERR increment would produce NaN or Infinity".into(),
        StoreError::ZsetNan => "ERR resulting score is not a number (NaN)".into(),
    }
}

fn dump_payload(value: &Value, expires_at: Option<u64>) -> Result<Bytes, String> {
    let mut out = BytesMut::new();
    out.extend_from_slice(&[1]);
    out.extend_from_slice(&[match value {
        Value::Str(_) => 0,
        Value::Hash(_) => 1,
        Value::List(_) => 2,
        Value::ZSet(_) => 3,
    }]);
    match expires_at {
        Some(expires_at) => {
            out.extend_from_slice(&[1]);
            out.extend_from_slice(&expires_at.to_be_bytes());
        }
        None => out.extend_from_slice(&[0]),
    }
    match value {
        Value::Str(value) => {
            dump_write_bytes(&mut out, value)?;
        }
        Value::Hash(fields) => {
            dump_write_count(&mut out, fields.len())?;
            let mut fields: Vec<_> = fields.iter().collect();
            fields.sort_unstable_by_key(|(field, _)| (*field).clone());
            for (field, value) in fields {
                dump_write_bytes(&mut out, field)?;
                dump_write_bytes(&mut out, value)?;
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
    }
    let checksum = dump_checksum(&out);
    out.extend_from_slice(&checksum.to_be_bytes());
    Ok(out.freeze())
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
        _ => return Err(INVALID.into()),
    };
    if reader.pos != reader.bytes.len() {
        return Err(INVALID.into());
    }
    Ok((value, expires_at))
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
    let mut i = 3;
    let syntax = || "ERR syntax error".to_string();
    while i < a.len() {
        let mut option = a[i].to_vec();
        option.make_ascii_uppercase();
        match &option[..] {
            b"NX" if opts.cond == Cond::Always => opts.cond = Cond::Nx,
            b"XX" if opts.cond == Cond::Always => opts.cond = Cond::Xx,
            b"GET" => get = true,
            b"KEEPTTL" if opts.expires_at.is_none() => opts.keep_ttl = true,
            b"EX" | b"PX" if opts.expires_at.is_none() && !opts.keep_ttl => {
                let value = a.get(i + 1).ok_or_else(syntax)?;
                opts.expires_at = Some(deadline(now, int_arg(value)?, option[0] == b'P', "set")?);
                i += 1;
            }
            _ => return Err(syntax()),
        }
        i += 1;
    }
    Ok((opts, get))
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
                | b"FLUSHALL"
                | b"FLUSHDB"
        )
    {
        return Err("READONLY You can't write against a read only replica.".into());
    }
    if matches!(
        name,
        b"SUBSCRIBE"
            | b"PSUBSCRIBE"
            | b"UNSUBSCRIBE"
            | b"PUNSUBSCRIBE"
            | b"PUBLISH"
            | b"PUBSUB"
            | b"SAVE"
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
    if is_zset_command(name) {
        return validate_zset_command(name, a);
    }
    match name {
        b"PING" => arity(a, a.len() <= 2),
        b"ECHO" => arity(a, a.len() == 2),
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
        b"SET" => parse_set_options(a, cx.now).map(|_| ()),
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
        b"INFO" => arity(a, a.len() <= 2),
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
        b"SET" | b"GET" | b"INCR" | b"DECR" | b"INCRBY" | b"DECRBY" | b"EXPIRE" | b"PEXPIRE"
        | b"PERSIST" | b"TTL" | b"PTTL" | b"TYPE" | b"HSET" | b"HSETNX" | b"HGET" | b"HMGET"
        | b"HDEL" | b"HLEN" | b"HEXISTS" | b"HGETALL" | b"HKEYS" | b"HVALS" | b"HSTRLEN"
        | b"HINCRBY" | b"HINCRBYFLOAT" | b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" | b"LPOP"
        | b"RPOP" | b"LLEN" | b"LRANGE" | b"LINDEX" | b"LSET" | b"LTRIM" | b"LREM" | b"ZADD"
        | b"ZINCRBY" | b"ZREM" | b"ZCARD" | b"ZSCORE" | b"ZMSCORE" | b"ZRANK" | b"ZREVRANK"
        | b"ZCOUNT" | b"ZLEXCOUNT" | b"ZRANGE" | b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE"
        | b"ZRANGEBYLEX" | b"ZREVRANGEBYLEX" | b"ZREVRANGE" | b"ZPOPMIN" | b"ZPOPMAX"
        | b"ZREMRANGEBYSCORE" | b"ZREMRANGEBYRANK" | b"ZREMRANGEBYLEX" | b"DUMP" | b"RESTORE" => {
            (a.get(1).cloned().into_iter().collect(), false)
        }
        b"LMOVE" | b"BLMOVE" => {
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
        b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET" => (a[1..].to_vec(), false),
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
        b"MSET" => (
            a[1..].chunks(2).map(|pair| pair[0].clone()).collect(),
            false,
        ),
        b"DBSIZE" | b"INFO" | b"DEBUG" | b"FLUSHALL" | b"FLUSHDB" => (Vec::new(), true),
        _ => (Vec::new(), false),
    }
}

fn exec_transaction(
    cx: &Ctx<'_>,
    out: &mut BytesMut,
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

    let mut ready = Vec::new();
    resp::array_len(out, multi.commands.len());
    for args in &multi.commands {
        let name = args[0].to_vec().to_ascii_uppercase();
        match &name[..] {
            b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" => ready.push(args[1].clone()),
            b"ZADD" | b"ZINCRBY" => ready.push(args[1].clone()),
            b"LMOVE" | b"BLMOVE" => ready.push(args[2].clone()),
            _ => {}
        }
        let mut reply = BytesMut::new();
        if let Err(error) = execute_txn_command(&name, args, cx, &mut txn, &mut reply) {
            tally.errors += 1;
            resp::error(&mut reply, &error);
        }
        out.extend_from_slice(&reply);
    }
    txn.unwatch(&state.watches);
    state.watches.clear();
    drop(txn);
    for key in ready {
        cx.store.serve_blocked(&key);
    }
    Ok(())
}

fn emit_zset_values(out: &mut BytesMut, values: Vec<(Bytes, f64)>, with_scores: bool) {
    resp::array_len(out, values.len() * if with_scores { 2 } else { 1 });
    let mut formatter = with_scores.then(ScoreFormatter::new);
    for (member, score) in values {
        resp::bulk(out, &member);
        if let Some(formatter) = &mut formatter {
            resp::bulk(out, formatter.format(score));
        }
    }
}

fn execute_zset_command(
    name: &[u8],
    args: &[Bytes],
    txn: &mut Txn<'_>,
    now: Instant,
    out: &mut BytesMut,
) -> R {
    match name {
        b"ZADD" => {
            let (options, pairs) = parse_zadd_args(args)?;
            let result = txn
                .zadd(args[1].clone(), &pairs, options, now)
                .map_err(store_err)?;
            if options.incr {
                match result.incremented {
                    Some(score) => resp::bulk(out, format_score(score).as_bytes()),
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
            resp::bulk(
                out,
                format_score(
                    result
                        .incremented
                        .ok_or_else(|| "ERR resulting score is not a number (NaN)".to_string())?,
                )
                .as_bytes(),
            );
        }
        b"ZREM" => {
            arity(args, args.len() >= 3)?;
            resp::int(out, txn.zrem(&args[1], &args[2..], now).map_err(store_err)?);
        }
        b"ZCARD" => {
            arity(args, args.len() == 2)?;
            resp::int(out, txn.zcard(&args[1], now).map_err(store_err)? as i64);
        }
        b"ZSCORE" => {
            arity(args, args.len() == 3)?;
            match txn.zscore(&args[1], &args[2], now).map_err(store_err)? {
                Some(score) => resp::bulk(out, format_score(score).as_bytes()),
                None => resp::null(out),
            }
        }
        b"ZMSCORE" => {
            arity(args, args.len() >= 3)?;
            resp::array_len(out, args.len() - 2);
            for member in &args[2..] {
                match txn.zscore(&args[1], member, now).map_err(store_err)? {
                    Some(score) => resp::bulk(out, format_score(score).as_bytes()),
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
                    resp::bulk(out, format_score(score).as_bytes());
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
            resp::array_len(out, values.len());
            let mut formatter = ScoreFormatter::new();
            for (member, score) in values {
                resp::array_len(out, 2);
                resp::bulk(out, &member);
                resp::bulk(out, formatter.format(score));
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
                    resp::array_len(out, 3);
                    resp::bulk(out, key);
                    resp::bulk(out, &member);
                    resp::bulk(out, format_score(score).as_bytes());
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
            resp::int(out, txn.zrem(&args[1], &members, now).map_err(store_err)?);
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
            resp::int(out, txn.zrem(&args[1], &members, now).map_err(store_err)?);
        }
        b"ZREMRANGEBYLEX" => {
            arity(args, args.len() == 4)?;
            let min = zset_lex_bound(&args[2])?;
            let max = zset_lex_bound(&args[3])?;
            let values = txn
                .zrange_lex(&args[1], min, max, false, 0, None, now)
                .map_err(store_err)?;
            let members: Vec<_> = values.into_iter().map(|(member, _)| member).collect();
            resp::int(out, txn.zrem(&args[1], &members, now).map_err(store_err)?);
        }
        _ => return Err("ERR command is not supported in MULTI".into()),
    }
    Ok(())
}

fn execute_txn_command(
    name: &[u8],
    a: &[Bytes],
    cx: &Ctx<'_>,
    txn: &mut Txn<'_>,
    out: &mut BytesMut,
) -> R {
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
                | b"EXISTS"
                | b"TTL"
                | b"PTTL"
                | b"DBSIZE"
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
        )
    {
        return Err("LOADING kvd is loading the dataset from its leader".into());
    }
    if is_zset_command(name) {
        return execute_zset_command(name, a, txn, now, out);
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
        b"GET" => match txn.get_checked(&a[1], now).map_err(store_err)? {
            Some(value) => resp::bulk(out, &value),
            None => resp::null(out),
        },
        b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" => {
            arity(a, a.len() >= 3)?;
            let side = if name == b"LPUSH" || name == b"LPUSHX" {
                ListSide::Left
            } else {
                ListSide::Right
            };
            let only_existing = name == b"LPUSHX" || name == b"RPUSHX";
            let len = txn
                .list_push(a[1].clone(), a[2..].to_vec(), side, only_existing, now)
                .map_err(store_err)?
                .unwrap_or(0);
            resp::int(out, len as i64);
        }
        b"LPOP" | b"RPOP" => {
            arity(a, a.len() == 2 || a.len() == 3)?;
            let count = if a.len() == 3 { list_count(&a[2])? } else { 1 };
            let side = if name == b"LPOP" {
                ListSide::Left
            } else {
                ListSide::Right
            };
            match txn.list_pop(&a[1], count, side, now).map_err(store_err)? {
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
            resp::simple(out, "OK");
        }
        b"LTRIM" => {
            arity(a, a.len() == 4)?;
            txn.list_trim(&a[1], int_arg(&a[2])?, int_arg(&a[3])?, now)
                .map_err(store_err)?;
            resp::simple(out, "OK");
        }
        b"LREM" => {
            arity(a, a.len() == 4)?;
            resp::int(
                out,
                txn.list_rem(&a[1], int_arg(&a[2])?, &a[3], now)
                    .map_err(store_err)? as i64,
            );
        }
        b"LMOVE" | b"BLMOVE" => {
            arity(a, a.len() == if name == b"LMOVE" { 5 } else { 6 })?;
            let value = txn
                .list_move(&a[1], &a[2], list_side(&a[3])?, list_side(&a[4])?, now)
                .map_err(store_err)?;
            if name == b"BLMOVE" {
                validate_block_timeout(&a[5])?;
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
                Some(ValueType::List) => "list",
                Some(ValueType::ZSet) => "zset",
            };
            resp::simple(out, kind);
        }
        b"SET" => {
            let (opts, get) = parse_set_options(a, now)?;
            let (ok, old) = txn
                .set(a[1].clone(), a[2].clone(), opts, now)
                .map_err(store_err)?;
            match (get, ok, old) {
                (true, _, Some(value)) => resp::bulk(out, &value),
                (true, _, None) | (false, false, _) => resp::null(out),
                (false, true, _) => resp::simple(out, "OK"),
            }
        }
        b"DEL" | b"UNLINK" => resp::int(out, txn.del(&a[1..], now)),
        b"EXISTS" => resp::int(out, txn.exists(&a[1..], now)),
        b"INCR" | b"DECR" => {
            let delta = if name == b"INCR" { 1 } else { -1 };
            resp::int(out, txn.incr_by(&a[1], delta, now).map_err(store_err)?);
        }
        b"INCRBY" | b"DECRBY" => {
            let mut delta = int_arg(&a[2])?;
            if name == b"DECRBY" {
                delta = delta
                    .checked_neg()
                    .ok_or_else(|| store_err(StoreError::Overflow))?;
            }
            resp::int(out, txn.incr_by(&a[1], delta, now).map_err(store_err)?);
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
            txn.mset(
                a[1..]
                    .chunks(2)
                    .map(|pair| (pair[0].clone(), pair[1].clone()))
                    .collect(),
                now,
            )
            .map_err(store_err)?;
            resp::simple(out, "OK");
        }
        b"HSET" => {
            let fields = a[2..]
                .chunks(2)
                .map(|pair| (pair[0].clone(), pair[1].clone()))
                .collect();
            resp::int(out, txn.hset(a[1].clone(), fields, now).map_err(store_err)?);
        }
        b"HSETNX" => resp::int(
            out,
            txn.hsetnx(a[1].clone(), a[2].clone(), a[3].clone(), now)
                .map_err(store_err)? as i64,
        ),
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
        b"HDEL" => resp::int(out, txn.hdel(&a[1], &a[2..], now).map_err(store_err)?),
        b"HLEN" => resp::int(out, txn.hlen(&a[1], now).map_err(store_err)? as i64),
        b"HEXISTS" => resp::int(
            out,
            txn.hexists(&a[1], &a[2], now).map_err(store_err)? as i64,
        ),
        b"HGETALL" | b"HKEYS" | b"HVALS" => {
            let fields = txn.hgetall(&a[1], now).map_err(store_err)?;
            match name {
                b"HGETALL" => {
                    resp::array_len(out, fields.len() * 2);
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
        b"HINCRBY" => resp::int(
            out,
            txn.hincrby(a[1].clone(), a[2].clone(), int_arg(&a[3])?, now)
                .map_err(store_err)?,
        ),
        b"HINCRBYFLOAT" => {
            let value = txn
                .hincrbyfloat(a[1].clone(), a[2].clone(), float_arg(&a[3])?, now)
                .map_err(store_err)?;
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
            resp::int(out, txn.expire_at(&a[1], at, now) as i64);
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
        b"PERSIST" => resp::int(out, txn.persist(&a[1], now) as i64),
        b"DBSIZE" => resp::int(out, txn.len() as i64),
        b"FLUSHALL" | b"FLUSHDB" => {
            txn.flush();
            resp::simple(out, "OK");
        }
        b"SELECT" => resp::simple(out, "OK"),
        b"INFO" => {
            let mut info = format!(
                "# Server\r\ncluster_enabled:{}\r\nrhcs_version:{}\r\nshards:{}\r\n# Memory\r\nused_memory:{}\r\nmaxmemory:{}\r\nmaxmemory_policy:{}\r\nevicted_keys:{}\r\n# Keyspace\r\nkeys:{}\r\nexpired_keys:{}\r\n",
                u8::from(cx.cluster.is_some()),
                env!("CARGO_PKG_VERSION"),
                st.shard_count(),
                txn.used_memory(),
                st.maxmemory(),
                st.eviction_policy(),
                st.evicted_total(),
                txn.len(),
                st.expired_total()
            );
            info.push_str(&format!(
                "# Clients\r\nblocked_clients:{}\r\n",
                st.blocked_clients()
            ));
            if let Some(persist) = cx.persist {
                let config = persist.config();
                info.push_str(&format!(
                    "# Persistence\r\naof_enabled:{}\r\nappendfsync:{}\r\ndir:{}\r\n",
                    u8::from(config.appendonly),
                    config.fsync.as_str(),
                    config.dir.display()
                ));
            }
            info.push_str(&cx.repl.info(cx.journal.offset()));
            info.push_str("# Metrics\r\n");
            for line in cx
                .metrics
                .render_with_keyspace(st, txn.len(), txn.used_memory())
                .lines()
                .filter(|line| !line.starts_with('#'))
            {
                info.push_str(&line.replacen(' ', ":", 1));
                info.push_str("\r\n");
            }
            resp::bulk(out, info.as_bytes());
        }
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
        b"COMMAND" | b"CONFIG" => resp::array_len(out, 0),
        _ => return Err("ERR command is not supported in MULTI".into()),
    }
    Ok(())
}

fn dispatch(name: &[u8], a: &[Bytes], cx: &Ctx<'_>, out: &mut BytesMut) -> R {
    let st = cx.store;
    let now = cx.now;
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
        let result = execute_zset_command(name, a, &mut txn, now, out);
        drop(txn);
        if result.is_ok() && matches!(name, b"ZADD" | b"ZINCRBY") && a.len() > 1 {
            st.serve_blocked(&a[1]);
        }
        return result;
    }
    match name {
        b"PING" => {
            arity(a, a.len() <= 2)?;
            match a.get(1) {
                Some(m) => resp::bulk(out, m),
                None => resp::simple(out, "PONG"),
            }
        }
        b"ECHO" => {
            arity(a, a.len() == 2)?;
            resp::bulk(out, &a[1]);
        }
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
                Some(ValueType::List) => "list",
                Some(ValueType::ZSet) => "zset",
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
            st.restore_value(a[1].clone(), value, expires_at, replace, now)
                .map_err(store_err)?;
            resp::simple(out, "OK");
        }
        b"SET" => {
            let (opts, get) = parse_set_options(a, now)?;
            let (ok, old) = st
                .set(a[1].clone(), a[2].clone(), opts, now)
                .map_err(store_err)?;
            match (get, ok, old) {
                (true, _, Some(v)) => resp::bulk(out, &v),
                (true, _, None) | (false, false, _) => resp::null(out),
                (false, true, _) => resp::simple(out, "OK"),
            }
        }
        b"DEL" | b"UNLINK" => {
            arity(a, a.len() >= 2)?;
            resp::int(out, st.del(&a[1..], now));
        }
        b"EXISTS" => {
            arity(a, a.len() >= 2)?;
            resp::int(out, st.exists(&a[1..], now));
        }
        b"INCR" | b"DECR" => {
            arity(a, a.len() == 2)?;
            let d = if name == b"INCR" { 1 } else { -1 };
            resp::int(out, st.incr_by(&a[1], d, now).map_err(store_err)?);
        }
        b"INCRBY" | b"DECRBY" => {
            arity(a, a.len() == 3)?;
            let mut d = int_arg(&a[2])?;
            if name == b"DECRBY" {
                d = d
                    .checked_neg()
                    .ok_or_else(|| store_err(StoreError::Overflow))?;
            }
            resp::int(out, st.incr_by(&a[1], d, now).map_err(store_err)?);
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
            st.mset(
                a[1..]
                    .chunks(2)
                    .map(|p| (p[0].clone(), p[1].clone()))
                    .collect(),
                now,
            )
            .map_err(store_err)?;
            resp::simple(out, "OK");
        }
        b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" => {
            arity(a, a.len() >= 3)?;
            let side = if name == b"LPUSH" || name == b"LPUSHX" {
                ListSide::Left
            } else {
                ListSide::Right
            };
            let only_existing = name == b"LPUSHX" || name == b"RPUSHX";
            let len = st
                .list_push(a[1].clone(), a[2..].to_vec(), side, only_existing, now)
                .map_err(store_err)?
                .unwrap_or(0);
            resp::int(out, len as i64);
        }
        b"LPOP" | b"RPOP" => {
            arity(a, a.len() == 2 || a.len() == 3)?;
            let count = if a.len() == 3 { list_count(&a[2])? } else { 1 };
            let side = if name == b"LPOP" {
                ListSide::Left
            } else {
                ListSide::Right
            };
            match st.list_pop(&a[1], count, side, now).map_err(store_err)? {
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
            resp::simple(out, "OK");
        }
        b"LTRIM" => {
            arity(a, a.len() == 4)?;
            st.list_trim(&a[1], int_arg(&a[2])?, int_arg(&a[3])?, now)
                .map_err(store_err)?;
            resp::simple(out, "OK");
        }
        b"LREM" => {
            arity(a, a.len() == 4)?;
            resp::int(
                out,
                st.list_rem(&a[1], int_arg(&a[2])?, &a[3], now)
                    .map_err(store_err)? as i64,
            );
        }
        b"LMOVE" | b"BLMOVE" => {
            arity(a, a.len() == if name == b"LMOVE" { 5 } else { 6 })?;
            if name == b"BLMOVE" {
                validate_block_timeout(&a[5])?;
            }
            match st
                .list_move(
                    a[1].clone(),
                    a[2].clone(),
                    list_side(&a[3])?,
                    list_side(&a[4])?,
                    now,
                )
                .map_err(store_err)?
            {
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
                    resp::array_len(out, 2);
                    resp::bulk(out, key);
                    resp::bulk(out, &value);
                }
                None => resp::null_array(out),
            }
        }
        b"HSET" => {
            arity(a, a.len() >= 4 && a.len() % 2 == 0)?;
            let fields = a[2..]
                .chunks(2)
                .map(|pair| (pair[0].clone(), pair[1].clone()))
                .collect();
            resp::int(out, st.hset(a[1].clone(), fields, now).map_err(store_err)?);
        }
        b"HSETNX" => {
            arity(a, a.len() == 4)?;
            resp::int(
                out,
                st.hsetnx(a[1].clone(), a[2].clone(), a[3].clone(), now)
                    .map_err(store_err)? as i64,
            );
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
            resp::int(out, st.hdel(&a[1], &a[2..], now).map_err(store_err)?);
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
                    resp::array_len(out, fields.len() * 2);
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
            resp::int(
                out,
                st.hincrby(a[1].clone(), a[2].clone(), int_arg(&a[3])?, now)
                    .map_err(store_err)?,
            );
        }
        b"HINCRBYFLOAT" => {
            arity(a, a.len() == 4)?;
            let value = st
                .hincrbyfloat(a[1].clone(), a[2].clone(), float_arg(&a[3])?, now)
                .map_err(store_err)?;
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
            resp::int(out, st.expire_at(&a[1], at, now) as i64);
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
            resp::int(out, st.persist(&a[1], now) as i64);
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
        b"INFO" => {
            let mut s = format!(
                "# Server\r\ncluster_enabled:{}\r\nrhcs_version:{}\r\nshards:{}\r\n# Memory\r\nused_memory:{}\r\nmaxmemory:{}\r\nmaxmemory_policy:{}\r\nevicted_keys:{}\r\n# Keyspace\r\nkeys:{}\r\nexpired_keys:{}\r\n",
                u8::from(cx.cluster.is_some()),
                env!("CARGO_PKG_VERSION"),
                st.shard_count(),
                st.used_memory(),
                st.maxmemory(),
                st.eviction_policy(),
                st.evicted_total(),
                st.len(),
                st.expired_total()
            );
            s.push_str(&format!(
                "# Clients\r\nblocked_clients:{}\r\n",
                st.blocked_clients()
            ));
            if let Some(p) = cx.persist {
                let c = p.config();
                s.push_str(&format!(
                    "# Persistence\r\naof_enabled:{}\r\nappendfsync:{}\r\ndir:{}\r\n",
                    u8::from(c.appendonly),
                    c.fsync.as_str(),
                    c.dir.display()
                ));
            }
            s.push_str(&cx.repl.info(cx.journal.offset()));
            s.push_str("# Metrics\r\n");
            for l in cx
                .metrics
                .render(st)
                .lines()
                .filter(|l| !l.starts_with('#'))
            {
                s.push_str(&l.replacen(' ', ":", 1));
                s.push_str("\r\n");
            }
            resp::bulk(out, s.as_bytes());
        }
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
        b"COMMAND" | b"CONFIG" => resp::array_len(out, 0),
        b"CLIENT" => resp::simple(out, "OK"),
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
        let cx = Ctx {
            store: st,
            metrics: &m,
            now: Instant::now(),
            persist: None,
            repl: &repl,
            journal: &Journal::new(),
            cluster: None,
        };
        let mut out = BytesMut::new();
        let mut t = Tally::default();
        let mut state = ConnectionState::new(st);
        for c in cmds {
            let args: Vec<Bytes> = c
                .iter()
                .map(|s| Bytes::copy_from_slice(s.as_bytes()))
                .collect();
            execute(&args, &cx, &mut out, &mut t, &mut state);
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
            Value::List(std::collections::VecDeque::from(vec![
                Bytes::from_static(b"left"),
                Bytes::from_static(b"right"),
            ])),
            Value::ZSet(zset),
        ];
        for value in values {
            let expires_at = Some(1_700_000_000_000);
            let payload = dump_payload(&value, expires_at).unwrap();
            assert_eq!(decode_dump_payload(&payload), Ok((value, expires_at)));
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
            store
                .restore_value(key.clone(), decoded, decoded_expiry, false, now)
                .unwrap();
            assert_eq!(
                store.dump_value(&key, now).unwrap(),
                Some((value, expires_at))
            );
        }
    }

    #[test]
    fn restore_supports_binary_payload_replace_and_busykey_error() {
        let store = Store::new(4);
        let payload = dump_payload(&Value::Str(Bytes::from_static(b"restored")), None).unwrap();
        let metrics = Metrics::default();
        let repl = Replication::new(Default::default(), &store, metrics.repl.clone());
        let journal = Journal::new();
        let cx = Ctx {
            store: &store,
            metrics: &metrics,
            now: Instant::now(),
            persist: None,
            repl: &repl,
            journal: &journal,
            cluster: None,
        };
        let mut state = ConnectionState::new(&store);
        let mut out = BytesMut::new();
        let mut tally = Tally::default();
        let args = [
            Bytes::from_static(b"RESTORE"),
            Bytes::from_static(b"restored-key"),
            Bytes::from_static(b"0"),
            payload.clone(),
        ];
        execute(&args, &cx, &mut out, &mut tally, &mut state);
        assert_eq!(parse_reply(&mut out).unwrap(), Some(Reply::ok()));
        assert_eq!(
            store.get(b"restored-key", Instant::now()).unwrap(),
            Bytes::from_static(b"restored")
        );
        execute(&args, &cx, &mut out, &mut tally, &mut state);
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
        execute(&replace, &cx, &mut out, &mut tally, &mut state);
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
        let cx = Ctx {
            store: &st,
            metrics: &metrics,
            now: Instant::now(),
            persist: None,
            repl: &repl,
            journal: &Journal::new(),
            cluster: None,
        };
        let mut state = ConnectionState::new(&st);
        let mut out = BytesMut::new();
        let mut tally = Tally::default();
        for command in [["WATCH", "watched"], ["MULTI", ""], ["GET", "watched"]] {
            let args: Vec<_> = command
                .iter()
                .take_while(|part| !part.is_empty())
                .map(|part| Bytes::from((*part).to_string()))
                .collect();
            execute(&args, &cx, &mut out, &mut tally, &mut state);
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
            &cx,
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

        let mut state = ConnectionState::new(&st);
        let mut out = BytesMut::new();
        for command in [["WATCH", "watched"], ["MULTI", ""], ["GET", "watched"]] {
            let args: Vec<_> = command
                .iter()
                .take_while(|part| !part.is_empty())
                .map(|part| Bytes::from((*part).to_string()))
                .collect();
            execute(&args, &cx, &mut out, &mut tally, &mut state);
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
            &cx,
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
}
