//! Effect journal: the ordered stream of keyspace changes.
//!
//! The store appends one record per applied change while it still holds the
//! shard lock(s) of the keys involved, so the journal order is the order in
//! which the changes became visible, and a multi-key command is one record.
//! Records are *effects*, not usually the client's command: `INCR` is
//! journalled as the resulting `SET`, a relative TTL as an absolute
//! `PXAT`/`PEXPIREAT` in Unix milliseconds, and an expiry as a `DEL`.
//! `PFADD` retains its original command because max-register updates are
//! idempotent. Replaying records never depends on the clock or on evaluating a
//! condition.
//!
//! Effects are encoded as RESP commands that real Redis also understands
//! (`SET k v [PXAT ms]`, `MSET`, `DEL`, `PEXPIREAT`, `PERSIST`, `FLUSHALL`).
//!
//! Snapshot replay uses generation-local record offsets and per-shard
//! watermarks captured under each shard lock. This is required for destructive
//! effects such as list pops, which are not safe to replay over data already
//! included in a snapshot.

use std::cell::Cell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use parking_lot::{Condvar, Mutex};
use tokio::sync::watch;

use crate::resp;
use crate::stream::StreamId;

/// Maps the store's monotonic deadlines to wall-clock milliseconds and back.
/// Anchored once per process, so later wall-clock jumps do not move deadlines.
pub struct Clock {
    instant: Instant,
    unix_ms: u64,
}

pub fn clock() -> &'static Clock {
    static CLOCK: OnceLock<Clock> = OnceLock::new();
    CLOCK.get_or_init(|| Clock {
        instant: Instant::now(),
        unix_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64),
    })
}

impl Clock {
    /// Never returns 0, which snapshots use for "no deadline".
    pub fn unix_ms(&self, at: Instant) -> u64 {
        let ms = match at.checked_duration_since(self.instant) {
            Some(d) => self.unix_ms.saturating_add(d.as_millis() as u64),
            None => self
                .unix_ms
                .saturating_sub((self.instant - at).as_millis() as u64),
        };
        ms.max(1)
    }

    /// A deadline too far in the past to represent becomes "already due".
    pub fn instant(&self, unix_ms: u64) -> Instant {
        if unix_ms >= self.unix_ms {
            let d = Duration::from_millis(unix_ms - self.unix_ms);
            self.instant
                .checked_add(d)
                .unwrap_or(self.instant + Duration::from_secs(100 * 365 * 86400))
        } else {
            self.instant
                .checked_sub(Duration::from_millis(self.unix_ms - unix_ms))
                .unwrap_or(self.instant)
        }
    }

    pub fn now_unix_ms(&self) -> u64 {
        self.unix_ms(Instant::now())
    }
}

/// Stores PFADD's common single-element argument without a heap allocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PfAddElements {
    Empty,
    One(Bytes),
    Many(Vec<Bytes>),
}

impl PfAddElements {
    pub fn from_slice(elements: &[Bytes]) -> Self {
        match elements {
            [] => Self::Empty,
            [element] => Self::One(element.clone()),
            _ => Self::Many(elements.to_vec()),
        }
    }

    pub fn as_slice(&self) -> &[Bytes] {
        match self {
            Self::Empty => &[],
            Self::One(element) => std::slice::from_ref(element),
            Self::Many(elements) => elements,
        }
    }

    fn len(&self) -> usize {
        self.as_slice().len()
    }
}

/// One decoded journal record. Deadlines are Unix milliseconds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    Set {
        key: Bytes,
        val: Bytes,
        exp: Option<u64>,
    },
    SetKeepTtl {
        key: Bytes,
        val: Bytes,
    },
    SetRange {
        key: Bytes,
        offset: usize,
        data: Bytes,
    },
    PfAdd {
        key: Bytes,
        elements: PfAddElements,
    },
    MSet(Vec<(Bytes, Bytes)>),
    HSet {
        key: Bytes,
        fields: Vec<(Bytes, Bytes)>,
    },
    HDel {
        key: Bytes,
        fields: Vec<Bytes>,
    },
    SAdd {
        key: Bytes,
        members: Vec<Bytes>,
    },
    SRem {
        key: Bytes,
        members: Vec<Bytes>,
    },
    ZAdd {
        key: Bytes,
        entries: Vec<(Bytes, Bytes)>,
    },
    ZRem {
        key: Bytes,
        members: Vec<Bytes>,
    },
    ListPush {
        key: Bytes,
        values: Vec<Bytes>,
        left: bool,
    },
    ListInsert {
        key: Bytes,
        before: bool,
        pivot: Bytes,
        value: Bytes,
    },
    ListPop {
        key: Bytes,
        count: usize,
        left: bool,
    },
    ListSet {
        key: Bytes,
        index: i64,
        value: Bytes,
    },
    ListTrim {
        key: Bytes,
        start: i64,
        stop: i64,
    },
    ListRem {
        key: Bytes,
        count: i64,
        value: Bytes,
    },
    XAdd {
        key: Bytes,
        id: StreamId,
        fields: Vec<(Bytes, Bytes)>,
    },
    XDel {
        key: Bytes,
        ids: Vec<StreamId>,
    },
    XGroupCreate {
        key: Bytes,
        group: Bytes,
        id: StreamId,
        entries_read: Option<u64>,
        mkstream: bool,
    },
    XGroupSetId {
        key: Bytes,
        group: Bytes,
        id: StreamId,
        entries_read: Option<u64>,
    },
    XGroupDestroy {
        key: Bytes,
        group: Bytes,
    },
    XConsumerCreate {
        key: Bytes,
        group: Bytes,
        consumer: Bytes,
        now_ms: u64,
    },
    XConsumerDel {
        key: Bytes,
        group: Bytes,
        consumer: Bytes,
    },
    XDeliver {
        key: Bytes,
        group: Bytes,
        consumer: Bytes,
        now_ms: u64,
        last_delivered: StreamId,
        entries_read: Option<u64>,
        ids: Vec<StreamId>,
    },
    XAck {
        key: Bytes,
        group: Bytes,
        ids: Vec<StreamId>,
    },
    XClaimSet {
        key: Bytes,
        group: Bytes,
        consumer: Bytes,
        delivery_ms: u64,
        ids: Vec<(StreamId, u64)>,
    },
    XStreamMeta {
        key: Bytes,
        last_id: StreamId,
        entries_added: u64,
        max_deleted_id: StreamId,
    },
    XConsumerState {
        key: Bytes,
        group: Bytes,
        consumer: Bytes,
        seen_ms: u64,
        active_ms: u64,
    },
    Del(Vec<Bytes>),
    ExpireAt(Bytes, u64),
    Persist(Bytes),
    Flush,
    FlushShards(Vec<usize>),
    Txn(Vec<Effect>),
}

impl Effect {
    fn arg_count(&self) -> usize {
        match self {
            Effect::Set { exp: None, .. } => 3,
            Effect::Set { exp: Some(_), .. } => 5,
            Effect::SetKeepTtl { .. } => 4,
            Effect::SetRange { .. } => 4,
            Effect::PfAdd { elements, .. } => 2 + elements.len(),
            Effect::MSet(pairs) => 1 + 2 * pairs.len(),
            Effect::HSet { fields, .. } => 2 + 2 * fields.len(),
            Effect::HDel { fields, .. } => 2 + fields.len(),
            Effect::SAdd { members, .. } | Effect::SRem { members, .. } => 2 + members.len(),
            Effect::ZAdd { entries, .. } => 2 + 2 * entries.len(),
            Effect::ZRem { members, .. } => 2 + members.len(),
            Effect::ListPush { values, .. } => 2 + values.len(),
            Effect::ListInsert { .. } => 5,
            Effect::ListPop { .. } => 3,
            Effect::ListSet { .. } | Effect::ListTrim { .. } | Effect::ListRem { .. } => 4,
            Effect::XAdd { fields, .. } => 3 + fields.len() * 2,
            Effect::XDel { ids, .. } => 2 + ids.len(),
            Effect::XAck { ids, .. } => 3 + ids.len(),
            Effect::XGroupCreate { .. } => 6,
            Effect::XGroupSetId { .. } => 5,
            Effect::XGroupDestroy { .. } => 3,
            Effect::XConsumerCreate { .. } => 5,
            Effect::XConsumerDel { .. } => 4,
            Effect::XDeliver { ids, .. } => 7 + ids.len(),
            Effect::XClaimSet { ids, .. } => 5 + ids.len() * 2,
            Effect::XStreamMeta { .. } => 5,
            Effect::XConsumerState { .. } => 6,
            Effect::Del(keys) => 1 + keys.len(),
            Effect::ExpireAt(_, _) => 3,
            Effect::Persist(_) => 2,
            Effect::Flush => 1,
            Effect::FlushShards(_) => unreachable!("internal replay effect"),
            Effect::Txn(_) => unreachable!("nested transaction effect"),
        }
    }

    fn encode_args(&self, out: &mut BytesMut) {
        match self {
            Effect::Set { key, val, exp } => {
                resp::bulk(out, b"SET");
                resp::bulk(out, key);
                resp::bulk(out, val);
                if let Some(exp) = exp {
                    resp::bulk(out, b"PXAT");
                    let mut b = itoa::Buffer::new();
                    resp::bulk(out, b.format(*exp).as_bytes());
                }
            }
            Effect::SetKeepTtl { key, val } => {
                resp::bulk(out, b"SET");
                resp::bulk(out, key);
                resp::bulk(out, val);
                resp::bulk(out, b"KEEPTTL");
            }
            Effect::SetRange { key, offset, data } => {
                resp::bulk(out, b"SETRANGE");
                resp::bulk(out, key);
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*offset).as_bytes());
                resp::bulk(out, data);
            }
            Effect::PfAdd { key, elements } => {
                resp::bulk(out, b"PFADD");
                resp::bulk(out, key);
                for element in elements.as_slice() {
                    resp::bulk(out, element);
                }
            }
            Effect::MSet(pairs) => {
                resp::bulk(out, b"MSET");
                for (key, val) in pairs {
                    resp::bulk(out, key);
                    resp::bulk(out, val);
                }
            }
            Effect::HSet { key, fields } => {
                resp::bulk(out, b"HSET");
                resp::bulk(out, key);
                for (field, val) in fields {
                    resp::bulk(out, field);
                    resp::bulk(out, val);
                }
            }
            Effect::HDel { key, fields } => {
                resp::bulk(out, b"HDEL");
                resp::bulk(out, key);
                for field in fields {
                    resp::bulk(out, field);
                }
            }
            Effect::SAdd { key, members } | Effect::SRem { key, members } => {
                resp::bulk(
                    out,
                    if matches!(self, Effect::SAdd { .. }) {
                        b"SADD"
                    } else {
                        b"SREM"
                    },
                );
                resp::bulk(out, key);
                for member in members {
                    resp::bulk(out, member);
                }
            }
            Effect::ZAdd { key, entries } => {
                resp::bulk(out, b"ZADD");
                resp::bulk(out, key);
                for (score, member) in entries {
                    resp::bulk(out, score);
                    resp::bulk(out, member);
                }
            }
            Effect::ZRem { key, members } => {
                resp::bulk(out, b"ZREM");
                resp::bulk(out, key);
                for member in members {
                    resp::bulk(out, member);
                }
            }
            Effect::ListPush { key, values, left } => {
                resp::bulk(out, if *left { b"LPUSH" } else { b"RPUSH" });
                resp::bulk(out, key);
                for value in values {
                    resp::bulk(out, value);
                }
            }
            Effect::ListInsert {
                key,
                before,
                pivot,
                value,
            } => {
                resp::bulk(out, b"LINSERT");
                resp::bulk(out, key);
                resp::bulk(out, if *before { b"BEFORE" } else { b"AFTER" });
                resp::bulk(out, pivot);
                resp::bulk(out, value);
            }
            Effect::ListPop { key, count, left } => {
                resp::bulk(out, if *left { b"LPOP" } else { b"RPOP" });
                resp::bulk(out, key);
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*count).as_bytes());
            }
            Effect::ListSet { key, index, value } => {
                resp::bulk(out, b"LSET");
                resp::bulk(out, key);
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*index).as_bytes());
                resp::bulk(out, value);
            }
            Effect::ListTrim { key, start, stop } => {
                resp::bulk(out, b"LTRIM");
                resp::bulk(out, key);
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*start).as_bytes());
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*stop).as_bytes());
            }
            Effect::ListRem { key, count, value } => {
                resp::bulk(out, b"LREM");
                resp::bulk(out, key);
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*count).as_bytes());
                resp::bulk(out, value);
            }
            Effect::XAdd { key, id, fields } => {
                resp::bulk(out, b"XADD");
                resp::bulk(out, key);
                let id = format!("{}-{}", id.ms, id.seq);
                resp::bulk(out, id.as_bytes());
                for (field, value) in fields {
                    resp::bulk(out, field);
                    resp::bulk(out, value);
                }
            }
            Effect::XDel { key, ids } | Effect::XAck { key, group: _, ids } => {
                resp::bulk(
                    out,
                    if matches!(self, Effect::XDel { .. }) {
                        b"XDEL"
                    } else {
                        b"XACK"
                    },
                );
                resp::bulk(out, key);
                if let Effect::XAck { group, .. } = self {
                    resp::bulk(out, group);
                }
                for id in ids {
                    let id = format!("{}-{}", id.ms, id.seq);
                    resp::bulk(out, id.as_bytes());
                }
            }
            Effect::XGroupCreate {
                key,
                group,
                id,
                entries_read,
                mkstream,
            } => {
                resp::bulk(out, b"XGROUPCREATE");
                resp::bulk(out, key);
                resp::bulk(out, group);
                let id = format!("{}-{}", id.ms, id.seq);
                resp::bulk(out, id.as_bytes());
                resp::bulk(
                    out,
                    entries_read
                        .map_or_else(|| "-1".into(), |n| n.to_string())
                        .as_bytes(),
                );
                resp::bulk(out, if *mkstream { b"1" } else { b"0" });
            }
            Effect::XGroupSetId {
                key,
                group,
                id,
                entries_read,
            } => {
                resp::bulk(out, b"XGROUPSETID");
                resp::bulk(out, key);
                resp::bulk(out, group);
                let id = format!("{}-{}", id.ms, id.seq);
                resp::bulk(out, id.as_bytes());
                resp::bulk(
                    out,
                    entries_read
                        .map_or_else(|| "-1".into(), |n| n.to_string())
                        .as_bytes(),
                );
            }
            Effect::XGroupDestroy { key, group } => {
                resp::bulk(out, b"XGROUPDESTROY");
                resp::bulk(out, key);
                resp::bulk(out, group);
            }
            Effect::XConsumerCreate {
                key,
                group,
                consumer,
                now_ms,
            } => {
                resp::bulk(out, b"XCONSUMERCREATE");
                resp::bulk(out, key);
                resp::bulk(out, group);
                resp::bulk(out, consumer);
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*now_ms).as_bytes());
            }
            Effect::XConsumerDel {
                key,
                group,
                consumer,
            } => {
                resp::bulk(out, b"XCONSUMERDEL");
                resp::bulk(out, key);
                resp::bulk(out, group);
                resp::bulk(out, consumer);
            }
            Effect::XDeliver {
                key,
                group,
                consumer,
                now_ms,
                last_delivered,
                entries_read,
                ids,
            } => {
                resp::bulk(out, b"XDELIVER");
                resp::bulk(out, key);
                resp::bulk(out, group);
                resp::bulk(out, consumer);
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*now_ms).as_bytes());
                let last_delivered = format!("{}-{}", last_delivered.ms, last_delivered.seq);
                resp::bulk(out, last_delivered.as_bytes());
                resp::bulk(
                    out,
                    entries_read
                        .map_or_else(|| "-1".into(), |n| n.to_string())
                        .as_bytes(),
                );
                for id in ids {
                    let id = format!("{}-{}", id.ms, id.seq);
                    resp::bulk(out, id.as_bytes());
                }
            }
            Effect::XClaimSet {
                key,
                group,
                consumer,
                delivery_ms,
                ids,
            } => {
                resp::bulk(out, b"XCLAIMSET");
                resp::bulk(out, key);
                resp::bulk(out, group);
                resp::bulk(out, consumer);
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*delivery_ms).as_bytes());
                for (id, count) in ids {
                    let id = format!("{}-{}", id.ms, id.seq);
                    resp::bulk(out, id.as_bytes());
                    let mut b = itoa::Buffer::new();
                    resp::bulk(out, b.format(*count).as_bytes());
                }
            }
            Effect::XStreamMeta {
                key,
                last_id,
                entries_added,
                max_deleted_id,
            } => {
                resp::bulk(out, b"XSTREAMMETA");
                resp::bulk(out, key);
                let last_id = format!("{}-{}", last_id.ms, last_id.seq);
                resp::bulk(out, last_id.as_bytes());
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*entries_added).as_bytes());
                let max_deleted_id = format!("{}-{}", max_deleted_id.ms, max_deleted_id.seq);
                resp::bulk(out, max_deleted_id.as_bytes());
            }
            Effect::XConsumerState {
                key,
                group,
                consumer,
                seen_ms,
                active_ms,
            } => {
                resp::bulk(out, b"XCONSUMERSTATE");
                resp::bulk(out, key);
                resp::bulk(out, group);
                resp::bulk(out, consumer);
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*seen_ms).as_bytes());
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*active_ms).as_bytes());
            }
            Effect::Del(keys) => {
                resp::bulk(out, b"DEL");
                for key in keys {
                    resp::bulk(out, key);
                }
            }
            Effect::ExpireAt(key, at) => {
                resp::bulk(out, b"PEXPIREAT");
                resp::bulk(out, key);
                let mut b = itoa::Buffer::new();
                resp::bulk(out, b.format(*at).as_bytes());
            }
            Effect::Persist(key) => {
                resp::bulk(out, b"PERSIST");
                resp::bulk(out, key);
            }
            Effect::Flush => resp::bulk(out, b"FLUSHALL"),
            Effect::FlushShards(_) => unreachable!("internal replay effect"),
            Effect::Txn(_) => unreachable!("nested transaction effect"),
        }
    }

    /// Decodes a record written by [`Journal`]. Strict on purpose: anything
    /// else in an AOF or a replication stream is corruption, not input.
    pub fn parse(a: &[Bytes]) -> Option<Effect> {
        let ms = |b: &Bytes| std::str::from_utf8(b).ok()?.parse::<u64>().ok();
        let signed = |b: &Bytes| std::str::from_utf8(b).ok()?.parse::<i64>().ok();
        let entries_read = |b: &Bytes| match &b[..] {
            b"-1" => Some(None),
            _ => Some(Some(ms(b)?)),
        };
        Some(match (&a.first()?[..], a.len()) {
            (b"SET", 3) => Effect::Set {
                key: a[1].clone(),
                val: a[2].clone(),
                exp: None,
            },
            (b"SET", 5) if &a[3][..] == b"PXAT" => Effect::Set {
                key: a[1].clone(),
                val: a[2].clone(),
                exp: Some(ms(&a[4])?),
            },
            (b"SET", 4) if &a[3][..] == b"KEEPTTL" => Effect::SetKeepTtl {
                key: a[1].clone(),
                val: a[2].clone(),
            },
            (b"SETRANGE", 4) => {
                let offset = std::str::from_utf8(&a[2]).ok()?.parse::<usize>().ok()?;
                if a[3].is_empty()
                    || offset
                        .checked_add(a[3].len())
                        .map_or(true, |end| end > 512 << 20)
                {
                    return None;
                }
                Effect::SetRange {
                    key: a[1].clone(),
                    offset,
                    data: a[3].clone(),
                }
            }
            (b"PFADD", n) if n >= 2 => Effect::PfAdd {
                key: a[1].clone(),
                elements: PfAddElements::from_slice(&a[2..]),
            },
            (b"MSET", n) if n >= 3 && n % 2 == 1 => Effect::MSet(
                a[1..]
                    .chunks(2)
                    .map(|p| (p[0].clone(), p[1].clone()))
                    .collect(),
            ),
            (b"HSET", n) if n >= 4 && n % 2 == 0 => Effect::HSet {
                key: a[1].clone(),
                fields: a[2..]
                    .chunks(2)
                    .map(|p| (p[0].clone(), p[1].clone()))
                    .collect(),
            },
            (b"HDEL", n) if n >= 3 => Effect::HDel {
                key: a[1].clone(),
                fields: a[2..].to_vec(),
            },
            (b"SADD", n) if n >= 3 => Effect::SAdd {
                key: a[1].clone(),
                members: a[2..].to_vec(),
            },
            (b"SREM", n) if n >= 3 => Effect::SRem {
                key: a[1].clone(),
                members: a[2..].to_vec(),
            },
            (b"ZADD", n) if n >= 4 && n % 2 == 0 => {
                let mut entries = Vec::with_capacity((n - 2) / 2);
                for pair in a[2..].chunks(2) {
                    crate::zset::parse_score(&pair[0])?;
                    entries.push((pair[0].clone(), pair[1].clone()));
                }
                Effect::ZAdd {
                    key: a[1].clone(),
                    entries,
                }
            }
            (b"ZREM", n) if n >= 3 => Effect::ZRem {
                key: a[1].clone(),
                members: a[2..].to_vec(),
            },
            (b"LPUSH" | b"RPUSH", n) if n >= 3 => Effect::ListPush {
                key: a[1].clone(),
                values: a[2..].to_vec(),
                left: &a[0][..] == b"LPUSH",
            },
            (b"LINSERT", 5)
                if a[2].eq_ignore_ascii_case(b"BEFORE") || a[2].eq_ignore_ascii_case(b"AFTER") =>
            {
                Effect::ListInsert {
                    key: a[1].clone(),
                    before: a[2].eq_ignore_ascii_case(b"BEFORE"),
                    pivot: a[3].clone(),
                    value: a[4].clone(),
                }
            }
            (b"LPOP" | b"RPOP", 3) => Effect::ListPop {
                key: a[1].clone(),
                count: usize::try_from(signed(&a[2])?)
                    .ok()
                    .filter(|count| *count > 0)?,
                left: &a[0][..] == b"LPOP",
            },
            (b"LSET", 4) => Effect::ListSet {
                key: a[1].clone(),
                index: signed(&a[2])?,
                value: a[3].clone(),
            },
            (b"LTRIM", 4) => Effect::ListTrim {
                key: a[1].clone(),
                start: signed(&a[2])?,
                stop: signed(&a[3])?,
            },
            (b"LREM", 4) => Effect::ListRem {
                key: a[1].clone(),
                count: signed(&a[2])?,
                value: a[3].clone(),
            },
            (b"XADD", n) if n >= 5 && n % 2 == 1 => Effect::XAdd {
                key: a[1].clone(),
                id: StreamId::parse(&a[2])?,
                fields: a[3..]
                    .chunks(2)
                    .map(|pair| (pair[0].clone(), pair[1].clone()))
                    .collect(),
            },
            (b"XDEL", n) if n >= 3 => Effect::XDel {
                key: a[1].clone(),
                ids: a[2..]
                    .iter()
                    .map(|id| StreamId::parse(id))
                    .collect::<Option<Vec<_>>>()?,
            },
            (b"XGROUPCREATE", 6) if &a[5][..] == b"0" || &a[5][..] == b"1" => {
                Effect::XGroupCreate {
                    key: a[1].clone(),
                    group: a[2].clone(),
                    id: StreamId::parse(&a[3])?,
                    entries_read: entries_read(&a[4])?,
                    mkstream: &a[5][..] == b"1",
                }
            }
            (b"XGROUPSETID", 5) => Effect::XGroupSetId {
                key: a[1].clone(),
                group: a[2].clone(),
                id: StreamId::parse(&a[3])?,
                entries_read: entries_read(&a[4])?,
            },
            (b"XGROUPDESTROY", 3) => Effect::XGroupDestroy {
                key: a[1].clone(),
                group: a[2].clone(),
            },
            (b"XCONSUMERCREATE", 5) => Effect::XConsumerCreate {
                key: a[1].clone(),
                group: a[2].clone(),
                consumer: a[3].clone(),
                now_ms: ms(&a[4])?,
            },
            (b"XCONSUMERDEL", 4) => Effect::XConsumerDel {
                key: a[1].clone(),
                group: a[2].clone(),
                consumer: a[3].clone(),
            },
            (b"XDELIVER", n) if n >= 7 => Effect::XDeliver {
                key: a[1].clone(),
                group: a[2].clone(),
                consumer: a[3].clone(),
                now_ms: ms(&a[4])?,
                last_delivered: StreamId::parse(&a[5])?,
                entries_read: entries_read(&a[6])?,
                ids: a[7..]
                    .iter()
                    .map(|id| StreamId::parse(id))
                    .collect::<Option<Vec<_>>>()?,
            },
            (b"XACK", n) if n >= 4 => Effect::XAck {
                key: a[1].clone(),
                group: a[2].clone(),
                ids: a[3..]
                    .iter()
                    .map(|id| StreamId::parse(id))
                    .collect::<Option<Vec<_>>>()?,
            },
            (b"XCLAIMSET", n) if n >= 7 && n % 2 == 1 => Effect::XClaimSet {
                key: a[1].clone(),
                group: a[2].clone(),
                consumer: a[3].clone(),
                delivery_ms: ms(&a[4])?,
                ids: a[5..]
                    .chunks(2)
                    .map(|pair| Some((StreamId::parse(&pair[0])?, ms(&pair[1])?)))
                    .collect::<Option<Vec<_>>>()?,
            },
            (b"XSTREAMMETA", 5) => Effect::XStreamMeta {
                key: a[1].clone(),
                last_id: StreamId::parse(&a[2])?,
                entries_added: ms(&a[3])?,
                max_deleted_id: StreamId::parse(&a[4])?,
            },
            (b"XCONSUMERSTATE", 6) => Effect::XConsumerState {
                key: a[1].clone(),
                group: a[2].clone(),
                consumer: a[3].clone(),
                seen_ms: ms(&a[4])?,
                active_ms: ms(&a[5])?,
            },
            (b"DEL", n) if n >= 2 => Effect::Del(a[1..].to_vec()),
            (b"PEXPIREAT", 3) => Effect::ExpireAt(a[1].clone(), ms(&a[2])?),
            (b"PERSIST", 2) => Effect::Persist(a[1].clone()),
            (b"FLUSHALL", 1) => Effect::Flush,
            (b"__TXN", n) if n >= 2 => {
                let count = usize::try_from(ms(&a[1])?).ok()?;
                if count > a.len() {
                    return None;
                }
                let mut effects = Vec::with_capacity(count);
                let mut pos = 2usize;
                for _ in 0..count {
                    let argc = usize::try_from(ms(a.get(pos)?)?).ok()?;
                    if argc == 0 {
                        return None;
                    }
                    let end = pos.checked_add(1)?.checked_add(argc)?;
                    let effect = Effect::parse(a.get(pos + 1..end)?)?;
                    if matches!(effect, Effect::Txn(_)) {
                        return None;
                    }
                    effects.push(effect);
                    pos = end;
                }
                if pos != a.len() {
                    return None;
                }
                Effect::Txn(effects)
            }
            _ => return None,
        })
    }
}

thread_local! {
    /// End offset of the last record this thread appended; see [`take_mark`].
    static MARK: Cell<u64> = const { Cell::new(0) };
}

/// Returns the journal offset just past the last record appended by this
/// thread since the previous call, if any. A connection executes a batch
/// without yielding, so this is "the offset my batch must wait for".
pub fn take_mark() -> Option<u64> {
    let m = MARK.replace(0);
    (m != 0).then_some(m)
}

#[derive(Default)]
struct Inner {
    /// Bytes appended since the journal was created.
    offset: u64,
    /// Bytes appended to the current AOF generation.
    aof_position: u64,
    scratch: BytesMut,
    /// Records not yet taken by the AOF writer; `None` while there is no AOF.
    aof: Option<BytesMut>,
    /// Set by [`Journal::interrupt`]: the writer must not sleep.
    interrupted: bool,
    /// The most recent records, kept for replicas; `None` until the first
    /// replica connects.
    backlog: Option<Backlog>,
}

/// A bounded window over the end of the journal: bytes
/// `[start, start + buf.len())` in journal offsets.
struct Backlog {
    buf: VecDeque<u8>,
    start: u64,
    cap: usize,
}

/// The requested offset is no longer (or not yet) in the backlog.
#[derive(Debug, PartialEq, Eq)]
pub struct Lagged;

pub struct Journal {
    /// False until something consumes the journal, so an in-memory server
    /// pays one relaxed load per write and nothing else.
    active: AtomicBool,
    inner: Mutex<Inner>,
    wake: Condvar,
    /// Bumped by [`Journal::kick`] once a backlog exists; replica feeders
    /// wait on it.
    tick: watch::Sender<()>,
    has_backlog: AtomicBool,
    #[cfg(test)]
    append_hook: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

impl Default for Journal {
    fn default() -> Journal {
        Journal {
            active: AtomicBool::new(false),
            inner: Mutex::default(),
            wake: Condvar::new(),
            tick: watch::channel(()).0,
            has_backlog: AtomicBool::new(false),
            #[cfg(test)]
            append_hook: Mutex::new(None),
        }
    }
}

impl Journal {
    pub fn new() -> Journal {
        Journal::default()
    }

    #[cfg(test)]
    pub(crate) fn set_append_hook(&self, hook: Option<Box<dyn Fn() + Send + Sync>>) {
        *self.append_hook.lock() = hook;
    }

    /// Starts keeping the last `cap` bytes of records for replicas. A no-op
    /// if a backlog already exists.
    pub fn enable_backlog(&self, cap: usize) {
        let mut g = self.inner.lock();
        if g.backlog.is_none() {
            g.backlog = Some(Backlog {
                buf: VecDeque::new(),
                start: g.offset,
                cap: cap.max(1),
            });
        }
        self.has_backlog.store(true, Relaxed);
        self.active.store(true, Relaxed);
    }

    /// Whether a replica that has everything before `offset` can continue
    /// from the backlog.
    pub fn backlog_has(&self, offset: u64) -> bool {
        let g = self.inner.lock();
        g.backlog
            .as_ref()
            .is_some_and(|b| b.start <= offset && offset <= g.offset)
    }

    /// Copies up to `max` bytes of records starting at `from`; empty when
    /// `from` is the current end.
    pub fn read_backlog(&self, from: u64, max: usize) -> Result<Bytes, Lagged> {
        let g = self.inner.lock();
        let b = g.backlog.as_ref().ok_or(Lagged)?;
        if from < b.start || from > g.offset {
            return Err(Lagged);
        }
        let skip = (from - b.start) as usize;
        let n = (b.buf.len() - skip).min(max);
        let mut out = BytesMut::with_capacity(n);
        let (a, z) = b.buf.as_slices();
        if skip < a.len() {
            let take = (a.len() - skip).min(n);
            out.extend_from_slice(&a[skip..skip + take]);
            out.extend_from_slice(&z[..n - take]);
        } else {
            let skip = skip - a.len();
            out.extend_from_slice(&z[skip..skip + n]);
        }
        Ok(out.freeze())
    }

    /// Resolves after the next [`Journal::kick`].
    pub fn subscribe(&self) -> watch::Receiver<()> {
        self.tick.subscribe()
    }

    pub fn is_active(&self) -> bool {
        self.active.load(Relaxed)
    }

    pub fn offset(&self) -> u64 {
        self.inner.lock().offset
    }

    /// Current byte position in the active AOF generation.
    pub fn position(&self) -> u64 {
        self.inner.lock().aof_position
    }

    pub fn set_aof_position(&self, position: u64) {
        let mut inner = self.inner.lock();
        debug_assert!(inner.aof.as_ref().map_or(true, BytesMut::is_empty));
        inner.aof_position = position;
    }

    /// Starts buffering records for the AOF writer.
    pub fn enable_aof(&self) {
        self.inner.lock().aof.get_or_insert_with(BytesMut::new);
        self.active.store(true, Relaxed);
    }

    /// Bytes buffered for the AOF writer.
    pub fn aof_pending(&self) -> usize {
        self.inner.lock().aof.as_ref().map_or(0, |b| b.len())
    }

    /// Takes everything buffered for the AOF together with the offset it
    /// reaches. Waits up to `wait` if nothing is buffered.
    pub fn take_aof(&self, wait: Duration) -> (BytesMut, u64) {
        let mut g = self.inner.lock();
        let idle = g.aof.as_ref().map_or(true, |b| b.is_empty());
        if idle && !g.interrupted && !wait.is_zero() {
            self.wake.wait_for(&mut g, wait);
        }
        g.interrupted = false;
        let offset = g.offset;
        (
            g.aof.as_mut().map(std::mem::take).unwrap_or_default(),
            offset,
        )
    }

    /// Drains the current generation and starts counting positions from zero.
    /// The generation boundary and the position reset are atomic with appends.
    pub fn rotate_aof(&self) -> (BytesMut, u64) {
        let mut inner = self.inner.lock();
        inner.interrupted = false;
        let offset = inner.offset;
        let bytes = inner.aof.as_mut().map(std::mem::take).unwrap_or_default();
        inner.aof_position = 0;
        (bytes, offset)
    }

    /// Wakes the AOF writer. Called once per batch, not per record.
    pub fn kick(&self) {
        self.wake.notify_all();
        if self.has_backlog.load(Relaxed) {
            self.tick.send_replace(());
        }
    }

    /// Makes the writer's current or next [`Journal::take_aof`] return
    /// without waiting, so it notices a control message.
    pub fn interrupt(&self) {
        self.inner.lock().interrupted = true;
        self.wake.notify_all();
    }

    fn append(&self, encode: impl FnOnce(&mut BytesMut)) {
        if !self.is_active() {
            return;
        }
        let mut g = self.inner.lock();
        let g = &mut *g;
        g.scratch.clear();
        encode(&mut g.scratch);
        let len = g.scratch.len() as u64;
        g.offset += len;
        if let Some(aof) = &mut g.aof {
            aof.extend_from_slice(&g.scratch);
            g.aof_position += len;
        }
        if let Some(b) = &mut g.backlog {
            b.buf.extend(&g.scratch[..]);
            if b.buf.len() > b.cap {
                let drop = b.buf.len() - b.cap;
                b.buf.drain(..drop);
                b.start += drop as u64;
            }
        }
        MARK.set(g.offset);
        #[cfg(test)]
        if let Some(hook) = self.append_hook.lock().as_ref() {
            hook();
        }
    }

    pub(crate) fn effect(&self, effect: Effect) {
        self.append(|out| {
            resp::array_len(out, effect.arg_count());
            effect.encode_args(out);
        });
    }

    pub fn list_push(&self, key: &[u8], values: &[Bytes], left: bool) {
        self.effect(Effect::ListPush {
            key: Bytes::copy_from_slice(key),
            values: values.to_vec(),
            left,
        });
    }

    pub fn list_pop(&self, key: &[u8], count: usize, left: bool) {
        self.effect(Effect::ListPop {
            key: Bytes::copy_from_slice(key),
            count,
            left,
        });
    }

    pub fn list_set(&self, key: &[u8], index: i64, value: &Bytes) {
        self.effect(Effect::ListSet {
            key: Bytes::copy_from_slice(key),
            index,
            value: value.clone(),
        });
    }

    pub fn list_trim(&self, key: &[u8], start: i64, stop: i64) {
        self.effect(Effect::ListTrim {
            key: Bytes::copy_from_slice(key),
            start,
            stop,
        });
    }

    pub fn list_rem(&self, key: &[u8], count: i64, value: &[u8]) {
        self.effect(Effect::ListRem {
            key: Bytes::copy_from_slice(key),
            count,
            value: Bytes::copy_from_slice(value),
        });
    }

    pub fn set(&self, key: &[u8], val: &[u8], exp: Option<Instant>) {
        self.append(|out| match exp {
            None => resp::encode_command(out, &[b"SET", key, val]),
            Some(at) => {
                let mut b = itoa::Buffer::new();
                let ms = b.format(clock().unix_ms(at));
                resp::encode_command(out, &[b"SET", key, val, b"PXAT", ms.as_bytes()]);
            }
        });
    }

    pub fn mset(&self, pairs: &[(Bytes, Bytes)]) {
        self.append(|out| {
            resp::array_len(out, 1 + 2 * pairs.len());
            resp::bulk(out, b"MSET");
            for (k, v) in pairs {
                resp::bulk(out, k);
                resp::bulk(out, v);
            }
        });
    }

    pub fn hset(&self, key: &[u8], fields: &[(Bytes, Bytes)]) {
        self.append(|out| {
            resp::array_len(out, 2 + 2 * fields.len());
            resp::bulk(out, b"HSET");
            resp::bulk(out, key);
            for (field, val) in fields {
                resp::bulk(out, field);
                resp::bulk(out, val);
            }
        });
    }

    pub fn hdel(&self, key: &[u8], fields: &[Bytes]) {
        if fields.is_empty() {
            return;
        }
        self.append(|out| {
            resp::array_len(out, 2 + fields.len());
            resp::bulk(out, b"HDEL");
            resp::bulk(out, key);
            for field in fields {
                resp::bulk(out, field);
            }
        });
    }

    pub fn sadd(&self, key: &[u8], members: &[Bytes]) {
        if members.is_empty() {
            return;
        }
        self.append(|out| {
            resp::array_len(out, 2 + members.len());
            resp::bulk(out, b"SADD");
            resp::bulk(out, key);
            for member in members {
                resp::bulk(out, member);
            }
        });
    }

    pub fn srem(&self, key: &[u8], members: &[Bytes]) {
        if members.is_empty() {
            return;
        }
        self.append(|out| {
            resp::array_len(out, 2 + members.len());
            resp::bulk(out, b"SREM");
            resp::bulk(out, key);
            for member in members {
                resp::bulk(out, member);
            }
        });
    }

    pub fn zadd(&self, key: &[u8], entries: &[(Bytes, Bytes)]) {
        self.append(|out| {
            resp::array_len(out, 2 + 2 * entries.len());
            resp::bulk(out, b"ZADD");
            resp::bulk(out, key);
            for (score, member) in entries {
                resp::bulk(out, score);
                resp::bulk(out, member);
            }
        });
    }

    pub fn zrem(&self, key: &[u8], members: &[Bytes]) {
        if members.is_empty() {
            return;
        }
        self.append(|out| {
            resp::array_len(out, 2 + members.len());
            resp::bulk(out, b"ZREM");
            resp::bulk(out, key);
            for member in members {
                resp::bulk(out, member);
            }
        });
    }

    pub fn del<K: AsRef<[u8]>>(&self, keys: &[K]) {
        if keys.is_empty() {
            return;
        }
        self.append(|out| {
            resp::array_len(out, 1 + keys.len());
            resp::bulk(out, b"DEL");
            for k in keys {
                resp::bulk(out, k.as_ref());
            }
        });
    }

    pub fn expire_at(&self, key: &[u8], at: Instant) {
        self.append(|out| {
            let mut b = itoa::Buffer::new();
            let ms = b.format(clock().unix_ms(at));
            resp::encode_command(out, &[b"PEXPIREAT", key, ms.as_bytes()]);
        });
    }

    pub fn persist(&self, key: &[u8]) {
        self.append(|out| resp::encode_command(out, &[b"PERSIST", key]));
    }

    pub fn flush(&self) {
        self.append(|out| resp::encode_command(out, &[b"FLUSHALL"]));
    }

    pub fn txn(&self, effects: &[Effect]) {
        if effects.is_empty() {
            return;
        }
        self.append(|out| {
            let args = effects
                .iter()
                .map(|effect| 1 + effect.arg_count())
                .sum::<usize>();
            resp::array_len(out, 2 + args);
            resp::bulk(out, b"__TXN");
            let mut count = itoa::Buffer::new();
            resp::bulk(out, count.format(effects.len()).as_bytes());
            for effect in effects {
                let mut argc = itoa::Buffer::new();
                resp::bulk(out, argc.format(effect.arg_count()).as_bytes());
                effect.encode_args(out);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resp::{parse_command, Limits};

    #[test]
    fn backlog_keeps_a_bounded_window_of_the_newest_records() {
        let j = Journal::new();
        j.set(b"before", b"x", None);
        assert!(!j.backlog_has(0));
        assert_eq!(j.read_backlog(0, 10), Err(Lagged));
        j.enable_backlog(100);
        assert_eq!(j.read_backlog(0, 10), Ok(Bytes::new()));

        // The AOF sees the same bytes at the same offsets.
        j.enable_aof();
        for i in 0..50 {
            j.set(format!("key{i:02}").as_bytes(), b"v", None);
        }
        let (aof, end) = j.take_aof(Duration::ZERO);
        assert_eq!(end, j.offset());
        let start = end - 100;
        assert!(j.backlog_has(start) && j.backlog_has(end));
        assert!(!j.backlog_has(start - 1) && !j.backlog_has(end + 1));
        assert_eq!(j.read_backlog(start - 1, 10), Err(Lagged));
        assert_eq!(j.read_backlog(end + 1, 10), Err(Lagged));
        assert_eq!(j.read_backlog(end, 10), Ok(Bytes::new()));
        // Read in odd-sized pieces across the ring's wrap point.
        let mut got = Vec::new();
        while (got.len() as u64) < 100 {
            got.extend(j.read_backlog(start + got.len() as u64, 7).unwrap());
        }
        assert_eq!(got, aof[aof.len() - 100..]);
        take_mark();
    }

    #[test]
    fn records_round_trip_and_are_redis_commands() {
        let j = Journal::new();
        j.set(b"dropped", b"inactive", None);
        assert_eq!(j.offset(), 0);
        j.enable_aof();
        let at = clock().instant(1_900_000_000_123);
        j.set(b"k", b"v", None);
        j.set(b"k", b"", Some(at));
        j.effect(Effect::SetKeepTtl {
            key: Bytes::from_static(b"k"),
            val: Bytes::from_static(b"keep-ttl"),
        });
        j.effect(Effect::SetRange {
            key: Bytes::from_static(b"k"),
            offset: 1,
            data: Bytes::from_static(b"x"),
        });
        j.effect(Effect::PfAdd {
            key: Bytes::from_static(b"hll"),
            elements: PfAddElements::from_slice(&[Bytes::from_static(b"member")]),
        });
        j.mset(&[
            (Bytes::from("a"), Bytes::from("1")),
            (Bytes::from("b"), Bytes::from("2")),
        ]);
        j.hset(b"h", &[(Bytes::from("field"), Bytes::from("value"))]);
        j.hdel(b"h", &[Bytes::from("field")]);
        j.del(&["a", "b"]);
        j.del::<&str>(&[]);
        j.expire_at(b"k", at);
        j.persist(b"k");
        j.flush();
        j.txn(&[
            Effect::Set {
                key: Bytes::from_static(b"tx"),
                val: Bytes::from_static(b"1"),
                exp: Some(1_900_000_000_123),
            },
            Effect::HSet {
                key: Bytes::from_static(b"tx-hash"),
                fields: vec![(Bytes::from_static(b"f"), Bytes::from_static(b"2"))],
            },
            Effect::Del(vec![Bytes::from_static(b"old")]),
        ]);
        let (mut buf, upto) = j.take_aof(Duration::ZERO);
        assert_eq!(upto, buf.len() as u64);
        assert_eq!(take_mark(), Some(upto));
        assert_eq!(take_mark(), None);
        assert!(buf.starts_with(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"));
        let mut got = Vec::new();
        while let Some(args) = parse_command(&mut buf, &Limits::default()).unwrap() {
            got.push(Effect::parse(&args).unwrap());
        }
        let b = Bytes::from_static;
        assert_eq!(
            got,
            vec![
                Effect::Set {
                    key: b(b"k"),
                    val: b(b"v"),
                    exp: None
                },
                Effect::Set {
                    key: b(b"k"),
                    val: b(b""),
                    exp: Some(1_900_000_000_123)
                },
                Effect::SetKeepTtl {
                    key: b(b"k"),
                    val: b(b"keep-ttl"),
                },
                Effect::SetRange {
                    key: b(b"k"),
                    offset: 1,
                    data: b(b"x"),
                },
                Effect::PfAdd {
                    key: b(b"hll"),
                    elements: PfAddElements::from_slice(&[b(b"member")]),
                },
                Effect::MSet(vec![(b(b"a"), b(b"1")), (b(b"b"), b(b"2"))]),
                Effect::HSet {
                    key: b(b"h"),
                    fields: vec![(b(b"field"), b(b"value"))],
                },
                Effect::HDel {
                    key: b(b"h"),
                    fields: vec![b(b"field")],
                },
                Effect::Del(vec![b(b"a"), b(b"b")]),
                Effect::ExpireAt(b(b"k"), 1_900_000_000_123),
                Effect::Persist(b(b"k")),
                Effect::Flush,
                Effect::Txn(vec![
                    Effect::Set {
                        key: b(b"tx"),
                        val: b(b"1"),
                        exp: Some(1_900_000_000_123)
                    },
                    Effect::HSet {
                        key: b(b"tx-hash"),
                        fields: vec![(b(b"f"), b(b"2"))],
                    },
                    Effect::Del(vec![b(b"old")])
                ]),
            ]
        );
        assert_eq!(j.take_aof(Duration::ZERO).0.len(), 0);
    }

    #[test]
    fn rejects_anything_it_did_not_write() {
        for bad in [
            &["GET", "k"][..],
            &["set", "k", "v"],
            &["SET", "k", "v", "EX", "1"],
            &["SET", "k", "v", "PXAT", "x"],
            &["SETRANGE", "k", "x", "v"],
            &["SETRANGE", "k", "536870912", "v"],
            &["SETRANGE", "k", "0", ""],
            &["MSET", "a"],
            &["DEL"],
            &["FLUSHALL", "ASYNC"],
        ] {
            let args: Vec<Bytes> = bad
                .iter()
                .map(|s| Bytes::copy_from_slice(s.as_bytes()))
                .collect();
            assert_eq!(Effect::parse(&args), None, "{bad:?}");
        }

        let b = Bytes::from_static;
        for malformed in [
            vec![b(b"__TXN"), b(b"1"), b(b"3"), b(b"SET"), b(b"k")],
            vec![b(b"__TXN"), b(b"1"), b(b"2"), b(b"__TXN"), b(b"0")],
            vec![b(b"__TXN"), b(b"1"), b(b"1"), b(b"FLUSHALL"), b(b"extra")],
            vec![b(b"__TXN"), b(b"not-a-count")],
        ] {
            assert_eq!(Effect::parse(&malformed), None, "{malformed:?}");
        }
    }

    #[test]
    fn clock_round_trips_and_clamps() {
        let c = clock();
        let at = Instant::now() + Duration::from_secs(3600);
        let ms = c.unix_ms(at);
        let back = c.instant(ms);
        assert!(at >= back && at - back < Duration::from_millis(1));
        assert!(c.instant(1) <= Instant::now());
        assert!(c.unix_ms(c.instant(1)) >= 1);
        let _ = c.instant(u64::MAX);
    }
}
