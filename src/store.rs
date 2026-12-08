//! Lock-striped keyspace.
//!
//! Keys hash to one of `2^k` shards, each a `parking_lot::Mutex` around a
//! `HashMap` plus a min-heap of expiry deadlines. Single-key commands take one
//! shard lock for a few hundred nanoseconds. Multi-key commands (`MSET`,
//! `MGET`, `DEL`, `EXISTS`) lock every involved shard in ascending index order,
//! which makes them atomic and rules out lock-order deadlocks.
//!
//! Expiry is both lazy (an expired key is removed when touched) and active
//! (`sweep` pops due deadlines from each shard's heap). Every method takes
//! `now` explicitly so TTL behaviour is testable without sleeping.
//!
//! Every change is also appended to the [`Journal`] before the shard lock is
//! released, which is what makes the journal order equal the visible order.

use std::cmp::Reverse;
use std::collections::hash_map::RandomState;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::hash::{BuildHasher, BuildHasherDefault, Hash, Hasher};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard};
use tokio::sync::{oneshot, Notify};

use crate::cluster::key_slot;
use crate::journal::{clock, Effect, Journal, PfAddElements};
use crate::stream::{AddError, Consumer, Group, Pending, Stream, StreamId, StreamIdSpec};
use crate::tracking::{Options as TrackingOptions, PushFrame, TrackingHub};
use crate::zset::{ZAddOptions, ZAddResult, ZSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreError {
    NotInteger,
    Overflow,
    Oom,
    StringTooLarge,
    WrongType,
    HashNotInteger,
    HashNotFloat,
    HashFloatNonFinite,
    ZsetNan,
    NoSuchKey,
    BusyKey,
    IndexOutOfRange,
    InvalidStreamId,
    StreamIdNotGreater,
    NoGroup,
    Migrating,
}

pub(crate) const MAX_STRING_LEN: usize = 512 << 20;

pub(crate) enum ScriptWaitError {
    Busy,
    PreflightFailed,
}

pub(crate) enum ScriptWaitPlan<'a> {
    None,
    Key(&'a Bytes),
    Keys(Vec<Bytes>),
    Global,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum Eviction {
    #[default]
    #[value(name = "noeviction")]
    NoEviction,
    #[value(name = "allkeys-lru")]
    AllKeysLru,
    #[value(name = "volatile-lru")]
    VolatileLru,
    #[value(name = "allkeys-random")]
    AllKeysRandom,
}

impl Eviction {
    fn code(self) -> u8 {
        match self {
            Eviction::NoEviction => 0,
            Eviction::AllKeysLru => 1,
            Eviction::VolatileLru => 2,
            Eviction::AllKeysRandom => 3,
        }
    }

    fn from_code(code: u8) -> Eviction {
        match code {
            1 => Eviction::AllKeysLru,
            2 => Eviction::VolatileLru,
            3 => Eviction::AllKeysRandom,
            _ => Eviction::NoEviction,
        }
    }
}

impl Eviction {
    pub fn as_str(self) -> &'static str {
        match self {
            Eviction::NoEviction => "noeviction",
            Eviction::AllKeysLru => "allkeys-lru",
            Eviction::VolatileLru => "volatile-lru",
            Eviction::AllKeysRandom => "allkeys-random",
        }
    }
}

impl fmt::Display for Eviction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

const ENTRY_OVERHEAD: usize = 64;
pub const SLOT_INDEX_OVERHEAD: usize = 32;
const FIELD_OVERHEAD: usize = 48;
const LIST_ELEMENT_OVERHEAD: usize = 16;
const ZSET_OVERHEAD: usize = 64;
pub const SCAN_BUCKETS: usize = 1024;

struct StableShardHasher(u64);

impl Default for StableShardHasher {
    fn default() -> Self {
        Self(0xcbf29ce484222325)
    }
}

impl Hasher for StableShardHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = (self.0 ^ u64::from(*byte)).wrapping_mul(0x100000001b3);
        }
    }
}

type StableShardBuildHasher = BuildHasherDefault<StableShardHasher>;

fn stable_shard_hash(key: &[u8]) -> u64 {
    let mut hasher = StableShardBuildHasher::default().build_hasher();
    hasher.write(key);
    hasher.finish()
}
const EVICTION_SAMPLES: usize = 5;
const EVICTION_POOL: usize = 16;
const EVICTION_SAMPLE_ROUNDS: usize = 2;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Cond {
    #[default]
    Always,
    /// Only set if the key does not exist.
    Nx,
    /// Only set if the key exists.
    Xx,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SetOpts {
    pub expires_at: Option<Instant>,
    pub keep_ttl: bool,
    pub cond: Cond,
}

/// Remaining lifetime of a key, as returned by `TTL`/`PTTL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ttl {
    Missing,
    Persistent,
    Expires(Duration),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Str(Bytes),
    Hash(HashMap<Bytes, Bytes>),
    Set(HashSet<Bytes>),
    List(VecDeque<Bytes>),
    ZSet(ZSet),
    Stream(Box<Stream>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueType {
    String,
    Hash,
    Set,
    List,
    ZSet,
    Stream,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CollectionScanKind {
    Set,
    Hash,
    ZSet,
}

pub(crate) struct CollectionScanOptions<'a> {
    pub(crate) cursor: u64,
    pub(crate) count: usize,
    pub(crate) pattern: Option<&'a [u8]>,
    pub(crate) no_values: bool,
    pub(crate) kind: CollectionScanKind,
}

pub(crate) type CollectionScanPage = Vec<(Bytes, Option<Bytes>)>;

impl Value {
    fn type_name(&self) -> &'static [u8] {
        match self {
            Value::Str(_) => b"string",
            Value::Hash(_) => b"hash",
            Value::Set(_) => b"set",
            Value::List(_) => b"list",
            Value::ZSet(_) => b"zset",
            Value::Stream(_) => b"stream",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListSide {
    Left,
    Right,
}

struct ListInsertArgs<'a> {
    before: bool,
    pivot: &'a [u8],
    value: Bytes,
}

struct Entry {
    val: Value,
    exp: Option<Instant>,
    slot: u32,
    last_access: Instant,
}

struct ScanCursorEntry {
    key: Bytes,
    kind: CollectionScanKind,
    members: Arc<[Bytes]>,
    last_used: Instant,
    bytes: usize,
}

struct ScanCursorCache {
    entries: HashMap<u32, ScanCursorEntry>,
    lru: VecDeque<u32>,
    next_id: u32,
    bytes: usize,
}

impl Default for ScanCursorCache {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            lru: VecDeque::new(),
            next_id: 1,
            bytes: 0,
        }
    }
}

impl ScanCursorCache {
    const CAPACITY: usize = 1024;
    const IDLE_TTL: Duration = Duration::from_secs(60);
    const INLINE_LIMIT: usize = 128;

    fn remove(&mut self, id: u32) {
        if let Some(entry) = self.entries.remove(&id) {
            self.bytes = self.bytes.saturating_sub(entry.bytes);
        }
        self.lru.retain(|candidate| *candidate != id);
    }

    fn expire_idle(&mut self, now: Instant) {
        let expired = self
            .entries
            .iter()
            .filter_map(|(id, entry)| {
                (now.saturating_duration_since(entry.last_used) >= Self::IDLE_TTL).then_some(*id)
            })
            .collect::<Vec<_>>();
        for id in expired {
            self.remove(id);
        }
    }

    fn insert(
        &mut self,
        key: &[u8],
        kind: CollectionScanKind,
        members: Vec<Bytes>,
        now: Instant,
    ) -> (u32, Arc<[Bytes]>) {
        while self.entries.len() >= Self::CAPACITY {
            if let Some(id) = self.lru.pop_front() {
                self.remove(id);
            } else {
                break;
            }
        }
        let id = loop {
            let id = self.next_id.max(1);
            self.next_id = id.wrapping_add(1).max(1);
            if !self.entries.contains_key(&id) {
                break id;
            }
        };
        let bytes = members.iter().fold(
            key.len()
                .saturating_add(std::mem::size_of::<ScanCursorEntry>()),
            |bytes, member| {
                bytes
                    .saturating_add(member.len())
                    .saturating_add(std::mem::size_of::<Bytes>())
            },
        );
        let members: Arc<[Bytes]> = Arc::from(members);
        self.bytes = self.bytes.saturating_add(bytes);
        self.entries.insert(
            id,
            ScanCursorEntry {
                key: Bytes::copy_from_slice(key),
                kind,
                members: members.clone(),
                last_used: now,
                bytes,
            },
        );
        self.lru.push_back(id);
        (id, members)
    }

    fn page(
        &mut self,
        key: &[u8],
        kind: CollectionScanKind,
        cursor: u64,
        count: usize,
        mut members: Vec<Bytes>,
        now: Instant,
    ) -> (u64, Vec<Bytes>) {
        self.expire_idle(now);
        let mut cached = cursor != 0;
        let (id, snapshot, offset) = if cursor != 0 {
            let id = (cursor >> 32) as u32;
            let offset = cursor as u32 as usize;
            if let Some(entry) = self.entries.get_mut(&id) {
                if entry.key == key && entry.kind == kind && offset <= entry.members.len() {
                    entry.last_used = now;
                    let snapshot = entry.members.clone();
                    self.lru.retain(|candidate| *candidate != id);
                    self.lru.push_back(id);
                    (id, snapshot, offset)
                } else {
                    cached = false;
                    (0, Arc::<[Bytes]>::from(Vec::new()), 0)
                }
            } else {
                cached = false;
                (0, Arc::<[Bytes]>::from(Vec::new()), 0)
            }
        } else {
            (0, Arc::<[Bytes]>::from(Vec::new()), 0)
        };
        let (id, snapshot, offset) = if cached {
            (id, snapshot, offset)
        } else {
            members.sort_unstable();
            if members.len() <= Self::INLINE_LIMIT {
                return (0, members);
            }
            let (id, snapshot) = self.insert(key, kind, members, now);
            (id, snapshot, 0)
        };
        let end = offset.saturating_add(count.max(1)).min(snapshot.len());
        let result = snapshot[offset..end].to_vec();
        let next = if end >= snapshot.len() {
            0
        } else {
            ((id as u64) << 32) | end as u64
        };
        if next == 0 {
            self.remove(id);
        }
        (next, result)
    }
}

struct SegmentedMap {
    buckets: Box<[HashMap<Bytes, Entry>]>,
    shard_bits: u32,
    len: usize,
}

impl SegmentedMap {
    fn new(shard_bits: u32) -> Self {
        Self {
            buckets: std::iter::repeat_with(HashMap::new)
                .take(SCAN_BUCKETS)
                .collect(),
            shard_bits,
            len: 0,
        }
    }

    fn bucket(&self, key: &[u8]) -> usize {
        ((stable_shard_hash(key) >> self.shard_bits) as usize) & (SCAN_BUCKETS - 1)
    }

    fn get(&self, key: &[u8]) -> Option<&Entry> {
        self.buckets[self.bucket(key)].get(key)
    }

    fn get_mut(&mut self, key: &[u8]) -> Option<&mut Entry> {
        let bucket = self.bucket(key);
        self.buckets[bucket].get_mut(key)
    }

    fn insert(&mut self, key: Bytes, value: Entry) -> Option<Entry> {
        let bucket = self.bucket(&key);
        let old = self.buckets[bucket].insert(key, value);
        if old.is_none() {
            self.len += 1;
        }
        old
    }

    fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let bucket = self.bucket(key);
        let old = self.buckets[bucket].remove(key);
        if old.is_some() {
            self.len -= 1;
        }
        old
    }

    fn contains_key(&self, key: &[u8]) -> bool {
        self.buckets[self.bucket(key)].contains_key(key)
    }

    fn clear(&mut self) {
        for bucket in &mut self.buckets {
            bucket.clear();
        }
        self.len = 0;
    }

    fn len(&self) -> usize {
        self.len
    }

    fn iter(&self) -> SegmentedIter<'_> {
        SegmentedIter {
            buckets: self.buckets.iter(),
            current: None,
        }
    }

    fn keys(&self) -> impl Iterator<Item = &Bytes> {
        self.iter().map(|(key, _)| key)
    }

    fn bucket_iter(&self, bucket: usize) -> impl Iterator<Item = (&Bytes, &Entry)> {
        self.buckets[bucket].iter()
    }
}

struct SegmentedIter<'a> {
    buckets: std::slice::Iter<'a, HashMap<Bytes, Entry>>,
    current: Option<std::collections::hash_map::Iter<'a, Bytes, Entry>>,
}

impl<'a> Iterator for SegmentedIter<'a> {
    type Item = (&'a Bytes, &'a Entry);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(entry) = self.current.as_mut().and_then(Iterator::next) {
                return Some(entry);
            }
            self.current = Some(self.buckets.next()?.iter());
        }
    }
}

impl<'a> IntoIterator for &'a SegmentedMap {
    type Item = (&'a Bytes, &'a Entry);
    type IntoIter = SegmentedIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

fn scan_start(cursor: u64, total: usize) -> Option<usize> {
    let total = u64::try_from(total).ok()?;
    if cursor > total {
        None
    } else if cursor == 0 {
        Some(0)
    } else {
        usize::try_from(cursor - 1).ok()
    }
}

fn scan_next_cursor(next_index: usize, total: usize) -> u64 {
    if next_index >= total {
        0
    } else {
        (next_index + 1) as u64
    }
}

fn scan_bucket(
    map: &SegmentedMap,
    bucket: usize,
    pattern: Option<&[u8]>,
    type_filter: Option<&[u8]>,
    now: Instant,
    candidates: &mut usize,
    keys: &mut Vec<Bytes>,
) {
    for (key, entry) in map.bucket_iter(bucket) {
        *candidates = candidates.saturating_add(1);
        let matches_pattern = pattern.map_or(true, |pattern| crate::acl::glob_match(pattern, key));
        let matches_type = type_filter.map_or(true, |kind| entry.val.type_name() == kind);
        if !entry.dead(now) && matches_pattern && matches_type {
            keys.push(key.clone());
        }
    }
}

fn digest_entry(key: &Bytes, value: &Value, exp: Option<u64>) -> u64 {
    let mut entry = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut entry);
    match value {
        Value::Str(val) => {
            0u8.hash(&mut entry);
            val.hash(&mut entry);
        }
        Value::Hash(fields) => {
            1u8.hash(&mut entry);
            fields.len().hash(&mut entry);
            let mut fields_hash = 0u64;
            for (field, val) in fields {
                let mut item = std::collections::hash_map::DefaultHasher::new();
                field.hash(&mut item);
                val.hash(&mut item);
                fields_hash ^= item.finish();
            }
            fields_hash.hash(&mut entry);
        }
        Value::Set(members) => {
            5u8.hash(&mut entry);
            members.len().hash(&mut entry);
            let mut members_hash = 0u64;
            for member in members {
                let mut item = std::collections::hash_map::DefaultHasher::new();
                member.hash(&mut item);
                members_hash ^= item.finish();
            }
            members_hash.hash(&mut entry);
        }
        Value::List(elements) => {
            2u8.hash(&mut entry);
            elements.len().hash(&mut entry);
            for element in elements {
                element.hash(&mut entry);
            }
        }
        Value::ZSet(zset) => {
            3u8.hash(&mut entry);
            let mut members = zset.ordered();
            members.sort_unstable_by(|left, right| left.0.cmp(&right.0));
            members.len().hash(&mut entry);
            for (member, score) in members {
                member.hash(&mut entry);
                score.to_bits().hash(&mut entry);
            }
        }
        Value::Stream(stream) => {
            4u8.hash(&mut entry);
            stream.hash(&mut entry);
        }
    }
    exp.hash(&mut entry);
    entry.finish()
}

impl Entry {
    fn dead(&self, now: Instant) -> bool {
        self.exp.is_some_and(|e| e <= now)
    }
}

#[derive(Clone, Debug)]
pub struct WatchToken {
    shard: usize,
    key: Bytes,
    version: u64,
}

impl WatchToken {
    pub fn key(&self) -> &Bytes {
        &self.key
    }
}

struct WatchSlot {
    refs: u32,
    version: u64,
}

struct Shard {
    map: SegmentedMap,
    keys: Vec<Bytes>,
    deadlines: BinaryHeap<Reverse<(Instant, Bytes)>>,
    used: usize,
    rng: u64,
    eviction_pool: Vec<(Bytes, Instant)>,
    watches: HashMap<Bytes, WatchSlot>,
    migrations: HashMap<Bytes, MigrationKeyState>,
    blocked: HashMap<Bytes, VecDeque<Arc<ListWaiter>>>,
    slot_keys: Option<HashMap<u16, HashSet<Bytes>>>,
    tracking_active: Arc<AtomicUsize>,
    pending_invalidations: Vec<Bytes>,
    pending_tracking_flush: bool,
}

impl Shard {
    fn new(rng: u64, tracking_active: Arc<AtomicUsize>, shard_bits: u32) -> Shard {
        Shard {
            map: SegmentedMap::new(shard_bits),
            keys: Vec::new(),
            deadlines: BinaryHeap::new(),
            used: 0,
            rng: if rng == 0 { 0x9e37_79b9_7f4a_7c15 } else { rng },
            eviction_pool: Vec::new(),
            watches: HashMap::new(),
            migrations: HashMap::new(),
            blocked: HashMap::new(),
            slot_keys: None,
            tracking_active,
            pending_invalidations: Vec::new(),
            pending_tracking_flush: false,
        }
    }

    fn bump_watch(&mut self, key: &[u8]) {
        if self.tracking_active.load(Relaxed) != 0 {
            self.pending_invalidations.push(Bytes::copy_from_slice(key));
        }
        if let Some(slot) = self.watches.get_mut(key) {
            slot.version = slot.version.wrapping_add(1);
        }
    }

    fn unwatch(&mut self, key: &[u8]) {
        let remove = match self.watches.get_mut(key) {
            Some(slot) => {
                slot.refs = slot.refs.saturating_sub(1);
                slot.refs == 0
            }
            None => false,
        };
        if remove {
            self.watches.remove(key);
        }
    }

    fn next_random(&mut self) -> u64 {
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng = x;
        x
    }

    fn value_size(value: &Value) -> usize {
        match value {
            Value::Str(val) => val.len(),
            Value::Hash(fields) => fields
                .iter()
                .map(|(field, val)| field.len() + val.len() + FIELD_OVERHEAD)
                .sum(),
            Value::Set(members) => members
                .iter()
                .map(|member| member.len() + FIELD_OVERHEAD)
                .sum(),
            Value::List(elements) => elements
                .iter()
                .map(|element| element.len() + LIST_ELEMENT_OVERHEAD)
                .sum(),
            Value::ZSet(zset) => zset.memory_bytes(ZSET_OVERHEAD),
            Value::Stream(stream) => stream.memory_bytes(),
        }
    }

    fn entry_size(key: &[u8], value: &Value) -> usize {
        key.len() + Self::value_size(value) + ENTRY_OVERHEAD
    }

    fn accounted_entry_size(&self, key: &[u8], value: &Value) -> usize {
        Self::entry_size(key, value) + usize::from(self.slot_keys.is_some()) * SLOT_INDEX_OVERHEAD
    }

    fn index_add(&mut self, key: &Bytes) {
        let Some(slot_keys) = self.slot_keys.as_mut() else {
            return;
        };
        let slot = key_slot(key);
        slot_keys.entry(slot).or_default().insert(key.clone());
    }

    fn index_remove(&mut self, key: &[u8]) {
        let Some(slot_keys) = self.slot_keys.as_mut() else {
            return;
        };
        let slot = key_slot(key);
        let removed = slot_keys
            .get_mut(&slot)
            .is_some_and(|keys| keys.remove(key));
        if removed {
            let empty = slot_keys.get(&slot).is_some_and(HashSet::is_empty);
            if empty {
                slot_keys.remove(&slot);
            }
        }
    }

    fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let entry = self.map.remove(key)?;
        self.bump_watch(key);
        self.used -= self.accounted_entry_size(key, &entry.val);
        self.index_remove(key);
        let slot = entry.slot as usize;
        self.keys.swap_remove(slot);
        if slot < self.keys.len() {
            let moved = self.keys[slot].clone();
            self.map
                .get_mut(&moved)
                .expect("key vector and map stay in sync")
                .slot = slot as u32;
        }
        self.eviction_pool.retain(|(candidate, _)| candidate != key);
        Some(entry)
    }

    fn insert(&mut self, key: Bytes, val: Value, exp: Option<Instant>, now: Instant) {
        if self.map.get(&key).is_some_and(|entry| entry.dead(now)) {
            self.remove(&key);
        }
        let index_overhead = usize::from(self.slot_keys.is_some()) * SLOT_INDEX_OVERHEAD;
        if let Some(entry) = self.map.get_mut(&key) {
            let old_size = Self::entry_size(&key, &entry.val) + index_overhead;
            let new_size = Self::entry_size(&key, &val) + index_overhead;
            self.used = self.used - old_size + new_size;
            entry.val = val;
            entry.exp = exp;
            entry.last_access = now;
            self.bump_watch(&key);
            self.eviction_pool
                .retain(|(candidate, _)| candidate != &key);
            if let Some(at) = exp {
                self.push_deadline(at, key);
            }
            return;
        }
        self.bump_watch(&key);
        let slot = u32::try_from(self.keys.len()).expect("shard contains more than u32::MAX keys");
        self.used += self.accounted_entry_size(&key, &val);
        self.index_add(&key);
        self.keys.push(key.clone());
        self.map.insert(
            key,
            Entry {
                val,
                exp,
                slot,
                last_access: now,
            },
        );
        if let Some(at) = exp {
            self.push_deadline(at, self.keys[slot as usize].clone());
        }
    }

    fn replace_value(&mut self, key: &[u8], val: Value, now: Instant) {
        {
            let entry = self.map.get_mut(key).expect("live key");
            self.used -= Self::value_size(&entry.val);
            self.used += Self::value_size(&val);
            entry.val = val;
            entry.last_access = now;
        }
        self.bump_watch(key);
    }

    fn ensure_growth(
        &mut self,
        st: &Store,
        key: &[u8],
        growth: usize,
        sink: &mut EffectSink<'_>,
    ) -> Result<(), StoreError> {
        let Some(budget) = st.memory_budget() else {
            return Ok(());
        };
        let target = self.used.checked_add(growth).ok_or(StoreError::Oom)?;
        let protected = [Bytes::copy_from_slice(key)];
        let victims = self
            .eviction_plan(target, &protected, budget, st.eviction_policy())
            .ok_or(StoreError::Oom)?;
        for victim in &victims {
            self.remove(victim);
        }
        if !victims.is_empty() {
            sink.del(st, &victims);
            st.record_evicted(&victims);
        }
        Ok(())
    }

    fn clear(&mut self) {
        if self.tracking_active.load(Relaxed) != 0 {
            self.pending_tracking_flush = true;
        }
        self.clear_data();
    }

    fn clear_partial(&mut self) {
        if self.tracking_active.load(Relaxed) != 0 {
            self.pending_invalidations.extend(self.map.keys().cloned());
        }
        self.clear_data();
    }

    fn clear_data(&mut self) {
        if let Some(slot_keys) = self.slot_keys.as_mut() {
            slot_keys.clear();
        }
        self.map.clear();
        self.keys.clear();
        self.deadlines.clear();
        self.used = 0;
        self.eviction_pool.clear();
        for slot in self.watches.values_mut() {
            slot.version = slot.version.wrapping_add(1);
        }
    }

    fn take_tracking_changes(&mut self) -> (Vec<Bytes>, bool) {
        (
            std::mem::take(&mut self.pending_invalidations),
            std::mem::take(&mut self.pending_tracking_flush),
        )
    }

    fn eligible_access(
        &self,
        key: &Bytes,
        protected: &[Bytes],
        victims: &[Bytes],
        policy: Eviction,
    ) -> Option<Instant> {
        if protected.iter().any(|protected| protected == key)
            || victims.iter().any(|victim| victim == key)
        {
            return None;
        }
        let entry = self.map.get(key)?;
        if policy == Eviction::VolatileLru && entry.exp.is_none() {
            return None;
        }
        Some(entry.last_access)
    }

    fn oldest_eligible(
        &self,
        protected: &[Bytes],
        victims: &[Bytes],
        policy: Eviction,
    ) -> Option<(Bytes, Instant)> {
        let mut oldest = None;
        for key in &self.keys {
            let Some(last_access) = self.eligible_access(key, protected, victims, policy) else {
                continue;
            };
            if policy == Eviction::AllKeysRandom {
                return Some((key.clone(), last_access));
            }
            if oldest
                .as_ref()
                .map_or(true, |(_, access)| last_access < *access)
            {
                oldest = Some((key.clone(), last_access));
            }
        }
        oldest
    }

    fn eviction_plan(
        &mut self,
        target_used: usize,
        protected: &[Bytes],
        budget: usize,
        policy: Eviction,
    ) -> Option<Vec<Bytes>> {
        if target_used <= budget {
            return Some(Vec::new());
        }
        if policy == Eviction::NoEviction {
            return None;
        }

        let mut victims = Vec::new();
        let mut freed = 0usize;
        'evict: while target_used.saturating_sub(freed) > budget {
            if policy != Eviction::AllKeysRandom {
                let mut pool = std::mem::take(&mut self.eviction_pool);
                pool.retain(|(key, last_access)| {
                    self.eligible_access(key, protected, &victims, policy) == Some(*last_access)
                });
                self.eviction_pool = pool;
            }
            let sample_rounds = if policy == Eviction::AllKeysRandom {
                1
            } else {
                EVICTION_SAMPLE_ROUNDS
            };
            for _ in 0..sample_rounds {
                let mut candidates = Vec::with_capacity(EVICTION_SAMPLES);
                for _ in 0..(EVICTION_SAMPLES * 4) {
                    if candidates.len() == EVICTION_SAMPLES || self.keys.is_empty() {
                        break;
                    }
                    let index = self.next_random() as usize % self.keys.len();
                    let key = self.keys[index].clone();
                    let Some(last_access) = self.eligible_access(&key, protected, &victims, policy)
                    else {
                        continue;
                    };
                    if policy != Eviction::AllKeysRandom
                        && self.eviction_pool.iter().any(|(pooled, _)| pooled == &key)
                    {
                        continue;
                    }
                    if candidates.iter().any(|(sampled, _)| sampled == &key) {
                        continue;
                    }
                    candidates.push((key, last_access));
                }

                if policy == Eviction::AllKeysRandom {
                    let victim = candidates
                        .into_iter()
                        .next()
                        .or_else(|| {
                            (self.keys.len() > protected.len() + victims.len())
                                .then(|| self.oldest_eligible(protected, &victims, policy))
                                .flatten()
                        })?
                        .0;
                    let entry = self.map.get(&victim).expect("sampled key");
                    freed += self.accounted_entry_size(&victim, &entry.val);
                    victims.push(victim);
                    continue 'evict;
                }
                for candidate in candidates {
                    if !self
                        .eviction_pool
                        .iter()
                        .any(|(key, _)| key == &candidate.0)
                    {
                        self.eviction_pool.push(candidate);
                    }
                }
                self.eviction_pool
                    .sort_by_key(|(_, last_access)| *last_access);
                self.eviction_pool.truncate(EVICTION_POOL);
            }

            let victim = if self.eviction_pool.is_empty() {
                if self.keys.len() > protected.len() + victims.len() {
                    self.oldest_eligible(protected, &victims, policy)?.0
                } else {
                    return None;
                }
            } else {
                self.eviction_pool.remove(0).0
            };
            let entry = self.map.get(&victim).expect("sampled key");
            freed += self.accounted_entry_size(&victim, &entry.val);
            victims.push(victim);
        }
        Some(victims)
    }
}

/// Pads each shard to its own cache lines so neighbouring locks do not
/// false-share.
#[repr(align(128))]
struct Padded(Mutex<Shard>, AtomicU64, Notify);

pub(crate) struct ScriptShardMarker<'a> {
    store: &'a Store,
    shards: Vec<usize>,
    owner: u64,
}

impl Drop for ScriptShardMarker<'_> {
    fn drop(&mut self) {
        for &index in &self.shards {
            let shard = &self.store.shards[index];
            let _ = shard.1.compare_exchange(
                self.owner,
                0,
                std::sync::atomic::Ordering::Release,
                Relaxed,
            );
            shard.2.notify_waiters();
        }
    }
}

pub struct Store {
    shards: Box<[Padded]>,
    mask: usize,
    expired: AtomicU64,
    evicted: AtomicU64,
    keyspace_events: Arc<crate::notify::KeyspaceEvents>,
    maxmemory: AtomicUsize,
    eviction: AtomicU8,
    journal: Option<Arc<Journal>>,
    /// A replica never expires keys itself; see [`Store::set_replica`].
    replica: AtomicBool,
    blocked_clients: AtomicU64,
    blocked_served_total: AtomicU64,
    blocked_timeouts_total: AtomicU64,
    cluster_index_enabled: bool,
    tracking: TrackingHub,
    scan_cursors: Mutex<ScanCursorCache>,
}

struct MigrationKeyState {
    writers: usize,
    migrating: bool,
    changed: Arc<Notify>,
}

pub struct WritePermit<'a> {
    store: &'a Store,
    keys: Vec<Bytes>,
}

pub struct MigrationFence<'a> {
    store: &'a Store,
    key: Bytes,
}

impl MigrationKeyState {
    fn new() -> MigrationKeyState {
        MigrationKeyState {
            writers: 0,
            migrating: false,
            changed: Arc::new(Notify::new()),
        }
    }
}

impl MigrationFence<'_> {
    pub fn delete(&self, now: Instant) -> bool {
        let mut shard = self.store.lock(&self.key);
        let mut sink = EffectSink::Journal;
        let deleted = shard.del_key(self.store, &self.key, now, &mut sink);
        if deleted {
            sink.del(self.store, std::slice::from_ref(&self.key));
        }
        deleted
    }
}

impl Drop for WritePermit<'_> {
    fn drop(&mut self) {
        let mut locked = self.store.lock_many(&self.keys);
        for (index, key) in self.keys.iter().enumerate() {
            let shard = locked.shard(index);
            let remove = if let Some(entry) = shard.migrations.get_mut(key) {
                entry.writers -= 1;
                if entry.migrating && entry.writers == 0 {
                    entry.changed.notify_one();
                }
                entry.writers == 0 && !entry.migrating
            } else {
                false
            };
            if remove {
                shard.migrations.remove(key);
            }
        }
    }
}

impl Drop for MigrationFence<'_> {
    fn drop(&mut self) {
        let mut shard = self.store.lock(&self.key);
        let remove = if let Some(entry) = shard.migrations.get_mut(&self.key) {
            entry.migrating = false;
            entry.writers == 0
        } else {
            false
        };
        if remove {
            shard.migrations.remove(&self.key);
        }
    }
}

#[derive(Clone)]
enum BlockedOp {
    Pop {
        keys: Vec<Bytes>,
        side: ListSide,
        count: usize,
    },
    ZPop {
        keys: Vec<Bytes>,
        min: bool,
        count: usize,
    },
    Move {
        src: Bytes,
        dst: Bytes,
        from: ListSide,
        to: ListSide,
    },
    StreamRead {
        streams: Vec<(Bytes, StreamReadId)>,
        count: Option<usize>,
    },
    StreamGroupRead {
        keys: Vec<Bytes>,
        group: Bytes,
        consumer: Bytes,
        count: Option<usize>,
        noack: bool,
    },
}

#[derive(Clone, Copy)]
pub(crate) enum StreamReadId {
    After(crate::stream::StreamId),
    Latest,
    AtEnd,
}

pub(crate) type StreamReadEntries = Vec<(Bytes, Vec<crate::stream::StreamEntry>)>;

#[derive(Clone)]
pub enum BlockedReply {
    Pop(Bytes, Vec<Bytes>, bool),
    ZPop(Bytes, Vec<(Bytes, f64)>, bool),
    Move(Bytes, bool, bool),
    StreamRead(StreamReadEntries),
}

struct ListWaiter {
    op: BlockedOp,
    keys: Vec<Bytes>,
    claimed: AtomicBool,
    registered: AtomicBool,
    sender: Mutex<Option<oneshot::Sender<Result<BlockedReply, StoreError>>>>,
}

fn try_stream_read(
    txn: &mut Txn<'_>,
    op: &BlockedOp,
    now: Instant,
) -> Result<Option<BlockedReply>, StoreError> {
    let now_ms = clock().unix_ms(now);
    match op {
        BlockedOp::StreamRead { streams, count } => {
            let mut result = Vec::new();
            for (key, after) in streams {
                let rows = txn.with_stream(key, now, |stream| {
                    let Some(stream) = stream else {
                        return Vec::new();
                    };
                    let mut entries = match after {
                        StreamReadId::Latest => stream
                            .entries
                            .iter()
                            .next_back()
                            .map(|(id, fields)| vec![(*id, fields.clone())])
                            .unwrap_or_default(),
                        StreamReadId::After(id) => stream
                            .entries
                            .range((std::ops::Bound::Excluded(*id), std::ops::Bound::Unbounded))
                            .take(count.unwrap_or(usize::MAX))
                            .map(|(id, fields)| (*id, fields.clone()))
                            .collect(),
                        StreamReadId::AtEnd => Vec::new(),
                    };
                    if let Some(count) = count {
                        entries.truncate(*count);
                    }
                    entries
                })?;
                if !rows.is_empty() {
                    result.push((key.clone(), rows));
                }
            }
            Ok((!result.is_empty()).then_some(BlockedReply::StreamRead(result)))
        }
        BlockedOp::StreamGroupRead {
            keys,
            group,
            consumer,
            count,
            noack,
        } => {
            let mut result = Vec::new();
            for key in keys {
                let read = txn.with_stream(key, now, |stream| {
                    let Some(stream) = stream else {
                        return Err(StoreError::NoSuchKey);
                    };
                    let Some(group_state) = stream.groups.get(group) else {
                        return Err(StoreError::NoGroup);
                    };
                    let entries = stream
                        .entries
                        .range((
                            std::ops::Bound::Excluded(group_state.last_delivered),
                            std::ops::Bound::Unbounded,
                        ))
                        .take(count.unwrap_or(usize::MAX))
                        .map(|(id, fields)| (*id, fields.clone()))
                        .collect::<Vec<_>>();
                    let last_delivered = entries
                        .last()
                        .map_or(group_state.last_delivered, |(id, _)| *id);
                    let entries_read = group_state.entries_read_after_delivery(
                        entries.len(),
                        last_delivered,
                        stream.entries_added,
                        stream.last_id,
                        stream.max_deleted_id,
                    );
                    Ok((entries, last_delivered, entries_read))
                })??;
                if read.0.is_empty() {
                    continue;
                }
                let ids = read.0.iter().map(|(id, _)| *id).collect::<Vec<_>>();
                let delivery_ids = if *noack { &[][..] } else { &ids[..] };
                txn.stream_deliver(
                    key,
                    group,
                    consumer.clone(),
                    delivery_ids,
                    now_ms,
                    read.1,
                    read.2,
                    now,
                )?;
                result.push((key.clone(), read.0));
            }
            Ok((!result.is_empty()).then_some(BlockedReply::StreamRead(result)))
        }
        _ => unreachable!("stream read helper received another waiter operation"),
    }
}

struct WaiterGuard<'a> {
    store: &'a Store,
    waiter: Arc<ListWaiter>,
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        self.store.unregister_waiter(&self.waiter);
    }
}

enum EffectSink<'a> {
    Journal,
    Buffer(&'a mut Vec<Effect>),
}

impl EffectSink<'_> {
    fn stream(&mut self, store: &Store, effect: Effect) {
        match self {
            Self::Journal => store.log(|journal| journal.effect(effect)),
            Self::Buffer(effects) => effects.push(effect),
        }
    }

    fn set(&mut self, store: &Store, key: &[u8], val: &[u8], exp: Option<Instant>) {
        match self {
            Self::Journal => store.log(|journal| journal.set(key, val, exp)),
            Self::Buffer(effects) => effects.push(Effect::Set {
                key: Bytes::copy_from_slice(key),
                val: Bytes::copy_from_slice(val),
                exp: exp.map(|at| clock().unix_ms(at)),
            }),
        }
    }

    fn set_keep_ttl(&mut self, store: &Store, key: &[u8], val: &[u8]) {
        self.stream(
            store,
            Effect::SetKeepTtl {
                key: Bytes::copy_from_slice(key),
                val: Bytes::copy_from_slice(val),
            },
        );
    }

    fn set_range(&mut self, store: &Store, key: &[u8], offset: usize, data: &[u8]) {
        self.stream(
            store,
            Effect::SetRange {
                key: Bytes::copy_from_slice(key),
                offset,
                data: Bytes::copy_from_slice(data),
            },
        );
    }

    fn pfadd(&mut self, store: &Store, key: &Bytes, elements: &[Bytes]) {
        self.stream(
            store,
            Effect::PfAdd {
                key: key.clone(),
                elements: PfAddElements::from_slice(elements),
            },
        );
    }

    fn del<K: AsRef<[u8]>>(&mut self, store: &Store, keys: &[K]) {
        if keys.is_empty() {
            return;
        }
        match self {
            Self::Journal => store.log(|journal| journal.del(keys)),
            Self::Buffer(effects) => effects.push(Effect::Del(
                keys.iter()
                    .map(|key| Bytes::copy_from_slice(key.as_ref()))
                    .collect(),
            )),
        }
    }

    fn mset(&mut self, store: &Store, pairs: &[(Bytes, Bytes)]) {
        match self {
            Self::Journal => store.log(|journal| journal.mset(pairs)),
            Self::Buffer(effects) => effects.push(Effect::MSet(pairs.to_vec())),
        }
    }

    fn hset(&mut self, store: &Store, key: &[u8], fields: &[(Bytes, Bytes)]) {
        match self {
            Self::Journal => store.log(|journal| journal.hset(key, fields)),
            Self::Buffer(effects) => effects.push(Effect::HSet {
                key: Bytes::copy_from_slice(key),
                fields: fields.to_vec(),
            }),
        }
    }

    fn hdel(&mut self, store: &Store, key: &[u8], fields: &[Bytes]) {
        if fields.is_empty() {
            return;
        }
        match self {
            Self::Journal => store.log(|journal| journal.hdel(key, fields)),
            Self::Buffer(effects) => effects.push(Effect::HDel {
                key: Bytes::copy_from_slice(key),
                fields: fields.to_vec(),
            }),
        }
    }

    fn sadd(&mut self, store: &Store, key: &[u8], members: &[Bytes]) {
        if members.is_empty() {
            return;
        }
        match self {
            Self::Journal => store.log(|journal| journal.sadd(key, members)),
            Self::Buffer(effects) => {
                for chunk in members.chunks(1024) {
                    effects.push(Effect::SAdd {
                        key: Bytes::copy_from_slice(key),
                        members: chunk.to_vec(),
                    });
                }
            }
        }
    }

    fn srem(&mut self, store: &Store, key: &[u8], members: &[Bytes]) {
        if members.is_empty() {
            return;
        }
        match self {
            Self::Journal => store.log(|journal| journal.srem(key, members)),
            Self::Buffer(effects) => {
                for chunk in members.chunks(1024) {
                    effects.push(Effect::SRem {
                        key: Bytes::copy_from_slice(key),
                        members: chunk.to_vec(),
                    });
                }
            }
        }
    }

    fn zadd(&mut self, store: &Store, key: &[u8], entries: &[(f64, Bytes)]) {
        let journal_entries: Vec<_> = entries
            .iter()
            .map(|(score, member)| {
                (
                    Bytes::from(crate::zset::format_score(*score)),
                    member.clone(),
                )
            })
            .collect();
        match self {
            Self::Journal => store.log(|journal| journal.zadd(key, &journal_entries)),
            Self::Buffer(effects) => effects.push(Effect::ZAdd {
                key: Bytes::copy_from_slice(key),
                entries: journal_entries,
            }),
        }
    }

    fn zadd_members(&mut self, store: &Store, key: &[u8], entries: Vec<(Bytes, f64)>) {
        let journal_entries: Vec<_> = entries
            .into_iter()
            .map(|(member, score)| (Bytes::from(crate::zset::format_score(score)), member))
            .collect();
        match self {
            Self::Journal => store.log(|journal| journal.zadd(key, &journal_entries)),
            Self::Buffer(effects) => effects.push(Effect::ZAdd {
                key: Bytes::copy_from_slice(key),
                entries: journal_entries,
            }),
        }
    }

    fn zrem(&mut self, store: &Store, key: &[u8], members: &[Bytes]) {
        if members.is_empty() {
            return;
        }
        match self {
            Self::Journal => store.log(|journal| journal.zrem(key, members)),
            Self::Buffer(effects) => effects.push(Effect::ZRem {
                key: Bytes::copy_from_slice(key),
                members: members.to_vec(),
            }),
        }
    }

    fn list_push(&mut self, store: &Store, key: &[u8], values: &[Bytes], side: ListSide) {
        if values.is_empty() {
            return;
        }
        let left = side == ListSide::Left;
        match self {
            Self::Journal => store.log(|journal| journal.list_push(key, values, left)),
            Self::Buffer(effects) => effects.push(Effect::ListPush {
                key: Bytes::copy_from_slice(key),
                values: values.to_vec(),
                left,
            }),
        }
    }

    fn list_pop(&mut self, store: &Store, key: &[u8], count: usize, side: ListSide) {
        let left = side == ListSide::Left;
        match self {
            Self::Journal => store.log(|journal| journal.list_pop(key, count, left)),
            Self::Buffer(effects) => effects.push(Effect::ListPop {
                key: Bytes::copy_from_slice(key),
                count,
                left,
            }),
        }
    }

    fn list_set(&mut self, store: &Store, key: &[u8], index: i64, value: &Bytes) {
        match self {
            Self::Journal => store.log(|journal| journal.list_set(key, index, value)),
            Self::Buffer(effects) => effects.push(Effect::ListSet {
                key: Bytes::copy_from_slice(key),
                index,
                value: value.clone(),
            }),
        }
    }

    fn list_trim(&mut self, store: &Store, key: &[u8], start: i64, stop: i64) {
        match self {
            Self::Journal => store.log(|journal| journal.list_trim(key, start, stop)),
            Self::Buffer(effects) => effects.push(Effect::ListTrim {
                key: Bytes::copy_from_slice(key),
                start,
                stop,
            }),
        }
    }

    fn list_rem(&mut self, store: &Store, key: &[u8], count: i64, value: &[u8]) {
        match self {
            Self::Journal => store.log(|journal| journal.list_rem(key, count, value)),
            Self::Buffer(effects) => effects.push(Effect::ListRem {
                key: Bytes::copy_from_slice(key),
                count,
                value: Bytes::copy_from_slice(value),
            }),
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "List move variants share one helper that emits their paired pop and push effects."
    )]
    fn list_move(
        &mut self,
        store: &Store,
        src: &[u8],
        dst: &[u8],
        from: ListSide,
        to: ListSide,
        value: &Bytes,
        restore_exp: Option<u64>,
    ) {
        let from_left = from == ListSide::Left;
        let to_left = to == ListSide::Left;
        let mut effects = vec![
            Effect::ListPop {
                key: Bytes::copy_from_slice(src),
                count: 1,
                left: from_left,
            },
            Effect::ListPush {
                key: Bytes::copy_from_slice(dst),
                values: vec![value.clone()],
                left: to_left,
            },
        ];
        if let Some(exp) = restore_exp {
            effects.push(Effect::ExpireAt(Bytes::copy_from_slice(dst), exp));
        }
        match self {
            Self::Journal => store.log(|journal| journal.txn(&effects)),
            Self::Buffer(buffer) => buffer.extend(effects),
        }
    }

    fn expire_at(&mut self, store: &Store, key: &[u8], at: Instant) {
        match self {
            Self::Journal => store.log(|journal| journal.expire_at(key, at)),
            Self::Buffer(effects) => effects.push(Effect::ExpireAt(
                Bytes::copy_from_slice(key),
                clock().unix_ms(at),
            )),
        }
    }

    fn persist(&mut self, store: &Store, key: &[u8]) {
        match self {
            Self::Journal => store.log(|journal| journal.persist(key)),
            Self::Buffer(effects) => effects.push(Effect::Persist(Bytes::copy_from_slice(key))),
        }
    }

    fn flush(&mut self, store: &Store) {
        match self {
            Self::Journal => store.log(|journal| journal.flush()),
            Self::Buffer(effects) => effects.push(Effect::Flush),
        }
    }
}

impl Shard {
    /// Returns the live entry for `key`, deleting it first if it has expired.
    fn live(
        &mut self,
        key: &[u8],
        now: Instant,
        st: &Store,
        sink: &mut EffectSink<'_>,
    ) -> Option<&mut Entry> {
        if self.map.get(key).is_some_and(|e| e.dead(now)) {
            if st.replica.load(Relaxed) {
                return None;
            }
            self.remove(key);
            st.record_expired(key);
            sink.del(st, &[key]);
            return None;
        }
        self.map.get_mut(key)
    }

    fn get(
        &mut self,
        st: &Store,
        key: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Option<Bytes>, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(None);
        };
        entry.last_access = now;
        match &entry.val {
            Value::Str(val) => Ok(Some(val.clone())),
            Value::Hash(_) | Value::Set(_) | Value::List(_) | Value::ZSet(_) | Value::Stream(_) => {
                Err(StoreError::WrongType)
            }
        }
    }

    fn set(
        &mut self,
        st: &Store,
        key: Bytes,
        val: Bytes,
        opts: SetOpts,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<(bool, Option<Bytes>), StoreError> {
        let (old_value, old_exp, old_exists) = match self.live(&key, now, st, sink) {
            Some(entry) => {
                entry.last_access = now;
                let value = match &entry.val {
                    Value::Str(val) => Some(val.clone()),
                    Value::Hash(_)
                    | Value::Set(_)
                    | Value::List(_)
                    | Value::ZSet(_)
                    | Value::Stream(_) => None,
                };
                (value, entry.exp, true)
            }
            None => (None, None, false),
        };
        let ok = match opts.cond {
            Cond::Always => true,
            Cond::Nx => !old_exists,
            Cond::Xx => old_exists,
        };
        if ok {
            let exp = match opts.keep_ttl {
                true => old_exp,
                false => opts.expires_at,
            };
            if let Some(budget) = st.memory_budget() {
                let old_size = self
                    .map
                    .get(&key)
                    .map_or(0, |entry| self.accounted_entry_size(&key, &entry.val));
                let target_used = self
                    .used
                    .checked_sub(old_size)
                    .and_then(|used| {
                        used.checked_add(self.accounted_entry_size(&key, &Value::Str(val.clone())))
                    })
                    .ok_or(StoreError::Oom)?;
                let protected = [key.clone()];
                let victims = self
                    .eviction_plan(target_used, &protected, budget, st.eviction_policy())
                    .ok_or(StoreError::Oom)?;
                for victim in &victims {
                    self.remove(victim);
                }
                if !victims.is_empty() {
                    sink.del(st, &victims);
                    st.record_evicted(&victims);
                }
            }
            if opts.keep_ttl {
                sink.set_keep_ttl(st, &key, &val);
            } else {
                sink.set(st, &key, &val, exp);
            }
            self.insert(key, Value::Str(val), exp, now);
        }
        Ok((ok, old_value))
    }

    fn set_range(
        &mut self,
        st: &Store,
        key: &[u8],
        offset: usize,
        data: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<usize, StoreError> {
        let (old_value, exp) = match self.live(key, now, st, sink) {
            Some(entry) => {
                entry.last_access = now;
                match &entry.val {
                    Value::Str(value) => (value.clone(), entry.exp),
                    Value::Hash(_)
                    | Value::Set(_)
                    | Value::List(_)
                    | Value::ZSet(_)
                    | Value::Stream(_) => return Err(StoreError::WrongType),
                }
            }
            None => (Bytes::new(), None),
        };
        let end = offset
            .checked_add(data.len())
            .filter(|end| *end <= MAX_STRING_LEN)
            .ok_or(StoreError::StringTooLarge)?;
        if data.is_empty() {
            return Ok(old_value.len());
        }
        let new_len = old_value.len().max(end);
        let old_size = self
            .map
            .get(key)
            .map_or(0, |entry| self.accounted_entry_size(key, &entry.val));
        let overhead = ENTRY_OVERHEAD + usize::from(self.slot_keys.is_some()) * SLOT_INDEX_OVERHEAD;
        let new_size = key
            .len()
            .checked_add(new_len)
            .and_then(|size| size.checked_add(overhead))
            .ok_or(StoreError::Oom)?;
        let target_used = self
            .used
            .checked_sub(old_size)
            .and_then(|used| used.checked_add(new_size))
            .ok_or(StoreError::Oom)?;
        let victims = match st.memory_budget() {
            Some(budget) => self
                .eviction_plan(
                    target_used,
                    &[Bytes::copy_from_slice(key)],
                    budget,
                    st.eviction_policy(),
                )
                .ok_or(StoreError::Oom)?,
            None => Vec::new(),
        };

        let mut value = Vec::new();
        value
            .try_reserve_exact(new_len)
            .map_err(|_| StoreError::Oom)?;
        value.extend_from_slice(&old_value);
        value.resize(new_len, 0);
        value[offset..end].copy_from_slice(data);

        if !victims.is_empty() {
            sink.del(st, &victims);
            for victim in &victims {
                self.remove(victim);
            }
            st.record_evicted(&victims);
        }
        sink.set_range(st, key, offset, data);
        self.insert(
            Bytes::copy_from_slice(key),
            Value::Str(Bytes::from(value)),
            exp,
            now,
        );
        Ok(new_len)
    }

    fn set_ranges(
        &mut self,
        st: &Store,
        key: &[u8],
        ranges: &[(usize, Bytes)],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<usize, StoreError> {
        let (old_value, exp) = match self.live(key, now, st, sink) {
            Some(entry) => {
                entry.last_access = now;
                match &entry.val {
                    Value::Str(value) => (value.clone(), entry.exp),
                    Value::Hash(_)
                    | Value::Set(_)
                    | Value::List(_)
                    | Value::ZSet(_)
                    | Value::Stream(_) => return Err(StoreError::WrongType),
                }
            }
            None => (Bytes::new(), None),
        };
        let mut new_len = old_value.len();
        for (offset, data) in ranges {
            let end = offset
                .checked_add(data.len())
                .filter(|end| *end <= MAX_STRING_LEN)
                .ok_or(StoreError::StringTooLarge)?;
            if !data.is_empty() {
                new_len = new_len.max(end);
            }
        }
        if new_len == old_value.len() && ranges.iter().all(|(_, data)| data.is_empty()) {
            return Ok(new_len);
        }
        let old_size = self
            .map
            .get(key)
            .map_or(0, |entry| self.accounted_entry_size(key, &entry.val));
        let overhead = ENTRY_OVERHEAD + usize::from(self.slot_keys.is_some()) * SLOT_INDEX_OVERHEAD;
        let new_size = key
            .len()
            .checked_add(new_len)
            .and_then(|size| size.checked_add(overhead))
            .ok_or(StoreError::Oom)?;
        let target_used = self
            .used
            .checked_sub(old_size)
            .and_then(|used| used.checked_add(new_size))
            .ok_or(StoreError::Oom)?;
        let victims = match st.memory_budget() {
            Some(budget) => self
                .eviction_plan(
                    target_used,
                    &[Bytes::copy_from_slice(key)],
                    budget,
                    st.eviction_policy(),
                )
                .ok_or(StoreError::Oom)?,
            None => Vec::new(),
        };

        let mut value = Vec::new();
        value
            .try_reserve_exact(new_len)
            .map_err(|_| StoreError::Oom)?;
        value.extend_from_slice(&old_value);
        value.resize(new_len, 0);
        for (offset, data) in ranges {
            if !data.is_empty() {
                value[*offset..*offset + data.len()].copy_from_slice(data);
            }
        }

        if !victims.is_empty() {
            sink.del(st, &victims);
            for victim in &victims {
                self.remove(victim);
            }
            st.record_evicted(&victims);
        }
        for (offset, data) in ranges {
            if !data.is_empty() {
                sink.set_range(st, key, *offset, data);
            }
        }
        self.insert(
            Bytes::copy_from_slice(key),
            Value::Str(Bytes::from(value)),
            exp,
            now,
        );
        Ok(new_len)
    }

    fn pfadd(
        &mut self,
        st: &Store,
        key: &Bytes,
        elements: &[Bytes],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Result<bool, crate::hll::Error>, StoreError> {
        let (dense, updated, changed, exp) = match self.live(key, now, st, sink) {
            Some(entry) => {
                entry.last_access = now;
                let exp = entry.exp;
                match &mut entry.val {
                    Value::Str(value) => {
                        let encoding = match crate::hll::encoding(value) {
                            Ok(encoding) => encoding,
                            Err(error) => return Ok(Err(error)),
                        };
                        match encoding {
                            crate::hll::Encoding::Dense => {
                                let current = std::mem::take(value);
                                let (updated, changed) =
                                    crate::hll::add_dense_owned(current, elements);
                                *value = updated;
                                (true, None, changed, exp)
                            }
                            crate::hll::Encoding::Sparse => {
                                let (updated, changed, _) =
                                    match crate::hll::add_sparse(Some(value), elements) {
                                        Ok(result) => result,
                                        Err(error) => return Ok(Err(error)),
                                    };
                                (false, updated, changed, exp)
                            }
                        }
                    }
                    Value::Hash(_)
                    | Value::Set(_)
                    | Value::List(_)
                    | Value::ZSet(_)
                    | Value::Stream(_) => return Err(StoreError::WrongType),
                }
            }
            None => {
                let (updated, changed, _) = match crate::hll::add_sparse(None, elements) {
                    Ok(result) => result,
                    Err(error) => return Ok(Err(error)),
                };
                (false, updated, changed, None)
            }
        };

        if !changed {
            return Ok(Ok(false));
        }
        if dense {
            sink.pfadd(st, key, elements);
            self.bump_watch(key);
            return Ok(Ok(true));
        }
        let Some(updated) = updated else {
            return Ok(Err(crate::hll::Error::InvalidObject));
        };
        let old_size = self
            .map
            .get(key)
            .map_or(0, |entry| self.accounted_entry_size(key, &entry.val));
        let new_size = self.accounted_entry_size(key, &Value::Str(updated.clone()));
        let target_used = self
            .used
            .checked_sub(old_size)
            .and_then(|used| used.checked_add(new_size))
            .ok_or(StoreError::Oom)?;
        let victims = match st.memory_budget() {
            Some(budget) => self
                .eviction_plan(
                    target_used,
                    &[Bytes::copy_from_slice(key)],
                    budget,
                    st.eviction_policy(),
                )
                .ok_or(StoreError::Oom)?,
            None => Vec::new(),
        };
        if !victims.is_empty() {
            sink.del(st, &victims);
            for victim in &victims {
                self.remove(victim);
            }
            st.record_evicted(&victims);
        }
        sink.pfadd(st, key, elements);
        self.insert(Bytes::copy_from_slice(key), Value::Str(updated), exp, now);
        Ok(Ok(true))
    }

    fn cache_string(&mut self, key: &[u8], value: Bytes, now: Instant) -> Result<(), StoreError> {
        let entry = self.map.get(key).ok_or(StoreError::NoSuchKey)?;
        let exp = entry.exp;
        match &entry.val {
            Value::Str(current) if current.len() == value.len() => {}
            Value::Str(_) => return Err(StoreError::StringTooLarge),
            Value::Hash(_) | Value::Set(_) | Value::List(_) | Value::ZSet(_) | Value::Stream(_) => {
                return Err(StoreError::WrongType)
            }
        }
        self.insert(Bytes::copy_from_slice(key), Value::Str(value), exp, now);
        Ok(())
    }

    fn apply_set_range(&mut self, key: Bytes, offset: usize, data: &[u8], now: Instant) {
        if data.is_empty() {
            return;
        }
        let (old_value, exp) = match self.map.get(&key) {
            Some(entry) => match &entry.val {
                Value::Str(value) => (value.clone(), entry.exp),
                Value::Hash(_)
                | Value::Set(_)
                | Value::List(_)
                | Value::ZSet(_)
                | Value::Stream(_) => return,
            },
            _ => (Bytes::new(), None),
        };
        let Some(end) = offset.checked_add(data.len()) else {
            return;
        };
        if end > MAX_STRING_LEN {
            return;
        }
        let new_len = old_value.len().max(end);
        let mut value = Vec::new();
        if value.try_reserve_exact(new_len).is_err() {
            return;
        }
        value.extend_from_slice(&old_value);
        value.resize(new_len, 0);
        value[offset..end].copy_from_slice(data);
        self.insert(key, Value::Str(Bytes::from(value)), exp, now);
    }

    fn apply_set_keep_ttl(&mut self, key: Bytes, val: Bytes, now: Instant) {
        let exp = self.map.get(&key).and_then(|entry| entry.exp);
        self.insert(key, Value::Str(val), exp, now);
    }

    fn apply_pfadd(&mut self, key: &[u8], elements: &[Bytes], now: Instant) {
        let Some(entry) = self.map.get_mut(key) else {
            let Ok((Some(value), true, _)) = crate::hll::add_sparse(None, elements) else {
                return;
            };
            self.insert(Bytes::copy_from_slice(key), Value::Str(value), None, now);
            return;
        };
        entry.last_access = now;
        let changed = match &mut entry.val {
            Value::Str(value) => match crate::hll::encoding(value) {
                Ok(crate::hll::Encoding::Dense) => {
                    let current = std::mem::take(value);
                    let (updated, changed) = crate::hll::add_dense_owned(current, elements);
                    *value = updated;
                    changed
                }
                Ok(crate::hll::Encoding::Sparse) => {
                    let Ok((Some(updated), true, _)) =
                        crate::hll::add_sparse(Some(value), elements)
                    else {
                        return;
                    };
                    *value = updated;
                    true
                }
                Err(_) => return,
            },
            Value::Hash(_) | Value::Set(_) | Value::List(_) | Value::ZSet(_) | Value::Stream(_) => {
                return
            }
        };
        if changed {
            self.bump_watch(key);
        }
    }

    fn incr_by(
        &mut self,
        st: &Store,
        key: &[u8],
        delta: i64,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<i64, StoreError> {
        let (cur, exp) = match self.live(key, now, st, sink) {
            Some(entry) => {
                entry.last_access = now;
                (
                    parse_i64(match &entry.val {
                        Value::Str(val) => val,
                        Value::Hash(_)
                        | Value::Set(_)
                        | Value::List(_)
                        | Value::ZSet(_)
                        | Value::Stream(_) => return Err(StoreError::WrongType),
                    })
                    .ok_or(StoreError::NotInteger)?,
                    entry.exp,
                )
            }
            None => (0, None),
        };
        let next = cur.checked_add(delta).ok_or(StoreError::Overflow)?;
        let val = Bytes::copy_from_slice(itoa::Buffer::new().format(next).as_bytes());
        if let Some(budget) = st.memory_budget() {
            let old_size = self
                .map
                .get(key)
                .map_or(0, |entry| self.accounted_entry_size(key, &entry.val));
            let target_used = self
                .used
                .checked_sub(old_size)
                .and_then(|used| {
                    used.checked_add(self.accounted_entry_size(key, &Value::Str(val.clone())))
                })
                .ok_or(StoreError::Oom)?;
            let protected = [Bytes::copy_from_slice(key)];
            let victims = self
                .eviction_plan(target_used, &protected, budget, st.eviction_policy())
                .ok_or(StoreError::Oom)?;
            for victim in &victims {
                self.remove(victim);
            }
            if !victims.is_empty() {
                sink.del(st, &victims);
                st.record_evicted(&victims);
            }
        }
        sink.set(st, key, &val, exp);
        match self.map.get(key) {
            Some(_) => self.replace_value(key, Value::Str(val), now),
            None => self.insert(Bytes::copy_from_slice(key), Value::Str(val), exp, now),
        }
        Ok(next)
    }

    fn key_type(
        &mut self,
        st: &Store,
        key: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Option<ValueType> {
        let entry = self.live(key, now, st, sink)?;
        entry.last_access = now;
        Some(match &entry.val {
            Value::Str(_) => ValueType::String,
            Value::Hash(_) => ValueType::Hash,
            Value::Set(_) => ValueType::Set,
            Value::List(_) => ValueType::List,
            Value::ZSet(_) => ValueType::ZSet,
            Value::Stream(_) => ValueType::Stream,
        })
    }

    fn hget(
        &mut self,
        st: &Store,
        key: &[u8],
        field: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Option<Bytes>, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(None);
        };
        entry.last_access = now;
        match &entry.val {
            Value::Hash(fields) => Ok(fields.get(field).cloned()),
            Value::Str(_) | Value::Set(_) | Value::List(_) | Value::ZSet(_) | Value::Stream(_) => {
                Err(StoreError::WrongType)
            }
        }
    }

    fn hmget(
        &mut self,
        st: &Store,
        key: &[u8],
        wanted: &[Bytes],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Vec<Option<Bytes>>, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(vec![None; wanted.len()]);
        };
        entry.last_access = now;
        match &entry.val {
            Value::Hash(fields) => Ok(wanted
                .iter()
                .map(|field| fields.get(field).cloned())
                .collect()),
            Value::Str(_) | Value::Set(_) | Value::List(_) | Value::ZSet(_) | Value::Stream(_) => {
                Err(StoreError::WrongType)
            }
        }
    }

    fn hgetall(
        &mut self,
        st: &Store,
        key: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Vec<(Bytes, Bytes)>, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(Vec::new());
        };
        entry.last_access = now;
        match &entry.val {
            Value::Hash(fields) => Ok(fields
                .iter()
                .map(|(field, val)| (field.clone(), val.clone()))
                .collect()),
            Value::Str(_) | Value::Set(_) | Value::List(_) | Value::ZSet(_) | Value::Stream(_) => {
                Err(StoreError::WrongType)
            }
        }
    }

    fn hlen(
        &mut self,
        st: &Store,
        key: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<usize, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(0);
        };
        entry.last_access = now;
        match &entry.val {
            Value::Hash(fields) => Ok(fields.len()),
            Value::Str(_) | Value::Set(_) | Value::List(_) | Value::ZSet(_) | Value::Stream(_) => {
                Err(StoreError::WrongType)
            }
        }
    }

    fn hexists(
        &mut self,
        st: &Store,
        key: &[u8],
        field: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<bool, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(false);
        };
        entry.last_access = now;
        match &entry.val {
            Value::Hash(fields) => Ok(fields.contains_key(field)),
            Value::Str(_) | Value::Set(_) | Value::List(_) | Value::ZSet(_) | Value::Stream(_) => {
                Err(StoreError::WrongType)
            }
        }
    }

    fn hset(
        &mut self,
        st: &Store,
        key: Bytes,
        fields: Vec<(Bytes, Bytes)>,
        only_new: bool,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<(i64, bool), StoreError> {
        if fields.is_empty() {
            return Ok((0, false));
        }
        let mut changes = HashMap::with_capacity(fields.len());
        for (field, val) in &fields {
            changes.insert(field.clone(), val.clone());
        }

        let mut added_fields = 0usize;
        let mut seen = HashSet::with_capacity(fields.len());
        let (exists, add, subtract) = match self.live(&key, now, st, sink) {
            Some(entry) => {
                entry.last_access = now;
                let Value::Hash(current) = &entry.val else {
                    return Err(StoreError::WrongType);
                };
                if only_new
                    && fields
                        .first()
                        .is_some_and(|(field, _)| current.contains_key(field))
                {
                    return Ok((0, false));
                }
                let mut add = 0usize;
                let mut subtract = 0usize;
                for (field, _) in &fields {
                    if !current.contains_key(field) && seen.insert(field.clone()) {
                        added_fields += 1;
                    }
                }
                for (field, val) in &changes {
                    if let Some(old) = current.get(field) {
                        if val.len() >= old.len() {
                            add = add.saturating_add(val.len() - old.len());
                        } else {
                            subtract = subtract.saturating_add(old.len() - val.len());
                        }
                    } else {
                        add = add.saturating_add(field.len() + val.len() + FIELD_OVERHEAD);
                    }
                }
                (true, add, subtract)
            }
            None => {
                for (field, _) in &fields {
                    if seen.insert(field.clone()) {
                        added_fields += 1;
                    }
                }
                let add = key.len()
                    + ENTRY_OVERHEAD
                    + usize::from(self.slot_keys.is_some()) * SLOT_INDEX_OVERHEAD
                    + changes
                        .iter()
                        .map(|(field, val)| field.len() + val.len() + FIELD_OVERHEAD)
                        .sum::<usize>();
                (false, add, 0)
            }
        };
        let target_used = self
            .used
            .checked_sub(subtract)
            .and_then(|used| used.checked_add(add))
            .ok_or(StoreError::Oom)?;
        let victims = if let Some(budget) = st.memory_budget() {
            self.eviction_plan(
                target_used,
                std::slice::from_ref(&key),
                budget,
                st.eviction_policy(),
            )
            .ok_or(StoreError::Oom)?
        } else {
            Vec::new()
        };
        for victim in &victims {
            self.remove(victim);
        }
        if !victims.is_empty() {
            sink.del(st, &victims);
            st.record_evicted(&victims);
        }
        sink.hset(st, &key, &fields);
        if exists {
            if let Value::Hash(current) = &mut self.map.get_mut(&key).expect("live hash").val {
                current.extend(changes);
            }
            self.used = target_used;
            self.map.get_mut(&key).expect("live hash").last_access = now;
            self.bump_watch(&key);
        } else {
            self.insert(key, Value::Hash(changes), None, now);
        }
        Ok((added_fields as i64, true))
    }

    fn hdel(
        &mut self,
        st: &Store,
        key: &[u8],
        wanted: &[Bytes],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<i64, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(0);
        };
        entry.last_access = now;
        let Value::Hash(fields) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let mut seen = HashSet::with_capacity(wanted.len());
        let removed: Vec<Bytes> = wanted
            .iter()
            .filter(|field| fields.contains_key(*field) && seen.insert((*field).clone()))
            .cloned()
            .collect();
        if removed.is_empty() {
            return Ok(0);
        }
        let empty = removed.len() == fields.len();
        sink.hdel(st, key, &removed);
        if empty {
            self.remove(key);
        } else {
            let entry = self.map.get_mut(key).expect("live hash");
            let Value::Hash(fields) = &mut entry.val else {
                unreachable!("hash type changed while shard was locked");
            };
            for field in &removed {
                if let Some(val) = fields.remove(field) {
                    self.used -= field.len() + val.len() + FIELD_OVERHEAD;
                }
            }
            entry.last_access = now;
            self.bump_watch(key);
        }
        Ok(removed.len() as i64)
    }

    fn with_set<T>(
        &mut self,
        st: &Store,
        key: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
        f: impl FnOnce(&HashSet<Bytes>) -> T,
    ) -> Result<Option<T>, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(None);
        };
        entry.last_access = now;
        match &entry.val {
            Value::Set(members) => Ok(Some(f(members))),
            _ => Err(StoreError::WrongType),
        }
    }

    fn sadd(
        &mut self,
        st: &Store,
        key: Bytes,
        wanted: &[Bytes],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<i64, StoreError> {
        if wanted.is_empty() {
            return Ok(0);
        }
        let mut seen = HashSet::with_capacity(wanted.len());
        let mut additions = Vec::new();
        let exists = match self.live(&key, now, st, sink) {
            Some(entry) => {
                entry.last_access = now;
                let Value::Set(members) = &entry.val else {
                    return Err(StoreError::WrongType);
                };
                additions.extend(
                    wanted
                        .iter()
                        .filter(|member| {
                            !members.contains(*member) && seen.insert((*member).clone())
                        })
                        .cloned(),
                );
                true
            }
            None => {
                additions.extend(
                    wanted
                        .iter()
                        .filter(|member| seen.insert((*member).clone()))
                        .cloned(),
                );
                false
            }
        };
        if additions.is_empty() {
            return Ok(0);
        }
        let added = additions.len();
        let member_bytes = additions
            .iter()
            .try_fold(0usize, |size, member| {
                size.checked_add(member.len())?.checked_add(FIELD_OVERHEAD)
            })
            .ok_or(StoreError::Oom)?;
        let extra = if exists {
            member_bytes
        } else {
            key.len()
                .checked_add(ENTRY_OVERHEAD)
                .and_then(|size| {
                    size.checked_add(usize::from(self.slot_keys.is_some()) * SLOT_INDEX_OVERHEAD)
                })
                .and_then(|size| size.checked_add(member_bytes))
                .ok_or(StoreError::Oom)?
        };
        let target_used = self.used.checked_add(extra).ok_or(StoreError::Oom)?;
        let victims = if let Some(budget) = st.memory_budget() {
            self.eviction_plan(
                target_used,
                std::slice::from_ref(&key),
                budget,
                st.eviction_policy(),
            )
            .ok_or(StoreError::Oom)?
        } else {
            Vec::new()
        };
        for victim in &victims {
            self.remove(victim);
        }
        if !victims.is_empty() {
            sink.del(st, &victims);
            st.record_evicted(&victims);
        }
        sink.sadd(st, &key, &additions);
        if exists {
            let entry = self.map.get_mut(&key).expect("live set");
            let Value::Set(members) = &mut entry.val else {
                unreachable!("set type changed while shard was locked");
            };
            members.extend(additions);
            entry.last_access = now;
            self.used += member_bytes;
            self.bump_watch(&key);
        } else {
            self.insert(key, Value::Set(additions.into_iter().collect()), None, now);
        }
        Ok(added as i64)
    }

    fn srem(
        &mut self,
        st: &Store,
        key: &[u8],
        wanted: &[Bytes],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<i64, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(0);
        };
        entry.last_access = now;
        let Value::Set(members) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let mut seen = HashSet::with_capacity(wanted.len());
        let removed: Vec<_> = wanted
            .iter()
            .filter(|member| members.contains(*member) && seen.insert((*member).clone()))
            .cloned()
            .collect();
        if removed.is_empty() {
            return Ok(0);
        }
        sink.srem(st, key, &removed);
        if removed.len() == members.len() {
            self.remove(key);
        } else {
            let entry = self.map.get_mut(key).expect("set exists");
            let Value::Set(members) = &mut entry.val else {
                unreachable!("set type changed while shard was locked");
            };
            for member in &removed {
                members.remove(member);
                self.used -= member.len() + FIELD_OVERHEAD;
            }
            entry.last_access = now;
            self.bump_watch(key);
        }
        Ok(removed.len() as i64)
    }

    fn sismember(
        &mut self,
        st: &Store,
        key: &[u8],
        member: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<bool, StoreError> {
        Ok(self
            .with_set(st, key, now, sink, |members| members.contains(member))?
            .unwrap_or(false))
    }

    fn smembers(
        &mut self,
        st: &Store,
        key: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Vec<Bytes>, StoreError> {
        let mut members = self
            .with_set(st, key, now, sink, |members| {
                members.iter().cloned().collect::<Vec<_>>()
            })?
            .unwrap_or_default();
        members.sort_unstable();
        Ok(members)
    }

    fn scard(
        &mut self,
        st: &Store,
        key: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<usize, StoreError> {
        Ok(self
            .with_set(st, key, now, sink, HashSet::len)?
            .unwrap_or_default())
    }

    fn spop(
        &mut self,
        st: &Store,
        key: &[u8],
        count: usize,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Vec<Bytes>, StoreError> {
        let mut members = self.smembers(st, key, now, sink)?;
        let count = count.min(members.len());
        for index in 0..count {
            let selected = index + (self.next_random() as usize % (members.len() - index));
            members.swap(index, selected);
        }
        let popped = members.into_iter().take(count).collect::<Vec<_>>();
        if !popped.is_empty() {
            self.srem(st, key, &popped, now, sink)?;
        }
        Ok(popped)
    }

    fn srandmember(
        &mut self,
        st: &Store,
        key: &[u8],
        count: i64,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Vec<Bytes>, StoreError> {
        let mut members = self.smembers(st, key, now, sink)?;
        if members.is_empty() || count == 0 {
            return Ok(Vec::new());
        }
        if count < 0 {
            let count = count.unsigned_abs().min(100_000) as usize;
            return Ok((0..count)
                .map(|_| members[self.next_random() as usize % members.len()].clone())
                .collect());
        }
        let count = (count as usize).min(members.len());
        for index in 0..count {
            let selected = index + (self.next_random() as usize % (members.len() - index));
            members.swap(index, selected);
        }
        members.truncate(count);
        Ok(members)
    }

    fn with_zset<T>(
        &mut self,
        st: &Store,
        key: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
        f: impl FnOnce(&ZSet) -> T,
    ) -> Result<Option<T>, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(None);
        };
        entry.last_access = now;
        match &entry.val {
            Value::ZSet(zset) => Ok(Some(f(zset))),
            _ => Err(StoreError::WrongType),
        }
    }

    fn zadd(
        &mut self,
        st: &Store,
        key: Bytes,
        pairs: &[(f64, Bytes)],
        options: ZAddOptions,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<ZAddResult, StoreError> {
        let exists = match self.live(&key, now, st, sink) {
            Some(entry) => {
                entry.last_access = now;
                if !matches!(&entry.val, Value::ZSet(_)) {
                    return Err(StoreError::WrongType);
                }
                true
            }
            None => false,
        };
        let mut simulated = HashMap::<Bytes, Option<f64>>::with_capacity(pairs.len());
        let mut applied = Vec::with_capacity(pairs.len());
        let mut result = ZAddResult::default();
        for (input_score, member) in pairs {
            let old_score = simulated.get(member).copied().unwrap_or_else(|| {
                self.map.get(&key).and_then(|entry| match &entry.val {
                    Value::ZSet(zset) => zset.score(member),
                    _ => None,
                })
            });
            let score = if options.incr {
                old_score.unwrap_or(0.0) + input_score
            } else {
                *input_score
            };
            if score.is_nan() {
                return Err(StoreError::ZsetNan);
            }
            let score = crate::zset::normalize_score(score);
            let allowed = match old_score {
                None => !options.xx,
                Some(_old) if options.nx => false,
                Some(old) if options.gt => score > old,
                Some(old) if options.lt => score < old,
                Some(_) => true,
            };
            if !allowed {
                if options.incr {
                    result.incremented = None;
                }
                continue;
            }
            if old_score.is_none() {
                result.added += 1;
            }
            if old_score.map_or(true, |old| old.to_bits() != score.to_bits()) {
                result.changed += 1;
                applied.push((score, member.clone()));
            }
            simulated.insert(member.clone(), Some(score));
            if options.incr {
                result.incremented = Some(score);
            }
        }
        if applied.is_empty() {
            return Ok(result);
        }

        let mut extra = 0usize;
        let mut new_members = HashSet::new();
        for (_, member) in &applied {
            if self
                .map
                .get(&key)
                .and_then(|entry| match &entry.val {
                    Value::ZSet(zset) => zset.score(member),
                    _ => None,
                })
                .is_none()
                && new_members.insert(member.clone())
            {
                extra = extra
                    .checked_add(member.len() + ZSET_OVERHEAD)
                    .ok_or(StoreError::Oom)?;
            }
        }
        if !exists {
            extra = extra
                .checked_add(
                    key.len()
                        + ENTRY_OVERHEAD
                        + usize::from(self.slot_keys.is_some()) * SLOT_INDEX_OVERHEAD,
                )
                .ok_or(StoreError::Oom)?;
        }
        let target_used = self.used.checked_add(extra).ok_or(StoreError::Oom)?;
        let victims = if let Some(budget) = st.memory_budget() {
            self.eviction_plan(
                target_used,
                std::slice::from_ref(&key),
                budget,
                st.eviction_policy(),
            )
            .ok_or(StoreError::Oom)?
        } else {
            Vec::new()
        };
        for victim in &victims {
            self.remove(victim);
        }
        if !victims.is_empty() {
            sink.del(st, &victims);
            st.record_evicted(&victims);
        }
        sink.zadd(st, &key, &applied);
        if exists {
            let entry = self.map.get_mut(&key).expect("live sorted set");
            let Value::ZSet(zset) = &mut entry.val else {
                unreachable!("sorted-set type changed while shard was locked");
            };
            for (score, member) in applied {
                zset.insert(score, member);
            }
            entry.last_access = now;
            self.used = target_used;
            self.bump_watch(&key);
        } else {
            let mut zset = ZSet::new();
            for (score, member) in applied {
                zset.insert(score, member);
            }
            self.insert(key, Value::ZSet(zset), None, now);
        }
        Ok(result)
    }

    fn replace_zset(
        &mut self,
        st: &Store,
        key: Bytes,
        values: Vec<(Bytes, f64)>,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<(), StoreError> {
        if values.is_empty() {
            return Ok(());
        }
        let index_overhead = usize::from(self.slot_keys.is_some()) * SLOT_INDEX_OVERHEAD;
        let mut extra = key
            .len()
            .checked_add(ENTRY_OVERHEAD)
            .and_then(|size| size.checked_add(index_overhead))
            .ok_or(StoreError::Oom)?;
        for (member, _) in &values {
            extra = extra
                .checked_add(member.len())
                .and_then(|size| size.checked_add(ZSET_OVERHEAD))
                .ok_or(StoreError::Oom)?;
        }
        let target_used = self.used.checked_add(extra).ok_or(StoreError::Oom)?;
        let victims = if let Some(budget) = st.memory_budget() {
            self.eviction_plan(
                target_used,
                std::slice::from_ref(&key),
                budget,
                st.eviction_policy(),
            )
            .ok_or(StoreError::Oom)?
        } else {
            Vec::new()
        };
        if !victims.is_empty() {
            sink.del(st, &victims);
            for victim in &victims {
                self.remove(victim);
            }
            st.record_evicted(&victims);
        }
        let effect_entries = values
            .iter()
            .map(|(member, score)| (member.clone(), *score))
            .collect::<Vec<_>>();
        let zset = ZSet::from_sorted(values);
        sink.zadd_members(st, &key, effect_entries);
        self.insert(key, Value::ZSet(zset), None, now);
        Ok(())
    }

    fn zrem(
        &mut self,
        st: &Store,
        key: &[u8],
        wanted: &[Bytes],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<i64, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(0);
        };
        entry.last_access = now;
        let Value::ZSet(zset) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let mut seen = HashSet::with_capacity(wanted.len());
        let removed: Vec<_> = wanted
            .iter()
            .filter(|member| zset.score(member).is_some() && seen.insert((*member).clone()))
            .cloned()
            .collect();
        if removed.is_empty() {
            return Ok(0);
        }
        sink.zrem(st, key, &removed);
        let empty = removed.len() == zset.len();
        let removed_size: usize = removed
            .iter()
            .map(|member| member.len() + ZSET_OVERHEAD)
            .sum();
        if empty {
            self.remove(key);
        } else {
            let entry = self.map.get_mut(key).expect("sorted set exists");
            let Value::ZSet(zset) = &mut entry.val else {
                unreachable!("sorted-set type changed while shard was locked");
            };
            for member in &removed {
                zset.remove_member(member);
            }
            entry.last_access = now;
            self.used -= removed_size;
            self.bump_watch(key);
        }
        Ok(removed.len() as i64)
    }

    fn zpop(
        &mut self,
        st: &Store,
        key: &[u8],
        count: usize,
        min: bool,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Vec<(Bytes, f64)>, StoreError> {
        let values = self.with_zset(st, key, now, sink, |zset| {
            let count = count.min(zset.len());
            (0..count)
                .filter_map(|offset| {
                    let rank = if min {
                        offset as u32
                    } else {
                        (zset.len() - 1 - offset) as u32
                    };
                    zset.by_rank(rank)
                })
                .collect::<Vec<_>>()
        })?;
        let values = values.unwrap_or_default();
        if !values.is_empty() {
            let members: Vec<_> = values.iter().map(|(member, _)| member.clone()).collect();
            self.zrem(st, key, &members, now, sink)?;
        }
        Ok(values)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "Push variants share one journal-aware mutation path for both list ends."
    )]
    fn list_push(
        &mut self,
        st: &Store,
        key: Bytes,
        values: Vec<Bytes>,
        side: ListSide,
        only_existing: bool,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Option<usize>, StoreError> {
        let extra = values.iter().try_fold(0usize, |size, value| {
            size.checked_add(value.len())?
                .checked_add(LIST_ELEMENT_OVERHEAD)
        });
        let extra = extra.ok_or(StoreError::Oom)?;
        let exists = match self.live(&key, now, st, sink) {
            Some(entry) => {
                entry.last_access = now;
                if !matches!(&entry.val, Value::List(_)) {
                    return Err(StoreError::WrongType);
                }
                true
            }
            None if only_existing => return Ok(None),
            None => false,
        };
        if values.is_empty() {
            return Ok(Some(self.map.get(&key).map_or(
                0,
                |entry| match &entry.val {
                    Value::List(elements) => elements.len(),
                    _ => 0,
                },
            )));
        }
        let add = if exists {
            extra
        } else {
            key.len()
                .checked_add(ENTRY_OVERHEAD)
                .and_then(|size| {
                    size.checked_add(usize::from(self.slot_keys.is_some()) * SLOT_INDEX_OVERHEAD)
                })
                .and_then(|size| size.checked_add(extra))
                .ok_or(StoreError::Oom)?
        };
        let target_used = self.used.checked_add(add).ok_or(StoreError::Oom)?;
        let victims = if let Some(budget) = st.memory_budget() {
            self.eviction_plan(
                target_used,
                std::slice::from_ref(&key),
                budget,
                st.eviction_policy(),
            )
            .ok_or(StoreError::Oom)?
        } else {
            Vec::new()
        };
        if !victims.is_empty() {
            sink.del(st, &victims);
            for victim in &victims {
                self.remove(victim);
            }
            st.record_evicted(&victims);
        }
        sink.list_push(st, &key, &values, side);
        let len = if exists {
            let entry = self.map.get_mut(&key).expect("live list");
            let Value::List(elements) = &mut entry.val else {
                unreachable!("list type changed while shard was locked");
            };
            for value in values {
                match side {
                    ListSide::Left => elements.push_front(value),
                    ListSide::Right => elements.push_back(value),
                }
            }
            entry.last_access = now;
            self.used += extra;
            elements.len()
        } else {
            let mut elements = VecDeque::with_capacity(values.len());
            for value in values {
                match side {
                    ListSide::Left => elements.push_front(value),
                    ListSide::Right => elements.push_back(value),
                }
            }
            let len = elements.len();
            self.insert(key.clone(), Value::List(elements), None, now);
            len
        };
        if exists {
            self.bump_watch(&key);
        }
        Ok(Some(len))
    }

    fn list_pop(
        &mut self,
        st: &Store,
        key: &[u8],
        count: usize,
        side: ListSide,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Option<Vec<Bytes>>, StoreError> {
        let (len, values, removed_size) = {
            let Some(entry) = self.live(key, now, st, sink) else {
                return Ok(None);
            };
            entry.last_access = now;
            let Value::List(elements) = &entry.val else {
                return Err(StoreError::WrongType);
            };
            let actual = count.min(elements.len());
            let values = match side {
                ListSide::Left => elements.iter().take(actual).cloned().collect::<Vec<_>>(),
                ListSide::Right => elements
                    .iter()
                    .rev()
                    .take(actual)
                    .cloned()
                    .collect::<Vec<_>>(),
            };
            let removed_size: usize = values
                .iter()
                .map(|value| value.len() + LIST_ELEMENT_OVERHEAD)
                .sum();
            (elements.len(), values, removed_size)
        };
        if values.is_empty() {
            return Ok(Some(values));
        }
        sink.list_pop(st, key, count, side);
        if values.len() == len {
            self.remove(key);
        } else {
            let entry = self.map.get_mut(key).expect("live list");
            let Value::List(elements) = &mut entry.val else {
                unreachable!("list type changed while shard was locked");
            };
            for _ in 0..values.len() {
                match side {
                    ListSide::Left => {
                        elements.pop_front();
                    }
                    ListSide::Right => {
                        elements.pop_back();
                    }
                }
            }
            entry.last_access = now;
            self.used -= removed_size;
            self.bump_watch(key);
        }
        Ok(Some(values))
    }

    fn list_insert(
        &mut self,
        st: &Store,
        key: Bytes,
        args: ListInsertArgs<'_>,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Option<usize>, StoreError> {
        let position = {
            let Some(entry) = self.live(&key, now, st, sink) else {
                return Ok(None);
            };
            entry.last_access = now;
            let Value::List(elements) = &entry.val else {
                return Err(StoreError::WrongType);
            };
            let Some(position) = elements.iter().position(|item| item.as_ref() == args.pivot)
            else {
                return Ok(Some(0));
            };
            position + usize::from(!args.before)
        };
        let extra = args
            .value
            .len()
            .checked_add(LIST_ELEMENT_OVERHEAD)
            .ok_or(StoreError::Oom)?;
        let target_used = self.used.checked_add(extra).ok_or(StoreError::Oom)?;
        let victims = if let Some(budget) = st.memory_budget() {
            self.eviction_plan(
                target_used,
                std::slice::from_ref(&key),
                budget,
                st.eviction_policy(),
            )
            .ok_or(StoreError::Oom)?
        } else {
            Vec::new()
        };
        if !victims.is_empty() {
            sink.del(st, &victims);
            for victim in &victims {
                self.remove(victim);
            }
            st.record_evicted(&victims);
        }
        sink.stream(
            st,
            Effect::ListInsert {
                key: key.clone(),
                before: args.before,
                pivot: Bytes::copy_from_slice(args.pivot),
                value: args.value.clone(),
            },
        );
        let list_len = {
            let entry = self.map.get_mut(&key).expect("live list");
            let Value::List(elements) = &mut entry.val else {
                unreachable!("list type changed while its shard was locked");
            };
            elements.insert(position, args.value);
            entry.last_access = now;
            elements.len()
        };
        self.used = target_used;
        self.bump_watch(&key);
        Ok(Some(list_len))
    }

    fn list_len(
        &mut self,
        st: &Store,
        key: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<usize, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(0);
        };
        entry.last_access = now;
        match &entry.val {
            Value::List(elements) => Ok(elements.len()),
            _ => Err(StoreError::WrongType),
        }
    }

    fn list_range(
        &mut self,
        st: &Store,
        key: &[u8],
        start: i64,
        stop: i64,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Vec<Bytes>, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(Vec::new());
        };
        entry.last_access = now;
        let Value::List(elements) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let Some((first, last)) = list_range_bounds(start, stop, elements.len()) else {
            return Ok(Vec::new());
        };
        Ok(elements
            .iter()
            .skip(first)
            .take(last - first + 1)
            .cloned()
            .collect())
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "The shard operation carries LPOS scan bounds and its transaction context."
    )]
    fn list_positions(
        &mut self,
        st: &Store,
        key: &[u8],
        element: &[u8],
        rank: i64,
        count: Option<usize>,
        maxlen: Option<usize>,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Vec<i64>, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(Vec::new());
        };
        entry.last_access = now;
        let Value::List(elements) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let examined = maxlen.unwrap_or(usize::MAX).min(elements.len());
        let reverse = rank < 0;
        let rank = usize::try_from(rank.unsigned_abs()).unwrap_or(usize::MAX);
        let skip = rank.saturating_sub(1);
        let result_limit = match count {
            Some(0) => None,
            Some(count) => Some(count),
            None => Some(1),
        };
        let mut positions = Vec::with_capacity(result_limit.unwrap_or(examined).min(examined));
        let mut matched = 0;
        if reverse {
            let len = elements.len();
            for (offset, value) in elements.iter().rev().take(examined).enumerate() {
                if value.as_ref() != element {
                    continue;
                }
                if matched < skip {
                    matched += 1;
                    continue;
                }
                positions.push((len - 1 - offset) as i64);
                if result_limit.is_some_and(|limit| positions.len() >= limit) {
                    break;
                }
            }
        } else {
            for (index, value) in elements.iter().take(examined).enumerate() {
                if value.as_ref() != element {
                    continue;
                }
                if matched < skip {
                    matched += 1;
                    continue;
                }
                positions.push(index as i64);
                if result_limit.is_some_and(|limit| positions.len() >= limit) {
                    break;
                }
            }
        }
        Ok(positions)
    }

    fn list_index(
        &mut self,
        st: &Store,
        key: &[u8],
        index: i64,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Option<Bytes>, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(None);
        };
        entry.last_access = now;
        let Value::List(elements) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        Ok(normalize_list_index(index, elements.len()).and_then(|i| elements.get(i).cloned()))
    }

    fn list_set(
        &mut self,
        st: &Store,
        key: &[u8],
        index: i64,
        value: Bytes,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<(), StoreError> {
        let position = {
            let Some(entry) = self.live(key, now, st, sink) else {
                return Err(StoreError::NoSuchKey);
            };
            entry.last_access = now;
            let Value::List(elements) = &entry.val else {
                return Err(StoreError::WrongType);
            };
            normalize_list_index(index, elements.len()).ok_or(StoreError::IndexOutOfRange)?
        };
        let old_size = match &self.map.get(key).expect("live list").val {
            Value::List(elements) => elements[position].len(),
            _ => unreachable!("list type changed while shard was locked"),
        };
        let new_size = value.len();
        let target_used = self
            .used
            .checked_sub(old_size)
            .and_then(|used| used.checked_add(new_size))
            .ok_or(StoreError::Oom)?;
        let victims = if new_size > old_size {
            if let Some(budget) = st.memory_budget() {
                self.eviction_plan(
                    target_used,
                    &[Bytes::copy_from_slice(key)],
                    budget,
                    st.eviction_policy(),
                )
                .ok_or(StoreError::Oom)?
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };
        if !victims.is_empty() {
            sink.del(st, &victims);
            for victim in &victims {
                self.remove(victim);
            }
            st.record_evicted(&victims);
        }
        sink.list_set(st, key, index, &value);
        let entry = self.map.get_mut(key).expect("live list");
        let Value::List(elements) = &mut entry.val else {
            unreachable!("list type changed while shard was locked");
        };
        elements[position] = value;
        entry.last_access = now;
        self.used = self
            .used
            .checked_sub(old_size)
            .and_then(|used| used.checked_add(new_size))
            .expect("validated list size");
        self.bump_watch(key);
        Ok(())
    }

    fn list_trim(
        &mut self,
        st: &Store,
        key: &[u8],
        start: i64,
        stop: i64,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<(), StoreError> {
        let keep = {
            let Some(entry) = self.live(key, now, st, sink) else {
                return Ok(());
            };
            entry.last_access = now;
            let Value::List(elements) = &entry.val else {
                return Err(StoreError::WrongType);
            };
            match list_range_bounds(start, stop, elements.len()) {
                None => (0, 0, true),
                Some((first, last)) if first == 0 && last + 1 == elements.len() => return Ok(()),
                Some((first, last)) => (first, last + 1, false),
            }
        };
        sink.list_trim(st, key, start, stop);
        let (first, end, empty) = keep;
        if empty {
            self.remove(key);
            return Ok(());
        }
        let entry = self.map.get_mut(key).expect("live list");
        let Value::List(elements) = &mut entry.val else {
            unreachable!("list type changed while shard was locked");
        };
        let kept = elements
            .iter()
            .skip(first)
            .take(end - first)
            .cloned()
            .collect::<VecDeque<_>>();
        let removed_size = elements
            .iter()
            .map(|value| value.len() + LIST_ELEMENT_OVERHEAD)
            .sum::<usize>()
            - kept
                .iter()
                .map(|value| value.len() + LIST_ELEMENT_OVERHEAD)
                .sum::<usize>();
        if kept.is_empty() {
            self.remove(key);
        } else {
            let entry = self.map.get_mut(key).expect("live list");
            entry.val = Value::List(kept);
            entry.last_access = now;
            self.used -= removed_size;
            self.bump_watch(key);
        }
        Ok(())
    }

    fn list_rem(
        &mut self,
        st: &Store,
        key: &[u8],
        count: i64,
        value: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<usize, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(0);
        };
        entry.last_access = now;
        let Value::List(elements) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let limit = if count == 0 {
            usize::MAX
        } else {
            usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX)
        };
        let mut removed = 0usize;
        let mut removed_size = 0usize;
        let mut kept = VecDeque::with_capacity(elements.len());
        if count < 0 {
            let mut reverse = VecDeque::with_capacity(elements.len());
            for element in elements.iter().rev() {
                if element.as_ref() == value && removed < limit {
                    removed += 1;
                    removed_size += element.len() + LIST_ELEMENT_OVERHEAD;
                } else {
                    reverse.push_back(element.clone());
                }
            }
            kept.extend(reverse.into_iter().rev());
        } else {
            for element in elements {
                if element.as_ref() == value && removed < limit {
                    removed += 1;
                    removed_size += element.len() + LIST_ELEMENT_OVERHEAD;
                } else {
                    kept.push_back(element.clone());
                }
            }
        }
        if removed == 0 {
            return Ok(0);
        }
        sink.list_rem(st, key, count, value);
        if kept.is_empty() {
            self.remove(key);
        } else {
            let entry = self.map.get_mut(key).expect("live list");
            entry.val = Value::List(kept);
            entry.last_access = now;
            self.used -= removed_size;
            self.bump_watch(key);
        }
        Ok(removed)
    }

    fn hincrby(
        &mut self,
        st: &Store,
        key: Bytes,
        field: Bytes,
        delta: i64,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<i64, StoreError> {
        let current = self.hget(st, &key, &field, now, sink)?;
        let current = match current {
            Some(value) => std::str::from_utf8(&value)
                .ok()
                .and_then(|value| value.parse::<i64>().ok())
                .ok_or(StoreError::HashNotInteger)?,
            None => 0,
        };
        let next = current.checked_add(delta).ok_or(StoreError::Overflow)?;
        let value = Bytes::copy_from_slice(itoa::Buffer::new().format(next).as_bytes());
        self.hset(st, key, vec![(field, value)], false, now, sink)?;
        Ok(next)
    }

    fn hincrbyfloat(
        &mut self,
        st: &Store,
        key: Bytes,
        field: Bytes,
        delta: f64,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Bytes, StoreError> {
        let current = self.hget(st, &key, &field, now, sink)?;
        let current = match current {
            Some(value) => std::str::from_utf8(&value)
                .ok()
                .and_then(|value| value.parse::<f64>().ok())
                .filter(|value| value.is_finite())
                .ok_or(StoreError::HashNotFloat)?,
            None => 0.0,
        };
        let next = current + delta;
        if !next.is_finite() {
            return Err(StoreError::HashFloatNonFinite);
        }
        let value = Bytes::copy_from_slice(next.to_string().as_bytes());
        self.hset(st, key, vec![(field, value.clone())], false, now, sink)?;
        Ok(value)
    }

    fn apply_hset(&mut self, key: Bytes, fields: &[(Bytes, Bytes)], now: Instant) {
        match self.map.get_mut(&key) {
            Some(entry) => {
                let Value::Hash(current) = &mut entry.val else {
                    panic!("HSET journal record applied to a string key");
                };
                for (field, val) in fields {
                    if let Some(old) = current.insert(field.clone(), val.clone()) {
                        self.used -= old.len();
                        self.used += val.len();
                    } else {
                        self.used += field.len() + val.len() + FIELD_OVERHEAD;
                    }
                }
                entry.last_access = now;
                self.bump_watch(&key);
            }
            None => {
                let mut map = HashMap::with_capacity(fields.len());
                map.extend(fields.iter().cloned());
                self.insert(key, Value::Hash(map), None, now);
            }
        }
    }

    fn apply_hdel(&mut self, key: &[u8], fields: &[Bytes]) {
        let Some(entry) = self.map.get(key) else {
            self.bump_watch(key);
            return;
        };
        let Value::Hash(current) = &entry.val else {
            panic!("HDEL journal record applied to a string key");
        };
        let mut seen = HashSet::with_capacity(fields.len());
        let removed: Vec<_> = fields
            .iter()
            .filter(|field| current.contains_key(*field) && seen.insert((*field).clone()))
            .cloned()
            .collect();
        if removed.is_empty() {
            return;
        }
        let empty = removed.len() == current.len();
        if empty {
            self.remove(key);
        } else {
            let entry = self.map.get_mut(key).expect("hash exists");
            let Value::Hash(current) = &mut entry.val else {
                unreachable!("hash type changed while shard was locked");
            };
            for field in &removed {
                if let Some(val) = current.remove(field) {
                    self.used -= field.len() + val.len() + FIELD_OVERHEAD;
                }
            }
            self.bump_watch(key);
        }
    }

    fn apply_sadd(&mut self, key: Bytes, members: &[Bytes], now: Instant) {
        match self.map.get_mut(&key) {
            Some(entry) => {
                let Value::Set(current) = &mut entry.val else {
                    panic!("SADD journal record applied to a non-set key");
                };
                let mut added = 0usize;
                for member in members {
                    if current.insert(member.clone()) {
                        self.used += member.len() + FIELD_OVERHEAD;
                        added += 1;
                    }
                }
                if added > 0 {
                    entry.last_access = now;
                    self.bump_watch(&key);
                }
            }
            None => {
                let set = members.iter().cloned().collect::<HashSet<_>>();
                if !set.is_empty() {
                    self.insert(key, Value::Set(set), None, now);
                }
            }
        }
    }

    fn apply_srem(&mut self, key: &[u8], members: &[Bytes]) {
        let Some(entry) = self.map.get(key) else {
            return;
        };
        let Value::Set(current) = &entry.val else {
            panic!("SREM journal record applied to a non-set key");
        };
        let mut seen = HashSet::with_capacity(members.len());
        let removed = members
            .iter()
            .filter(|member| current.contains(*member) && seen.insert((*member).clone()))
            .cloned()
            .collect::<Vec<_>>();
        if removed.is_empty() {
            return;
        }
        if removed.len() == current.len() {
            self.remove(key);
        } else {
            let entry = self.map.get_mut(key).expect("set exists");
            let Value::Set(current) = &mut entry.val else {
                unreachable!("set type changed while shard was locked");
            };
            for member in &removed {
                current.remove(member);
                self.used -= member.len() + FIELD_OVERHEAD;
            }
            self.bump_watch(key);
        }
    }

    fn apply_zadd(&mut self, key: Bytes, entries: &[(Bytes, Bytes)], now: Instant) {
        match self.map.get_mut(&key) {
            Some(entry) => {
                let Value::ZSet(zset) = &mut entry.val else {
                    panic!("ZADD journal record applied to a non-sorted-set key");
                };
                let mut added = 0usize;
                let mut changed = false;
                for (score, member) in entries {
                    let score = crate::zset::parse_score(score)
                        .expect("valid score in ZADD journal record");
                    let old = zset.insert(score, member.clone());
                    if old.is_none() {
                        added += member.len() + ZSET_OVERHEAD;
                        changed = true;
                    } else if old.is_some_and(|old| old.to_bits() != score.to_bits()) {
                        changed = true;
                    }
                }
                entry.last_access = now;
                self.used += added;
                if changed {
                    self.bump_watch(&key);
                }
            }
            None => {
                let mut zset = ZSet::new();
                for (score, member) in entries {
                    zset.insert(
                        crate::zset::parse_score(score)
                            .expect("valid score in ZADD journal record"),
                        member.clone(),
                    );
                }
                self.insert(key, Value::ZSet(zset), None, now);
            }
        }
    }

    fn apply_zrem(&mut self, key: &[u8], members: &[Bytes]) {
        let Some(entry) = self.map.get(key) else {
            self.bump_watch(key);
            return;
        };
        let Value::ZSet(zset) = &entry.val else {
            panic!("ZREM journal record applied to a non-sorted-set key");
        };
        let mut seen = HashSet::with_capacity(members.len());
        let removed: Vec<_> = members
            .iter()
            .filter(|member| zset.score(member).is_some() && seen.insert((*member).clone()))
            .cloned()
            .collect();
        if removed.is_empty() {
            return;
        }
        if removed.len() == zset.len() {
            self.remove(key);
        } else {
            let entry = self.map.get_mut(key).expect("sorted set exists");
            let Value::ZSet(zset) = &mut entry.val else {
                unreachable!("sorted-set type changed while shard was locked");
            };
            for member in &removed {
                zset.remove_member(member);
            }
            self.used -= removed
                .iter()
                .map(|member| member.len() + ZSET_OVERHEAD)
                .sum::<usize>();
            self.bump_watch(key);
        }
    }

    fn apply_list_push(&mut self, key: Bytes, values: &[Bytes], left: bool, now: Instant) {
        match self.map.get_mut(&key) {
            Some(entry) => {
                let Value::List(elements) = &mut entry.val else {
                    panic!("LPUSH/RPUSH journal record applied to a non-list key");
                };
                for value in values {
                    if left {
                        elements.push_front(value.clone());
                    } else {
                        elements.push_back(value.clone());
                    }
                    self.used += value.len() + LIST_ELEMENT_OVERHEAD;
                }
                entry.last_access = now;
                self.bump_watch(&key);
            }
            None => {
                let mut elements = VecDeque::with_capacity(values.len());
                for value in values {
                    if left {
                        elements.push_front(value.clone());
                    } else {
                        elements.push_back(value.clone());
                    }
                }
                self.insert(key, Value::List(elements), None, now);
            }
        }
    }

    fn apply_list_insert(&mut self, key: &[u8], before: bool, pivot: &[u8], value: &[u8]) {
        let Some(entry) = self.map.get_mut(key) else {
            self.bump_watch(key);
            return;
        };
        let Value::List(elements) = &mut entry.val else {
            panic!("LINSERT journal record applied to a non-list key");
        };
        let Some(position) = elements.iter().position(|item| item.as_ref() == pivot) else {
            self.bump_watch(key);
            return;
        };
        elements.insert(
            position + usize::from(!before),
            Bytes::copy_from_slice(value),
        );
        self.used = self
            .used
            .saturating_add(value.len().saturating_add(LIST_ELEMENT_OVERHEAD));
        self.bump_watch(key);
    }

    fn apply_list_pop(&mut self, key: &[u8], count: usize, left: bool) {
        let Some(entry) = self.map.get(key) else {
            self.bump_watch(key);
            return;
        };
        let Value::List(elements) = &entry.val else {
            panic!("LPOP/RPOP journal record applied to a non-list key");
        };
        let count = count.min(elements.len());
        if count == 0 {
            return;
        }
        let removed_size = match left {
            true => elements
                .iter()
                .take(count)
                .map(|value| value.len() + LIST_ELEMENT_OVERHEAD)
                .sum::<usize>(),
            false => elements
                .iter()
                .rev()
                .take(count)
                .map(|value| value.len() + LIST_ELEMENT_OVERHEAD)
                .sum::<usize>(),
        };
        if count == elements.len() {
            self.remove(key);
        } else {
            let entry = self.map.get_mut(key).expect("list exists");
            let Value::List(elements) = &mut entry.val else {
                unreachable!("list type changed while shard was locked");
            };
            for _ in 0..count {
                if left {
                    elements.pop_front();
                } else {
                    elements.pop_back();
                }
            }
            self.used -= removed_size;
            self.bump_watch(key);
        }
    }

    fn apply_list_set(&mut self, key: &[u8], index: i64, value: &Bytes) {
        let Some(entry) = self.map.get_mut(key) else {
            panic!("LSET journal record applied to a missing key");
        };
        let Value::List(elements) = &mut entry.val else {
            panic!("LSET journal record applied to a non-list key");
        };
        let index = normalize_list_index(index, elements.len())
            .expect("valid LSET index in journal record");
        let old_size = elements[index].len();
        elements[index] = value.clone();
        self.used = self.used - old_size + value.len();
        self.bump_watch(key);
    }

    fn apply_list_trim(&mut self, key: &[u8], start: i64, stop: i64) {
        let Some(entry) = self.map.get(key) else {
            return;
        };
        let Value::List(elements) = &entry.val else {
            panic!("LTRIM journal record applied to a non-list key");
        };
        let Some((first, last)) = list_range_bounds(start, stop, elements.len()) else {
            self.remove(key);
            return;
        };
        if first == 0 && last + 1 == elements.len() {
            return;
        }
        let kept = elements
            .iter()
            .skip(first)
            .take(last - first + 1)
            .cloned()
            .collect::<VecDeque<_>>();
        let old_size = elements
            .iter()
            .map(|value| value.len() + LIST_ELEMENT_OVERHEAD)
            .sum::<usize>();
        if kept.is_empty() {
            self.remove(key);
        } else {
            let new_size = kept
                .iter()
                .map(|value| value.len() + LIST_ELEMENT_OVERHEAD)
                .sum::<usize>();
            let entry = self.map.get_mut(key).expect("list exists");
            entry.val = Value::List(kept);
            self.used -= old_size - new_size;
            self.bump_watch(key);
        }
    }

    fn apply_list_rem(&mut self, key: &[u8], count: i64, value: &[u8]) {
        let Some(entry) = self.map.get(key) else {
            return;
        };
        let Value::List(elements) = &entry.val else {
            panic!("LREM journal record applied to a non-list key");
        };
        let limit = if count == 0 {
            usize::MAX
        } else {
            usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX)
        };
        let mut removed = 0usize;
        let mut kept = VecDeque::with_capacity(elements.len());
        if count < 0 {
            let mut reverse = VecDeque::with_capacity(elements.len());
            for element in elements.iter().rev() {
                if element.as_ref() == value && removed < limit {
                    removed += 1;
                } else {
                    reverse.push_back(element.clone());
                }
            }
            kept.extend(reverse.into_iter().rev());
        } else {
            for element in elements {
                if element.as_ref() == value && removed < limit {
                    removed += 1;
                } else {
                    kept.push_back(element.clone());
                }
            }
        }
        if removed == 0 {
            return;
        }
        let removed_size = elements
            .iter()
            .filter(|element| element.as_ref() == value)
            .take(removed)
            .map(|element| element.len() + LIST_ELEMENT_OVERHEAD)
            .sum::<usize>();
        if kept.is_empty() {
            self.remove(key);
        } else {
            let entry = self.map.get_mut(key).expect("list exists");
            entry.val = Value::List(kept);
            self.used -= removed_size;
            self.bump_watch(key);
        }
    }

    fn apply_xadd(&mut self, key: Bytes, id: StreamId, fields: &[(Bytes, Bytes)], now: Instant) {
        match self.map.get_mut(&key) {
            Some(entry) => {
                let Value::Stream(stream) = &mut entry.val else {
                    panic!("XADD journal record applied to a non-stream key");
                };
                if id <= stream.last_id {
                    return;
                }
                stream
                    .add(id, fields.to_vec().into_boxed_slice())
                    .expect("monotonic XADD journal record");
                entry.last_access = now;
                self.used += 16
                    + Stream::ENTRY_OVERHEAD
                    + fields
                        .iter()
                        .map(|(field, value)| field.len() + value.len())
                        .sum::<usize>();
                self.bump_watch(&key);
            }
            None => {
                let mut stream = Stream::default();
                stream
                    .add(id, fields.to_vec().into_boxed_slice())
                    .expect("monotonic XADD journal record");
                self.insert(key, Value::Stream(Box::new(stream)), None, now);
            }
        }
    }

    fn apply_xdel(&mut self, key: &[u8], ids: &[StreamId]) {
        let Some(entry) = self.map.get(key) else {
            self.bump_watch(key);
            return;
        };
        let Value::Stream(stream) = &entry.val else {
            panic!("XDEL journal record applied to a non-stream key");
        };
        let mut removed_size = 0usize;
        let mut removed_ids = Vec::new();
        for id in ids {
            if let Some(fields) = stream.entries.get(id) {
                removed_ids.push(*id);
                removed_size += 16
                    + Stream::ENTRY_OVERHEAD
                    + fields
                        .iter()
                        .map(|(field, value)| field.len() + value.len())
                        .sum::<usize>();
                removed_size += stream
                    .groups
                    .values()
                    .filter(|group| group.pel.contains_key(id))
                    .count()
                    * Stream::PEL_OVERHEAD;
            }
        }
        if removed_ids.is_empty() {
            return;
        }
        let entry = self.map.get_mut(key).expect("stream exists");
        let Value::Stream(stream) = &mut entry.val else {
            unreachable!("stream type changed under its shard lock");
        };
        stream.delete(&removed_ids);
        self.used -= removed_size;
        self.bump_watch(key);
    }

    fn apply_xgroup_create(
        &mut self,
        key: Bytes,
        group: Bytes,
        id: StreamId,
        entries_read: Option<u64>,
        mkstream: bool,
        now: Instant,
    ) {
        if !self.map.contains_key(&key) && mkstream {
            self.insert(key.clone(), Value::Stream(Box::default()), None, now);
        }
        let Some(entry) = self.map.get_mut(&key) else {
            return;
        };
        let Value::Stream(stream) = &mut entry.val else {
            panic!("XGROUP CREATE journal record applied to a non-stream key");
        };
        let group_size = group.len();
        if let std::collections::btree_map::Entry::Vacant(entry) = stream.groups.entry(group) {
            self.used += group_size + Stream::GROUP_OVERHEAD;
            entry.insert(Group {
                last_delivered: id,
                entries_read,
                ..Group::default()
            });
            self.bump_watch(&key);
        }
    }

    fn apply_xgroup_setid(
        &mut self,
        key: &[u8],
        group: &[u8],
        id: StreamId,
        entries_read: Option<u64>,
    ) {
        let Some(entry) = self.map.get_mut(key) else {
            return;
        };
        let Value::Stream(stream) = &mut entry.val else {
            panic!("XGROUP SETID journal record applied to a non-stream key");
        };
        if let Some(group) = stream.groups.get_mut(group) {
            group.last_delivered = id;
            group.entries_read = entries_read;
            self.bump_watch(key);
        }
    }

    fn apply_xgroup_destroy(&mut self, key: &[u8], group: &[u8]) {
        let Some(entry) = self.map.get_mut(key) else {
            return;
        };
        let Value::Stream(stream) = &mut entry.val else {
            panic!("XGROUP DESTROY journal record applied to a non-stream key");
        };
        if let Some(group_state) = stream.groups.remove(group) {
            self.used -= group.len()
                + Stream::GROUP_OVERHEAD
                + group_state.pel.len().saturating_mul(Stream::PEL_OVERHEAD)
                + group_state
                    .consumers
                    .keys()
                    .map(|name| name.len() + Stream::CONSUMER_OVERHEAD)
                    .sum::<usize>();
            self.bump_watch(key);
        }
    }

    fn apply_xconsumer_create(&mut self, key: &[u8], group: &[u8], consumer: Bytes, now_ms: u64) {
        let Some(entry) = self.map.get_mut(key) else {
            return;
        };
        let Value::Stream(stream) = &mut entry.val else {
            panic!("XGROUP CREATECONSUMER journal record applied to a non-stream key");
        };
        let Some(group) = stream.groups.get_mut(group) else {
            return;
        };
        let consumer_size = consumer.len();
        if let std::collections::btree_map::Entry::Vacant(entry) = group.consumers.entry(consumer) {
            self.used += consumer_size + Stream::CONSUMER_OVERHEAD;
            entry.insert(Consumer {
                seen_ms: now_ms,
                active_ms: now_ms,
                ..Consumer::default()
            });
            self.bump_watch(key);
        }
    }

    fn apply_xconsumer_del(&mut self, key: &[u8], group: &[u8], consumer: &[u8]) {
        let Some(entry) = self.map.get_mut(key) else {
            return;
        };
        let Value::Stream(stream) = &mut entry.val else {
            panic!("XGROUP DELCONSUMER journal record applied to a non-stream key");
        };
        let Some(group) = stream.groups.get_mut(group) else {
            return;
        };
        if let Some(consumer) = group.consumers.remove(consumer) {
            let removed = consumer
                .pel
                .iter()
                .filter(|id| group.pel.remove(id).is_some())
                .count();
            self.used -= removed * Stream::PEL_OVERHEAD + Stream::CONSUMER_OVERHEAD;
            self.bump_watch(key);
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "Replay applies the persisted stream delivery fields without reinterpreting them."
    )]
    fn apply_xdeliver(
        &mut self,
        key: &[u8],
        group_name: &[u8],
        consumer_name: Bytes,
        now_ms: u64,
        last_delivered: StreamId,
        entries_read: Option<u64>,
        ids: &[StreamId],
    ) {
        let Some(entry) = self.map.get_mut(key) else {
            return;
        };
        let Value::Stream(stream) = &mut entry.val else {
            panic!("XDELIVER journal record applied to a non-stream key");
        };
        let Some(group) = stream.groups.get_mut(group_name) else {
            return;
        };
        if !group.consumers.contains_key(&consumer_name) {
            self.used += consumer_name.len() + Stream::CONSUMER_OVERHEAD;
            group
                .consumers
                .insert(consumer_name.clone(), Consumer::default());
        }
        let mut added = 0usize;
        for id in ids {
            if !stream.entries.contains_key(id) {
                continue;
            }
            if !group.pel.contains_key(id) {
                added += Stream::PEL_OVERHEAD;
            }
            group.pel.insert(
                *id,
                Pending {
                    consumer: consumer_name.clone(),
                    delivery_ms: now_ms,
                    count: 1,
                },
            );
            for old_owner in group.consumers.values_mut() {
                old_owner.pel.remove(id);
            }
            group
                .consumers
                .get_mut(&consumer_name)
                .expect("consumer exists")
                .pel
                .insert(*id);
        }
        let consumer = group
            .consumers
            .get_mut(&consumer_name)
            .expect("consumer exists");
        consumer.seen_ms = now_ms;
        consumer.active_ms = now_ms;
        group.last_delivered = last_delivered;
        group.entries_read = entries_read;
        self.used += added;
        self.bump_watch(key);
    }

    fn apply_xack(&mut self, key: &[u8], group_name: &[u8], ids: &[StreamId]) {
        let Some(entry) = self.map.get_mut(key) else {
            return;
        };
        let Value::Stream(stream) = &mut entry.val else {
            panic!("XACK journal record applied to a non-stream key");
        };
        let Some(group) = stream.groups.get_mut(group_name) else {
            return;
        };
        let mut removed = 0usize;
        for id in ids {
            if let Some(pending) = group.pel.remove(id) {
                if let Some(consumer) = group.consumers.get_mut(&pending.consumer) {
                    consumer.pel.remove(id);
                }
                removed += 1;
            }
        }
        if removed > 0 {
            self.used -= removed * Stream::PEL_OVERHEAD;
            self.bump_watch(key);
        }
    }

    fn apply_xclaimset(
        &mut self,
        key: &[u8],
        group_name: &[u8],
        consumer_name: Bytes,
        delivery_ms: u64,
        ids: &[(StreamId, u64)],
    ) {
        let Some(entry) = self.map.get_mut(key) else {
            return;
        };
        let Value::Stream(stream) = &mut entry.val else {
            panic!("XCLAIMSET journal record applied to a non-stream key");
        };
        let Some(group) = stream.groups.get_mut(group_name) else {
            return;
        };
        if !group.consumers.contains_key(&consumer_name) {
            self.used += consumer_name.len() + Stream::CONSUMER_OVERHEAD;
            group
                .consumers
                .insert(consumer_name.clone(), Consumer::default());
        }
        for (id, count) in ids {
            if let Some(pending) = group.pel.get_mut(id) {
                if let Some(old_consumer) = group.consumers.get_mut(&pending.consumer) {
                    old_consumer.pel.remove(id);
                }
                pending.consumer = consumer_name.clone();
                pending.delivery_ms = delivery_ms;
                pending.count = *count;
            } else if stream.entries.contains_key(id) {
                self.used += Stream::PEL_OVERHEAD;
                group.pel.insert(
                    *id,
                    Pending {
                        consumer: consumer_name.clone(),
                        delivery_ms,
                        count: *count,
                    },
                );
            } else {
                continue;
            }
            group
                .consumers
                .get_mut(&consumer_name)
                .expect("consumer exists")
                .pel
                .insert(*id);
        }
        if let Some(consumer) = group.consumers.get_mut(&consumer_name) {
            consumer.seen_ms = delivery_ms;
            consumer.active_ms = delivery_ms;
        }
        self.bump_watch(key);
    }

    fn apply_xstream_meta(
        &mut self,
        key: &[u8],
        last_id: StreamId,
        entries_added: u64,
        max_deleted_id: StreamId,
    ) {
        let Some(entry) = self.map.get_mut(key) else {
            return;
        };
        let Value::Stream(stream) = &mut entry.val else {
            panic!("XSTREAMMETA journal record applied to a non-stream key");
        };
        stream.last_id = last_id;
        stream.entries_added = entries_added;
        stream.max_deleted_id = max_deleted_id;
        self.bump_watch(key);
    }

    fn apply_xconsumer_state(
        &mut self,
        key: &[u8],
        group_name: &[u8],
        consumer_name: &[u8],
        seen_ms: u64,
        active_ms: u64,
    ) {
        let Some(entry) = self.map.get_mut(key) else {
            return;
        };
        let Value::Stream(stream) = &mut entry.val else {
            panic!("XCONSUMERSTATE journal record applied to a non-stream key");
        };
        let Some(consumer) = stream
            .groups
            .get_mut(group_name)
            .and_then(|group| group.consumers.get_mut(consumer_name))
        else {
            return;
        };
        consumer.seen_ms = seen_ms;
        consumer.active_ms = active_ms;
        self.bump_watch(key);
    }

    fn del_key(&mut self, st: &Store, key: &[u8], now: Instant, sink: &mut EffectSink<'_>) -> bool {
        if self.live(key, now, st, sink).is_some() {
            self.remove(key);
            true
        } else {
            false
        }
    }

    fn exists(&mut self, st: &Store, key: &[u8], now: Instant, sink: &mut EffectSink<'_>) -> bool {
        self.live(key, now, st, sink).is_some()
    }

    fn mget(
        &mut self,
        st: &Store,
        key: &[u8],
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<Option<Bytes>, StoreError> {
        let Some(entry) = self.live(key, now, st, sink) else {
            return Ok(None);
        };
        entry.last_access = now;
        match &entry.val {
            Value::Str(val) => Ok(Some(val.clone())),
            Value::Hash(_) | Value::Set(_) | Value::List(_) | Value::ZSet(_) | Value::Stream(_) => {
                Err(StoreError::WrongType)
            }
        }
    }

    fn expire_at(
        &mut self,
        st: &Store,
        key: &[u8],
        at: Instant,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> bool {
        if self.live(key, now, st, sink).is_none() {
            return false;
        }
        if at <= now {
            self.remove(key);
            st.record_expired_by_command(key);
            sink.del(st, &[key]);
            return true;
        }
        sink.expire_at(st, key, at);
        self.map.get_mut(key).expect("live").exp = Some(at);
        self.push_deadline(at, Bytes::copy_from_slice(key));
        self.bump_watch(key);
        true
    }

    fn persist(&mut self, st: &Store, key: &[u8], now: Instant, sink: &mut EffectSink<'_>) -> bool {
        match self.live(key, now, st, sink) {
            Some(entry) if entry.exp.is_some() => {
                entry.exp = None;
                sink.persist(st, key);
                self.bump_watch(key);
                true
            }
            _ => false,
        }
    }

    fn ttl(&mut self, st: &Store, key: &[u8], now: Instant, sink: &mut EffectSink<'_>) -> Ttl {
        match self.live(key, now, st, sink) {
            None => Ttl::Missing,
            Some(Entry { exp: None, .. }) => Ttl::Persistent,
            Some(Entry { exp: Some(at), .. }) => Ttl::Expires(*at - now),
        }
    }

    fn len(&self) -> usize {
        self.map.len()
    }

    fn push_deadline(&mut self, at: Instant, key: Bytes) {
        self.deadlines.push(Reverse((at, key)));
        // Overwrites leave stale heap entries; rebuild before they dominate.
        if self.deadlines.len() > 2 * self.map.len() + 1024 {
            self.rebuild_deadlines();
        }
    }

    fn rebuild_deadlines(&mut self) {
        self.deadlines = self
            .map
            .iter()
            .filter_map(|(k, e)| e.exp.map(|at| Reverse((at, k.clone()))))
            .collect();
    }
}

impl Store {
    /// Creates a store with `shards` rounded up to a power of two.
    pub fn new(shards: usize) -> Store {
        Store::with_limits(shards, 0, Eviction::NoEviction)
    }

    pub fn with_limits(shards: usize, maxmemory: usize, eviction: Eviction) -> Store {
        Self::with_components(shards, maxmemory, eviction, None, 1_000_000)
    }

    pub fn with_journal(shards: usize, journal: Arc<Journal>) -> Store {
        Self::with_components(shards, 0, Eviction::NoEviction, Some(journal), 1_000_000)
    }

    pub fn with_journal_and_limits(
        shards: usize,
        journal: Arc<Journal>,
        maxmemory: usize,
        eviction: Eviction,
    ) -> Store {
        Self::with_components(shards, maxmemory, eviction, Some(journal), 1_000_000)
    }

    pub fn with_journal_and_tracking_limit(
        shards: usize,
        journal: Arc<Journal>,
        maxmemory: usize,
        eviction: Eviction,
        tracking_table_max_keys: usize,
    ) -> Store {
        Self::with_components(
            shards,
            maxmemory,
            eviction,
            Some(journal),
            tracking_table_max_keys,
        )
    }

    fn with_components(
        shards: usize,
        maxmemory: usize,
        eviction: Eviction,
        journal: Option<Arc<Journal>>,
        tracking_table_max_keys: usize,
    ) -> Store {
        let n = shards.max(1).next_power_of_two();
        let hasher = RandomState::new();
        let tracking = TrackingHub::new(n, tracking_table_max_keys);
        let tracking_active = tracking.active_counter();
        Store {
            shards: (0..n)
                .map(|i| {
                    Padded(
                        Mutex::new(Shard::new(
                            hasher.hash_one(i),
                            tracking_active.clone(),
                            n.trailing_zeros(),
                        )),
                        AtomicU64::new(0),
                        Notify::new(),
                    )
                })
                .collect(),
            mask: n - 1,
            expired: AtomicU64::new(0),
            evicted: AtomicU64::new(0),
            keyspace_events: Arc::new(crate::notify::KeyspaceEvents::default()),
            maxmemory: AtomicUsize::new(maxmemory),
            eviction: AtomicU8::new(eviction.code()),
            journal,
            replica: AtomicBool::new(false),
            blocked_clients: AtomicU64::new(0),
            blocked_served_total: AtomicU64::new(0),
            blocked_timeouts_total: AtomicU64::new(0),
            cluster_index_enabled: false,
            tracking,
            scan_cursors: Mutex::new(ScanCursorCache::default()),
        }
    }

    /// Runs `f` on the journal if something consumes it. Callers hold the
    /// shard lock(s) of the keys they journal.
    fn log(&self, f: impl FnOnce(&Journal)) {
        if let Some(j) = &self.journal {
            if j.is_active() {
                f(j);
            }
        }
    }

    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    pub fn tracking_register(
        &self,
        id: u64,
        options: TrackingOptions,
        sender: tokio::sync::mpsc::Sender<PushFrame>,
        disconnect: tokio::sync::watch::Sender<bool>,
    ) {
        self.tracking.register(id, options, sender, disconnect);
    }

    pub fn tracking_unregister(&self, id: u64) {
        self.tracking.unregister(id);
    }

    pub fn track_read(&self, id: u64, key: &Bytes) {
        self.tracking
            .track_read(id, self.shard_of(key.as_ref()), key);
    }

    pub fn tracking_disconnects_total(&self) -> u64 {
        self.tracking.disconnects_total()
    }

    pub fn tracking_table_max_keys(&self) -> usize {
        self.tracking.table_limit()
    }

    pub fn tracking_table_entries(&self) -> usize {
        self.tracking.table_entries()
    }

    pub fn tracking_table_memory_bytes(&self) -> usize {
        self.tracking.table_memory_bytes()
    }

    fn finish_tracking_changes(&self, shard: usize, keys: Vec<Bytes>, flush: bool) {
        if flush {
            self.tracking.invalidate_all();
        } else if !keys.is_empty() {
            let mut unique = HashSet::with_capacity(keys.len());
            let keys = keys
                .into_iter()
                .filter(|key| unique.insert(key.clone()))
                .collect::<Vec<_>>();
            self.tracking.invalidate(shard, &keys);
        }
    }

    pub fn script_owner_for_key(&self, key: &[u8]) -> u64 {
        self.shards[self.shard_of(key)].1.load(Relaxed)
    }

    pub(crate) fn script_plan_is_busy(&self, plan: &ScriptWaitPlan<'_>) -> bool {
        match plan {
            ScriptWaitPlan::None => false,
            ScriptWaitPlan::Key(key) => self.script_owner_for_key(key) != 0,
            ScriptWaitPlan::Keys(keys) => {
                keys.iter().any(|key| self.script_owner_for_key(key) != 0)
            }
            ScriptWaitPlan::Global => self.shards.iter().any(|shard| shard.1.load(Relaxed) != 0),
        }
    }

    pub(crate) fn mark_script_shards(&self, keys: &[Bytes], owner: u64) -> ScriptShardMarker<'_> {
        let mut shards = keys
            .iter()
            .map(|key| self.shard_of(key))
            .collect::<Vec<_>>();
        shards.sort_unstable();
        shards.dedup();
        for &index in &shards {
            let previous = self.shards[index]
                .1
                .swap(owner, std::sync::atomic::Ordering::Release);
            assert_eq!(previous, 0, "script shard marker already occupied");
        }
        ScriptShardMarker {
            store: self,
            shards,
            owner,
        }
    }

    pub(crate) async fn wait_for_script_plan<F>(
        &self,
        plan: ScriptWaitPlan<'_>,
        mut preflight: F,
    ) -> Result<(), ScriptWaitError>
    where
        F: FnMut() -> Result<(), String>,
    {
        let mut preflight_done = false;
        loop {
            let (busy, delay, expired) = {
                let mut busy = None;
                let mut delay = None;
                let mut expired = false;
                let mut inspect = |index: usize| {
                    let owner = self.shards[index].1.load(Relaxed);
                    if owner == 0 {
                        return;
                    }
                    busy.get_or_insert((index, owner));
                    let remaining =
                        crate::scripting::script_busy_in(owner).unwrap_or(Duration::from_millis(1));
                    if remaining.is_zero() {
                        expired = true;
                    } else {
                        delay = Some(
                            delay.map_or(remaining, |current: Duration| current.min(remaining)),
                        );
                    }
                };
                match &plan {
                    ScriptWaitPlan::None => return Ok(()),
                    ScriptWaitPlan::Key(key) => inspect(self.shard_of(key)),
                    ScriptWaitPlan::Keys(keys) => {
                        for key in keys {
                            inspect(self.shard_of(key));
                        }
                    }
                    ScriptWaitPlan::Global => {
                        for index in 0..self.shards.len() {
                            inspect(index);
                        }
                    }
                }
                drop(inspect);
                (busy, delay, expired)
            };
            let Some((index, owner)) = busy else {
                return Ok(());
            };
            if !preflight_done {
                if preflight().is_err() {
                    return Err(ScriptWaitError::PreflightFailed);
                }
                preflight_done = true;
            }
            if expired {
                return Err(ScriptWaitError::Busy);
            }
            let shard = &self.shards[index];
            let notified = shard.2.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if shard.1.load(std::sync::atomic::Ordering::Acquire) != owner {
                continue;
            }
            tokio::select! {
                _ = notified => {},
                _ = tokio::time::sleep(delay.unwrap_or(Duration::from_millis(1))) => {},
            }
        }
    }

    pub fn try_keyspace_stats(&self) -> (usize, usize) {
        self.shards
            .iter()
            .filter_map(|shard| shard.0.try_lock())
            .fold((0, 0), |(keys, memory), shard| {
                (keys + shard.len(), memory + shard.used)
            })
    }

    pub fn keyspace_counts(&self, now: Instant) -> (usize, usize) {
        self.shards
            .iter()
            .filter_map(|shard| shard.0.try_lock())
            .fold((0, 0), |(keys, expiring), shard| {
                shard
                    .map
                    .iter()
                    .map(|(_, entry)| entry)
                    .filter(|entry| entry.exp.map_or(true, |expires| expires > now))
                    .fold((keys, expiring), |(keys, expiring), entry| {
                        (keys + 1, expiring + if entry.exp.is_some() { 1 } else { 0 })
                    })
            })
    }

    pub fn enable_cluster_index(&mut self) {
        if self.cluster_index_enabled {
            return;
        }
        for shard in &mut self.shards {
            let shard = shard.0.get_mut();
            shard.slot_keys = Some(HashMap::new());
            for key in shard.map.keys() {
                let slot = key_slot(key);
                shard
                    .slot_keys
                    .as_mut()
                    .expect("cluster index enabled")
                    .entry(slot)
                    .or_default()
                    .insert(key.clone());
            }
            shard.used += shard.map.len() * SLOT_INDEX_OVERHEAD;
        }
        self.cluster_index_enabled = true;
    }

    pub fn slot_index_enabled(&self) -> bool {
        self.cluster_index_enabled
    }

    pub fn count_keys_in_slot(&self, slot: u16) -> Option<u32> {
        if !self.cluster_index_enabled {
            return None;
        }
        let guards: Vec<_> = self.shards.iter().map(|shard| shard.0.lock()).collect();
        Some(
            guards
                .iter()
                .map(|shard| {
                    shard
                        .slot_keys
                        .as_ref()
                        .and_then(|keys| keys.get(&slot))
                        .map_or(0, HashSet::len)
                })
                .sum::<usize>()
                .min(u32::MAX as usize) as u32,
        )
    }

    pub fn keys_in_slot(&self, slot: u16, limit: usize) -> Option<Vec<Bytes>> {
        if !self.cluster_index_enabled {
            return None;
        }
        let mut keys = Vec::new();
        for shard in &self.shards {
            let guard = shard.0.lock();
            if let Some(slot_keys) = &guard.slot_keys {
                if let Some(set) = slot_keys.get(&slot) {
                    keys.extend(set.iter().take(limit.saturating_sub(keys.len())).cloned());
                }
            }
            if keys.len() >= limit {
                break;
            }
        }
        Some(keys)
    }

    pub fn maxmemory(&self) -> usize {
        self.maxmemory.load(Relaxed)
    }

    pub fn eviction_policy(&self) -> Eviction {
        Eviction::from_code(self.eviction.load(Relaxed))
    }

    fn memory_budget(&self) -> Option<usize> {
        let maxmemory = self.maxmemory();
        (maxmemory > 0).then(|| maxmemory / self.shards.len())
    }

    pub fn set_memory_config(&self, maxmemory: usize, eviction: Eviction) {
        self.maxmemory.store(maxmemory, Relaxed);
        self.eviction.store(eviction.code(), Relaxed);
    }

    pub fn evicted_total(&self) -> u64 {
        self.evicted.load(Relaxed)
    }

    pub fn reset_stats(&self) {
        self.expired.store(0, Relaxed);
        self.evicted.store(0, Relaxed);
        self.keyspace_events.reset_total();
    }

    pub fn keyspace_events(&self) -> &crate::notify::KeyspaceEvents {
        &self.keyspace_events
    }

    pub fn keyspace_notifications_total(&self) -> u64 {
        self.keyspace_events.total()
    }

    pub(crate) fn notify_keyspace_event(&self, class: u32, event: &[u8], key: &[u8]) {
        self.keyspace_events.emit(class, event, key);
    }

    fn record_expired(&self, key: &[u8]) {
        self.expired.fetch_add(1, Relaxed);
        self.notify_keyspace_event(crate::notify::CLASS_EXPIRED, b"expired", key);
    }

    fn record_expired_by_command(&self, key: &[u8]) {
        self.expired.fetch_add(1, Relaxed);
        self.notify_keyspace_event(crate::notify::CLASS_GENERIC, b"del", key);
    }

    fn record_evicted(&self, keys: &[Bytes]) {
        self.evicted.fetch_add(keys.len() as u64, Relaxed);
        for key in keys {
            self.notify_keyspace_event(crate::notify::CLASS_EVICTED, b"evicted", key);
        }
    }

    pub fn used_memory(&self) -> usize {
        self.shards.iter().map(|s| s.0.lock().used).sum()
    }

    pub fn scan_cursor_bytes(&self) -> usize {
        self.scan_cursors.lock().bytes
    }

    pub fn shard_of(&self, key: &[u8]) -> usize {
        stable_shard_hash(key) as usize & self.mask
    }

    pub fn shard_for_count(key: &[u8], shard_count: usize) -> usize {
        assert!(shard_count.is_power_of_two());
        stable_shard_hash(key) as usize & (shard_count - 1)
    }

    pub fn filter_effect_by_watermark(
        &self,
        effect: Effect,
        offset: u64,
        shard_count: usize,
        marks: &[u64],
    ) -> Option<Effect> {
        assert_eq!(marks.len(), shard_count);
        let keep = |key: &[u8]| offset >= marks[Self::shard_for_count(key, shard_count)];
        match effect {
            Effect::Set { key, val, exp } => keep(&key).then_some(Effect::Set { key, val, exp }),
            Effect::SetKeepTtl { key, val } => {
                keep(&key).then_some(Effect::SetKeepTtl { key, val })
            }
            Effect::SetRange { key, offset, data } => {
                keep(&key).then_some(Effect::SetRange { key, offset, data })
            }
            Effect::PfAdd { key, elements } => {
                keep(&key).then_some(Effect::PfAdd { key, elements })
            }
            Effect::HSet { key, fields } => keep(&key).then_some(Effect::HSet { key, fields }),
            Effect::HDel { key, fields } => keep(&key).then_some(Effect::HDel { key, fields }),
            Effect::SAdd { key, members } => keep(&key).then_some(Effect::SAdd { key, members }),
            Effect::SRem { key, members } => keep(&key).then_some(Effect::SRem { key, members }),
            Effect::ZAdd { key, entries } => keep(&key).then_some(Effect::ZAdd { key, entries }),
            Effect::ZRem { key, members } => keep(&key).then_some(Effect::ZRem { key, members }),
            Effect::XAdd { key, id, fields } => {
                keep(&key).then_some(Effect::XAdd { key, id, fields })
            }
            Effect::XDel { key, ids } => keep(&key).then_some(Effect::XDel { key, ids }),
            Effect::XAck { key, group, ids } => {
                keep(&key).then_some(Effect::XAck { key, group, ids })
            }
            Effect::XGroupCreate {
                key,
                group,
                id,
                entries_read,
                mkstream,
            } => keep(&key).then_some(Effect::XGroupCreate {
                key,
                group,
                id,
                entries_read,
                mkstream,
            }),
            Effect::XGroupSetId {
                key,
                group,
                id,
                entries_read,
            } => keep(&key).then_some(Effect::XGroupSetId {
                key,
                group,
                id,
                entries_read,
            }),
            Effect::XGroupDestroy { key, group } => {
                keep(&key).then_some(Effect::XGroupDestroy { key, group })
            }
            Effect::XConsumerCreate {
                key,
                group,
                consumer,
                now_ms,
            } => keep(&key).then_some(Effect::XConsumerCreate {
                key,
                group,
                consumer,
                now_ms,
            }),
            Effect::XConsumerDel {
                key,
                group,
                consumer,
            } => keep(&key).then_some(Effect::XConsumerDel {
                key,
                group,
                consumer,
            }),
            Effect::XDeliver {
                key,
                group,
                consumer,
                now_ms,
                last_delivered,
                entries_read,
                ids,
            } => keep(&key).then_some(Effect::XDeliver {
                key,
                group,
                consumer,
                now_ms,
                last_delivered,
                entries_read,
                ids,
            }),
            Effect::XClaimSet {
                key,
                group,
                consumer,
                delivery_ms,
                ids,
            } => keep(&key).then_some(Effect::XClaimSet {
                key,
                group,
                consumer,
                delivery_ms,
                ids,
            }),
            Effect::XStreamMeta {
                key,
                last_id,
                entries_added,
                max_deleted_id,
            } => keep(&key).then_some(Effect::XStreamMeta {
                key,
                last_id,
                entries_added,
                max_deleted_id,
            }),
            Effect::XConsumerState {
                key,
                group,
                consumer,
                seen_ms,
                active_ms,
            } => keep(&key).then_some(Effect::XConsumerState {
                key,
                group,
                consumer,
                seen_ms,
                active_ms,
            }),
            Effect::ListPush { key, values, left } => {
                keep(&key).then_some(Effect::ListPush { key, values, left })
            }
            Effect::ListInsert {
                key,
                before,
                pivot,
                value,
            } => keep(&key).then_some(Effect::ListInsert {
                key,
                before,
                pivot,
                value,
            }),
            Effect::ListPop { key, count, left } => {
                keep(&key).then_some(Effect::ListPop { key, count, left })
            }
            Effect::ListSet { key, index, value } => {
                keep(&key).then_some(Effect::ListSet { key, index, value })
            }
            Effect::ListTrim { key, start, stop } => {
                keep(&key).then_some(Effect::ListTrim { key, start, stop })
            }
            Effect::ListRem { key, count, value } => {
                keep(&key).then_some(Effect::ListRem { key, count, value })
            }
            Effect::ExpireAt(key, ms) => keep(&key).then_some(Effect::ExpireAt(key, ms)),
            Effect::Persist(key) => keep(&key).then_some(Effect::Persist(key)),
            Effect::MSet(pairs) => {
                let pairs: Vec<_> = pairs.into_iter().filter(|(key, _)| keep(key)).collect();
                if pairs.is_empty() {
                    return None;
                }
                Some(Effect::MSet(pairs))
            }
            Effect::Del(keys) => {
                let keys: Vec<_> = keys.into_iter().filter(|key| keep(key)).collect();
                if keys.is_empty() {
                    return None;
                }
                Some(Effect::Del(keys))
            }
            Effect::Flush => {
                let shards: Vec<_> = marks
                    .iter()
                    .enumerate()
                    .filter_map(|(shard, mark)| (offset >= *mark).then_some(shard))
                    .collect();
                if shards.is_empty() {
                    return None;
                }
                Some(Effect::FlushShards(shards))
            }
            Effect::Txn(effects) => {
                let effects: Vec<_> = effects
                    .into_iter()
                    .filter_map(|effect| {
                        self.filter_effect_by_watermark(effect, offset, shard_count, marks)
                    })
                    .collect();
                if effects.is_empty() {
                    return None;
                }
                Some(Effect::Txn(effects))
            }
            Effect::FlushShards(_) => None,
        }
    }

    fn lock(&self, key: &[u8]) -> ShardGuard<'_> {
        let index = self.shard_of(key);
        ShardGuard {
            store: self,
            index,
            guard: Some(self.shards[index].0.lock()),
        }
    }

    pub fn watch(&self, key: &[u8]) -> WatchToken {
        let shard = self.shard_of(key);
        let mut guard = self.shards[shard].0.lock();
        let key = Bytes::copy_from_slice(key);
        let slot = guard.watches.entry(key.clone()).or_insert(WatchSlot {
            refs: 0,
            version: 0,
        });
        slot.refs = slot.refs.saturating_add(1);
        WatchToken {
            shard,
            key,
            version: slot.version,
        }
    }

    pub fn unwatch(&self, token: WatchToken) {
        self.shards[token.shard].0.lock().unwatch(&token.key);
    }

    /// Locks the shards of all `keys` in ascending order.
    fn lock_many<K: AsRef<[u8]>>(&self, keys: &[K]) -> Multi<'_> {
        let idx: Vec<usize> = keys.iter().map(|k| self.shard_of(k.as_ref())).collect();
        let mut order = idx.clone();
        order.sort_unstable();
        order.dedup();
        let guards = order
            .iter()
            .map(|&i| (i, self.shards[i].0.lock()))
            .collect();
        Multi {
            store: self,
            idx,
            guards,
        }
    }

    /// Locks all distinct key shards in ascending order, or every shard when
    /// `global` is set.
    pub fn txn(&self, keys: &[Bytes], global: bool) -> Txn<'_> {
        let idx: Vec<usize> = keys.iter().map(|key| self.shard_of(key)).collect();
        let mut order = if global {
            (0..self.shards.len()).collect()
        } else {
            idx.clone()
        };
        order.sort_unstable();
        order.dedup();
        let guards = order
            .iter()
            .map(|&i| (i, self.shards[i].0.lock()))
            .collect();
        Txn {
            store: self,
            locked: Multi {
                store: self,
                idx,
                guards,
            },
            effects: Vec::new(),
        }
    }

    pub fn try_write_permit(&self, keys: &[Bytes]) -> Result<WritePermit<'_>, StoreError> {
        let mut unique = keys.to_vec();
        unique.sort_unstable();
        unique.dedup();
        let mut locked = self.lock_many(&unique);
        for (index, key) in unique.iter().enumerate() {
            if locked
                .shard(index)
                .migrations
                .get(key)
                .is_some_and(|entry| entry.migrating)
            {
                return Err(StoreError::Migrating);
            }
        }
        for (index, key) in unique.iter().enumerate() {
            let entry = locked
                .shard(index)
                .migrations
                .entry(key.clone())
                .or_insert_with(MigrationKeyState::new);
            entry.writers += 1;
        }
        Ok(WritePermit {
            store: self,
            keys: unique,
        })
    }

    pub async fn begin_migration(
        &self,
        key: &[u8],
        timeout: Duration,
    ) -> Result<MigrationFence<'_>, StoreError> {
        let key = Bytes::copy_from_slice(key);
        let changed = {
            let mut shard = self.lock(&key);
            let entry = shard
                .migrations
                .entry(key.clone())
                .or_insert_with(MigrationKeyState::new);
            if entry.migrating {
                return Err(StoreError::Migrating);
            }
            entry.migrating = true;
            entry.changed.clone()
        };
        let fence = MigrationFence {
            store: self,
            key: key.clone(),
        };
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = changed.notified();
            let ready = {
                let shard = self.lock(&key);
                shard
                    .migrations
                    .get(&key)
                    .is_some_and(|entry| entry.writers == 0)
            };
            if ready {
                return Ok(fence);
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                drop(fence);
                return Err(StoreError::Migrating);
            }
        }
    }

    /// Keys expired so far, lazily or by `sweep`.
    pub fn expired_total(&self) -> u64 {
        self.expired.load(Relaxed)
    }

    /// Number of stored keys, including expired keys not yet reclaimed.
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| s.0.lock().len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, key: &[u8], now: Instant) -> Option<Bytes> {
        self.get_checked(key, now).ok().flatten()
    }

    pub fn get_checked(&self, key: &[u8], now: Instant) -> Result<Option<Bytes>, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).get(self, key, now, &mut sink)
    }

    pub fn key_type(&self, key: &[u8], now: Instant) -> Option<ValueType> {
        let mut sink = EffectSink::Journal;
        self.lock(key).key_type(self, key, now, &mut sink)
    }

    pub fn scan(
        &self,
        cursor: u64,
        count: usize,
        pattern: Option<&[u8]>,
        type_filter: Option<&[u8]>,
        now: Instant,
    ) -> Option<(u64, Vec<Bytes>)> {
        let total = self.shards.len().checked_mul(SCAN_BUCKETS)?;
        let mut index = scan_start(cursor, total)?;
        let mut candidates = 0usize;
        let mut keys = Vec::new();
        while index < total {
            let shard_index = index / SCAN_BUCKETS;
            let bucket = index % SCAN_BUCKETS;
            let shard = self.shards[shard_index].0.lock();
            scan_bucket(
                &shard.map,
                bucket,
                pattern,
                type_filter,
                now,
                &mut candidates,
                &mut keys,
            );
            index += 1;
            if candidates >= count.max(1) {
                break;
            }
        }
        Some((scan_next_cursor(index, total), keys))
    }

    pub fn hget(
        &self,
        key: &[u8],
        field: &[u8],
        now: Instant,
    ) -> Result<Option<Bytes>, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).hget(self, key, field, now, &mut sink)
    }

    pub fn hmget(
        &self,
        key: &[u8],
        fields: &[Bytes],
        now: Instant,
    ) -> Result<Vec<Option<Bytes>>, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).hmget(self, key, fields, now, &mut sink)
    }

    pub fn hgetall(&self, key: &[u8], now: Instant) -> Result<Vec<(Bytes, Bytes)>, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).hgetall(self, key, now, &mut sink)
    }

    pub fn hlen(&self, key: &[u8], now: Instant) -> Result<usize, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).hlen(self, key, now, &mut sink)
    }

    pub fn hexists(&self, key: &[u8], field: &[u8], now: Instant) -> Result<bool, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).hexists(self, key, field, now, &mut sink)
    }

    pub fn hset(
        &self,
        key: Bytes,
        fields: Vec<(Bytes, Bytes)>,
        now: Instant,
    ) -> Result<i64, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(&key)
            .hset(self, key, fields, false, now, &mut sink)
            .map(|(added, _)| added)
    }

    pub fn hsetnx(
        &self,
        key: Bytes,
        field: Bytes,
        val: Bytes,
        now: Instant,
    ) -> Result<bool, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(&key)
            .hset(self, key, vec![(field, val)], true, now, &mut sink)
            .map(|(_, inserted)| inserted)
    }

    pub fn hdel(&self, key: &[u8], fields: &[Bytes], now: Instant) -> Result<i64, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).hdel(self, key, fields, now, &mut sink)
    }

    pub fn sadd(&self, key: Bytes, members: &[Bytes], now: Instant) -> Result<i64, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(&key).sadd(self, key, members, now, &mut sink)
    }

    pub fn srem(&self, key: &[u8], members: &[Bytes], now: Instant) -> Result<i64, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).srem(self, key, members, now, &mut sink)
    }

    pub fn sismember(&self, key: &[u8], member: &[u8], now: Instant) -> Result<bool, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).sismember(self, key, member, now, &mut sink)
    }

    pub fn smismember(
        &self,
        key: &[u8],
        members: &[Bytes],
        now: Instant,
    ) -> Result<Vec<bool>, StoreError> {
        let set = self.smembers(key, now)?.into_iter().collect::<HashSet<_>>();
        Ok(members.iter().map(|member| set.contains(member)).collect())
    }

    pub fn smembers(&self, key: &[u8], now: Instant) -> Result<Vec<Bytes>, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).smembers(self, key, now, &mut sink)
    }

    pub fn scard(&self, key: &[u8], now: Instant) -> Result<usize, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).scard(self, key, now, &mut sink)
    }

    pub fn spop(&self, key: &[u8], count: usize, now: Instant) -> Result<Vec<Bytes>, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).spop(self, key, count, now, &mut sink)
    }

    pub fn srandmember(
        &self,
        key: &[u8],
        count: i64,
        now: Instant,
    ) -> Result<Vec<Bytes>, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).srandmember(self, key, count, now, &mut sink)
    }

    pub fn smove(
        &self,
        src: Bytes,
        dst: Bytes,
        member: Bytes,
        now: Instant,
    ) -> Result<bool, StoreError> {
        let keys = [src.clone(), dst.clone()];
        self.txn(&keys, false).smove(&src, &dst, member, now)
    }

    pub fn sinter(&self, keys: &[Bytes], now: Instant) -> Result<Vec<Bytes>, StoreError> {
        self.txn(keys, false).sinter(keys, now)
    }

    pub fn sintercard(
        &self,
        keys: &[Bytes],
        limit: Option<usize>,
        now: Instant,
    ) -> Result<usize, StoreError> {
        self.txn(keys, false).sintercard(keys, limit, now)
    }

    pub fn sunion(&self, keys: &[Bytes], now: Instant) -> Result<Vec<Bytes>, StoreError> {
        self.txn(keys, false).sunion(keys, now)
    }

    pub fn sdiff(&self, keys: &[Bytes], now: Instant) -> Result<Vec<Bytes>, StoreError> {
        self.txn(keys, false).sdiff(keys, now)
    }

    pub fn sinterstore(
        &self,
        destination: Bytes,
        keys: &[Bytes],
        now: Instant,
    ) -> Result<usize, StoreError> {
        let mut all_keys = Vec::with_capacity(keys.len() + 1);
        all_keys.push(destination.clone());
        all_keys.extend_from_slice(keys);
        let mut txn = self.txn(&all_keys, false);
        let members = txn.sinter(keys, now)?;
        txn.set_store(destination, &members, now)
    }

    pub fn sunionstore(
        &self,
        destination: Bytes,
        keys: &[Bytes],
        now: Instant,
    ) -> Result<usize, StoreError> {
        let mut all_keys = Vec::with_capacity(keys.len() + 1);
        all_keys.push(destination.clone());
        all_keys.extend_from_slice(keys);
        let mut txn = self.txn(&all_keys, false);
        let members = txn.sunion(keys, now)?;
        txn.set_store(destination, &members, now)
    }

    pub fn sdiffstore(
        &self,
        destination: Bytes,
        keys: &[Bytes],
        now: Instant,
    ) -> Result<usize, StoreError> {
        let mut all_keys = Vec::with_capacity(keys.len() + 1);
        all_keys.push(destination.clone());
        all_keys.extend_from_slice(keys);
        let mut txn = self.txn(&all_keys, false);
        let members = txn.sdiff(keys, now)?;
        txn.set_store(destination, &members, now)
    }

    pub fn hincrby(
        &self,
        key: Bytes,
        field: Bytes,
        delta: i64,
        now: Instant,
    ) -> Result<i64, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(&key)
            .hincrby(self, key, field, delta, now, &mut sink)
    }

    pub fn hincrbyfloat(
        &self,
        key: Bytes,
        field: Bytes,
        delta: f64,
        now: Instant,
    ) -> Result<Bytes, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(&key)
            .hincrbyfloat(self, key, field, delta, now, &mut sink)
    }

    /// `SET`. Returns whether the value was written and the previous value.
    pub fn blocked_clients(&self) -> u64 {
        self.blocked_clients.load(Relaxed)
    }

    pub fn blocked_served_total(&self) -> u64 {
        self.blocked_served_total.load(Relaxed)
    }

    pub fn blocked_timeouts_total(&self) -> u64 {
        self.blocked_timeouts_total.load(Relaxed)
    }

    pub async fn blocking_pop(
        &self,
        keys: Vec<Bytes>,
        side: ListSide,
        timeout: Option<Duration>,
    ) -> Result<Option<(Bytes, Bytes)>, StoreError> {
        Ok(self
            .blocking_pop_with_deleted(keys, side, timeout)
            .await?
            .map(|(key, value, _)| (key, value)))
    }

    pub(crate) async fn blocking_pop_with_deleted(
        &self,
        keys: Vec<Bytes>,
        side: ListSide,
        timeout: Option<Duration>,
    ) -> Result<Option<(Bytes, Bytes, bool)>, StoreError> {
        match self
            .block(
                BlockedOp::Pop {
                    keys,
                    side,
                    count: 1,
                },
                timeout,
            )
            .await?
        {
            Some(BlockedReply::Pop(key, values, deleted)) => {
                Ok(values.into_iter().next().map(|value| (key, value, deleted)))
            }
            None => Ok(None),
            Some(BlockedReply::ZPop(_, _, _)) => {
                unreachable!("blocking list pop waiter received sorted-set reply")
            }
            Some(BlockedReply::Move(_, _, _)) => {
                unreachable!("blocking pop waiter received move")
            }
            Some(BlockedReply::StreamRead(_)) => {
                unreachable!("blocking list pop waiter received stream reply")
            }
        }
    }

    pub(crate) async fn blocking_lmpop_with_deleted(
        &self,
        keys: Vec<Bytes>,
        side: ListSide,
        count: usize,
        timeout: Option<Duration>,
    ) -> Result<Option<(Bytes, Vec<Bytes>, bool)>, StoreError> {
        match self
            .block(BlockedOp::Pop { keys, side, count }, timeout)
            .await?
        {
            Some(BlockedReply::Pop(key, values, deleted)) => Ok(Some((key, values, deleted))),
            None => Ok(None),
            Some(BlockedReply::ZPop(_, _, _)) | Some(BlockedReply::Move(_, _, _)) => {
                unreachable!("blocking list multipop waiter received another reply")
            }
            Some(BlockedReply::StreamRead(_)) => {
                unreachable!("blocking list multipop waiter received stream reply")
            }
        }
    }

    pub(crate) async fn blocking_stream_read(
        &self,
        streams: Vec<(Bytes, StreamReadId)>,
        count: Option<usize>,
        timeout: Option<Duration>,
    ) -> Result<Option<StreamReadEntries>, StoreError> {
        match self
            .block(BlockedOp::StreamRead { streams, count }, timeout)
            .await?
        {
            Some(BlockedReply::StreamRead(entries)) => Ok(Some(entries)),
            None => Ok(None),
            Some(_) => unreachable!("stream reader received another waiter reply"),
        }
    }

    pub(crate) async fn blocking_stream_group_read(
        &self,
        keys: Vec<Bytes>,
        group: Bytes,
        consumer: Bytes,
        count: Option<usize>,
        noack: bool,
        timeout: Option<Duration>,
    ) -> Result<Option<StreamReadEntries>, StoreError> {
        match self
            .block(
                BlockedOp::StreamGroupRead {
                    keys,
                    group,
                    consumer,
                    count,
                    noack,
                },
                timeout,
            )
            .await?
        {
            Some(BlockedReply::StreamRead(entries)) => Ok(Some(entries)),
            None => Ok(None),
            Some(_) => unreachable!("stream group reader received another waiter reply"),
        }
    }

    pub async fn blocking_move(
        &self,
        src: Bytes,
        dst: Bytes,
        from: ListSide,
        to: ListSide,
        timeout: Option<Duration>,
    ) -> Result<Option<Bytes>, StoreError> {
        Ok(self
            .blocking_move_with_created(src, dst, from, to, timeout)
            .await?
            .map(|(value, _, _)| value))
    }

    pub(crate) async fn blocking_move_with_created(
        &self,
        src: Bytes,
        dst: Bytes,
        from: ListSide,
        to: ListSide,
        timeout: Option<Duration>,
    ) -> Result<Option<(Bytes, bool, bool)>, StoreError> {
        match self
            .block(BlockedOp::Move { src, dst, from, to }, timeout)
            .await?
        {
            Some(BlockedReply::Move(value, destination_created, source_deleted)) => {
                Ok(Some((value, destination_created, source_deleted)))
            }
            None => Ok(None),
            Some(BlockedReply::Pop(_, _, _)) => {
                unreachable!("blocking move waiter received pop")
            }
            Some(BlockedReply::ZPop(_, _, _)) => {
                unreachable!("blocking move waiter received sorted-set reply")
            }
            Some(BlockedReply::StreamRead(_)) => {
                unreachable!("blocking move waiter received stream reply")
            }
        }
    }

    pub async fn blocking_zpop(
        &self,
        keys: Vec<Bytes>,
        min: bool,
        timeout: Option<Duration>,
    ) -> Result<Option<(Bytes, Bytes, f64)>, StoreError> {
        Ok(self
            .blocking_zpop_with_deleted(keys, min, timeout)
            .await?
            .map(|(key, member, score, _)| (key, member, score)))
    }

    pub(crate) async fn blocking_zpop_with_deleted(
        &self,
        keys: Vec<Bytes>,
        min: bool,
        timeout: Option<Duration>,
    ) -> Result<Option<(Bytes, Bytes, f64, bool)>, StoreError> {
        match self
            .block(
                BlockedOp::ZPop {
                    keys,
                    min,
                    count: 1,
                },
                timeout,
            )
            .await?
        {
            Some(BlockedReply::ZPop(key, values, deleted)) => Ok(values
                .into_iter()
                .next()
                .map(|(member, score)| (key, member, score, deleted))),
            None => Ok(None),
            Some(BlockedReply::Pop(_, _, _)) | Some(BlockedReply::Move(_, _, _)) => {
                unreachable!("blocking sorted-set pop waiter received another reply")
            }
            Some(BlockedReply::StreamRead(_)) => {
                unreachable!("blocking sorted-set pop waiter received stream reply")
            }
        }
    }

    pub(crate) async fn blocking_zmpop_with_deleted(
        &self,
        keys: Vec<Bytes>,
        min: bool,
        count: usize,
        timeout: Option<Duration>,
    ) -> Result<Option<(Bytes, Vec<(Bytes, f64)>, bool)>, StoreError> {
        match self
            .block(BlockedOp::ZPop { keys, min, count }, timeout)
            .await?
        {
            Some(BlockedReply::ZPop(key, values, deleted)) => Ok(Some((key, values, deleted))),
            None => Ok(None),
            Some(BlockedReply::Pop(_, _, _)) | Some(BlockedReply::Move(_, _, _)) => {
                unreachable!("blocking sorted-set multipop waiter received another reply")
            }
            Some(BlockedReply::StreamRead(_)) => {
                unreachable!("blocking sorted-set multipop waiter received stream reply")
            }
        }
    }

    async fn block(
        &self,
        mut op: BlockedOp,
        timeout: Option<Duration>,
    ) -> Result<Option<BlockedReply>, StoreError> {
        let lock_keys = match &op {
            BlockedOp::Pop { keys, .. } => keys.clone(),
            BlockedOp::ZPop { keys, .. } => keys.clone(),
            BlockedOp::Move { src, dst, .. } => vec![src.clone(), dst.clone()],
            BlockedOp::StreamRead { streams, .. } => {
                streams.iter().map(|(key, _)| key.clone()).collect()
            }
            BlockedOp::StreamGroupRead { keys, .. } => keys.clone(),
        };
        let queue_keys = match &op {
            BlockedOp::Pop { keys, .. } => keys.iter().fold(Vec::new(), |mut unique, key| {
                if !unique.contains(key) {
                    unique.push(key.clone());
                }
                unique
            }),
            BlockedOp::ZPop { keys, .. } => keys.iter().fold(Vec::new(), |mut unique, key| {
                if !unique.contains(key) {
                    unique.push(key.clone());
                }
                unique
            }),
            BlockedOp::Move { src, .. } => vec![src.clone()],
            BlockedOp::StreamRead { streams, .. } => streams
                .iter()
                .map(|(key, _)| key.clone())
                .fold(Vec::new(), |mut unique, key| {
                    if !unique.contains(&key) {
                        unique.push(key);
                    }
                    unique
                }),
            BlockedOp::StreamGroupRead { keys, .. } => {
                keys.iter().fold(Vec::new(), |mut unique, key| {
                    if !unique.contains(key) {
                        unique.push(key.clone());
                    }
                    unique
                })
            }
        };
        let (waiter, mut receiver) = {
            let _write_permit = self.try_write_permit(&lock_keys)?;
            let mut txn = self.txn(&lock_keys, false);
            let now = Instant::now();
            if let BlockedOp::StreamRead { streams, .. } = &mut op {
                for (key, id) in streams {
                    if matches!(id, StreamReadId::AtEnd) {
                        let last_id = txn.with_stream(key, now, |stream| {
                            stream.map_or(crate::stream::StreamId::ZERO, |stream| stream.last_id)
                        })?;
                        *id = StreamReadId::After(last_id);
                    }
                }
            }
            let has_waiters = queue_keys.iter().any(|key| {
                txn.locked
                    .shard_id(self.shard_of(key))
                    .blocked
                    .get(key)
                    .is_some_and(|queue| !queue.is_empty())
            });
            let immediate = if has_waiters {
                None
            } else {
                match &op {
                    BlockedOp::Pop { keys, side, count } => {
                        let mut result = None;
                        for key in keys {
                            if let Some(values) = txn.list_pop(key, *count, *side, now)? {
                                if !values.is_empty() {
                                    let deleted = txn.list_len(key, now)? == 0;
                                    result = Some(BlockedReply::Pop(key.clone(), values, deleted));
                                    break;
                                }
                            }
                        }
                        result
                    }
                    BlockedOp::ZPop { keys, min, count } => {
                        let mut result = None;
                        for key in keys {
                            let values = txn.zpop(key, *count, *min, now)?;
                            if !values.is_empty() {
                                let deleted = txn.zcard(key, now)? == 0;
                                result = Some(BlockedReply::ZPop(key.clone(), values, deleted));
                                break;
                            }
                        }
                        result
                    }
                    BlockedOp::Move { src, dst, from, to } => {
                        let destination_created = txn.exists(std::slice::from_ref(dst), now) == 0;
                        match txn.list_move(src, dst, *from, *to, now)? {
                            Some(value) => {
                                let source_deleted = src != dst && txn.list_len(src, now)? == 0;
                                Some(BlockedReply::Move(
                                    value,
                                    destination_created,
                                    source_deleted,
                                ))
                            }
                            None => None,
                        }
                    }
                    BlockedOp::StreamRead { .. } | BlockedOp::StreamGroupRead { .. } => {
                        try_stream_read(&mut txn, &op, now)?
                    }
                }
            };
            if immediate.is_some() {
                return Ok(immediate);
            }

            let (sender, receiver) = oneshot::channel();
            let waiter = Arc::new(ListWaiter {
                op,
                keys: queue_keys,
                claimed: AtomicBool::new(false),
                registered: AtomicBool::new(true),
                sender: Mutex::new(Some(sender)),
            });
            for key in &waiter.keys {
                txn.locked
                    .shard_id(self.shard_of(key))
                    .blocked
                    .entry(key.clone())
                    .or_default()
                    .push_back(waiter.clone());
            }
            self.blocked_clients.fetch_add(1, Relaxed);
            (waiter, receiver)
        };
        let _guard = WaiterGuard {
            store: self,
            waiter: waiter.clone(),
        };
        for key in &waiter.keys {
            self.serve_blocked(key);
        }
        let result = match timeout {
            Some(timeout) => match tokio::time::timeout(timeout, &mut receiver).await {
                Ok(result) => result.ok(),
                Err(_) => {
                    let mut sender = waiter.sender.lock();
                    match receiver.try_recv() {
                        Ok(result) => Some(result),
                        Err(_) => {
                            sender.take();
                            self.blocked_timeouts_total.fetch_add(1, Relaxed);
                            None
                        }
                    }
                }
            },
            None => receiver.await.ok(),
        };
        match result {
            Some(result) => result.map(Some),
            None => Ok(None),
        }
    }

    fn unregister_waiter(&self, waiter: &ListWaiter) {
        if !waiter.registered.swap(false, Relaxed) {
            return;
        }
        for key in &waiter.keys {
            let mut shard = self.lock(key);
            if let Some(queue) = shard.blocked.get_mut(key) {
                queue.retain(|entry| !std::ptr::eq(Arc::as_ptr(entry), waiter));
                if queue.is_empty() {
                    shard.blocked.remove(key);
                }
            }
        }
        self.blocked_clients.fetch_sub(1, Relaxed);
    }

    pub(crate) fn serve_blocked(&self, key: &[u8]) {
        loop {
            let waiter = {
                let shard = self.lock(key);
                shard.blocked.get(key).and_then(VecDeque::front).cloned()
            };
            let Some(waiter) = waiter else { return };
            if waiter
                .claimed
                .compare_exchange(false, true, Relaxed, Relaxed)
                .is_err()
            {
                return;
            }
            let keys = match &waiter.op {
                BlockedOp::Pop { keys, .. } => keys.clone(),
                BlockedOp::ZPop { keys, .. } => keys.clone(),
                BlockedOp::Move { src, dst, .. } => vec![src.clone(), dst.clone()],
                BlockedOp::StreamRead { streams, .. } => {
                    streams.iter().map(|(key, _)| key.clone()).collect()
                }
                BlockedOp::StreamGroupRead { keys, .. } => keys.clone(),
            };
            let mut txn = self.txn(&keys, false);
            let base = txn.effects.len();
            let now = Instant::now();
            let operation = match &waiter.op {
                BlockedOp::Pop { keys, side, count } => {
                    let mut result = None;
                    for key in keys {
                        let queue_head = txn
                            .locked
                            .shard_id(self.shard_of(key))
                            .blocked
                            .get(key)
                            .and_then(VecDeque::front)
                            .is_some_and(|front| Arc::ptr_eq(front, &waiter));
                        if !queue_head {
                            continue;
                        }
                        match txn.list_pop(key, *count, *side, now) {
                            Ok(Some(values)) if !values.is_empty() => {
                                let deleted = txn
                                    .list_len(key, now)
                                    .expect("popped list remains readable")
                                    == 0;
                                result = Some((BlockedReply::Pop(key.clone(), values, deleted), 0));
                                break;
                            }
                            Ok(_) => {}
                            Err(error) => {
                                let sender = waiter.sender.lock().take();
                                drop(txn);
                                if let Some(sender) = sender {
                                    let _ = sender.send(Err(error));
                                }
                                self.unregister_waiter(&waiter);
                                return;
                            }
                        }
                    }
                    result.map(|(reply, _)| reply)
                }
                BlockedOp::ZPop { keys, min, count } => {
                    let mut result = None;
                    for key in keys {
                        let queue_head = txn
                            .locked
                            .shard_id(self.shard_of(key))
                            .blocked
                            .get(key)
                            .and_then(VecDeque::front)
                            .is_some_and(|front| Arc::ptr_eq(front, &waiter));
                        if !queue_head {
                            continue;
                        }
                        match txn.zpop(key, *count, *min, now) {
                            Ok(values) if !values.is_empty() => {
                                let deleted = txn
                                    .zcard(key, now)
                                    .expect("popped sorted set remains readable")
                                    == 0;
                                result = Some(BlockedReply::ZPop(key.clone(), values, deleted));
                                break;
                            }
                            Ok(_) => {}
                            Err(error) => {
                                let sender = waiter.sender.lock().take();
                                drop(txn);
                                if let Some(sender) = sender {
                                    let _ = sender.send(Err(error));
                                }
                                self.unregister_waiter(&waiter);
                                return;
                            }
                        }
                    }
                    result
                }
                BlockedOp::Move { src, dst, from, to } => {
                    let destination_created = txn.exists(std::slice::from_ref(dst), now) == 0;
                    match txn.list_move(src, dst, *from, *to, now) {
                        Ok(Some(value)) => {
                            let source_deleted = src != dst
                                && txn
                                    .list_len(src, now)
                                    .expect("moved source list remains readable")
                                    == 0;
                            Some(BlockedReply::Move(
                                value,
                                destination_created,
                                source_deleted,
                            ))
                        }
                        Ok(None) => None,
                        Err(error) => {
                            let sender = waiter.sender.lock().take();
                            drop(txn);
                            if let Some(sender) = sender {
                                let _ = sender.send(Err(error));
                            }
                            self.unregister_waiter(&waiter);
                            return;
                        }
                    }
                }
                BlockedOp::StreamRead { .. } | BlockedOp::StreamGroupRead { .. } => {
                    let is_head_for_all = waiter.keys.iter().all(|key| {
                        txn.locked
                            .shard_id(self.shard_of(key))
                            .blocked
                            .get(key)
                            .and_then(VecDeque::front)
                            .is_some_and(|front| Arc::ptr_eq(front, &waiter))
                    });
                    if !is_head_for_all {
                        None
                    } else {
                        match try_stream_read(&mut txn, &waiter.op, now) {
                            Ok(reply) => reply,
                            Err(error) => {
                                let sender = waiter.sender.lock().take();
                                drop(txn);
                                if let Some(sender) = sender {
                                    let _ = sender.send(Err(error));
                                }
                                self.unregister_waiter(&waiter);
                                return;
                            }
                        }
                    }
                }
            };
            let Some(reply) = operation else {
                waiter.claimed.store(false, Relaxed);
                return;
            };
            let sent = {
                let mut sender = waiter.sender.lock();
                sender
                    .take()
                    .is_some_and(|sender| sender.send(Ok(reply.clone())).is_ok())
            };
            if !sent && !matches!(&waiter.op, BlockedOp::StreamGroupRead { .. }) {
                match (&waiter.op, reply) {
                    (BlockedOp::Pop { side, .. }, BlockedReply::Pop(key, values, _)) => {
                        for value in values.into_iter().rev() {
                            let _ = txn.list_push(key.clone(), vec![value], *side, false, now);
                        }
                    }
                    (BlockedOp::Move { src, dst, from, to }, BlockedReply::Move(_, _, _)) => {
                        let _ = txn.list_move(dst, src, *to, *from, now);
                    }
                    (BlockedOp::ZPop { .. }, BlockedReply::ZPop(key, values, _)) => {
                        let pairs = values
                            .into_iter()
                            .map(|(member, score)| (score, member))
                            .collect::<Vec<_>>();
                        let _ = txn.zadd(key, &pairs, ZAddOptions::default(), now);
                    }
                    (BlockedOp::StreamRead { .. }, BlockedReply::StreamRead(_)) => {}
                    _ => unreachable!("waiter reply and operation differ"),
                }
                txn.effects.truncate(base);
            }
            drop(txn);
            if sent {
                self.blocked_served_total.fetch_add(1, Relaxed);
            }
            self.unregister_waiter(&waiter);
            if !sent {
                return;
            }
        }
    }

    pub fn zadd(
        &self,
        key: Bytes,
        pairs: &[(f64, Bytes)],
        options: ZAddOptions,
        now: Instant,
    ) -> Result<ZAddResult, StoreError> {
        self.txn(std::slice::from_ref(&key), false)
            .zadd(key, pairs, options, now)
    }

    pub fn zrem(&self, key: &[u8], members: &[Bytes], now: Instant) -> Result<i64, StoreError> {
        let keys = [Bytes::copy_from_slice(key)];
        self.txn(&keys, false).zrem(key, members, now)
    }

    pub fn zpop(
        &self,
        key: &[u8],
        count: usize,
        min: bool,
        now: Instant,
    ) -> Result<Vec<(Bytes, f64)>, StoreError> {
        let keys = [Bytes::copy_from_slice(key)];
        self.txn(&keys, false).zpop(key, count, min, now)
    }

    pub fn zcard(&self, key: &[u8], now: Instant) -> Result<usize, StoreError> {
        let keys = [Bytes::copy_from_slice(key)];
        self.txn(&keys, false).zcard(key, now)
    }

    pub fn zscore(
        &self,
        key: &[u8],
        member: &[u8],
        now: Instant,
    ) -> Result<Option<f64>, StoreError> {
        let keys = [Bytes::copy_from_slice(key)];
        self.txn(&keys, false).zscore(key, member, now)
    }

    pub fn zrank(
        &self,
        key: &[u8],
        member: &[u8],
        reverse: bool,
        now: Instant,
    ) -> Result<Option<u32>, StoreError> {
        let keys = [Bytes::copy_from_slice(key)];
        self.txn(&keys, false).zrank(key, member, reverse, now)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "The read API mirrors score bounds, direction, pagination, and transaction time."
    )]
    pub fn zrange_score(
        &self,
        key: &[u8],
        min: f64,
        min_exclusive: bool,
        max: f64,
        max_exclusive: bool,
        reverse: bool,
        offset: usize,
        limit: Option<usize>,
        now: Instant,
    ) -> Result<Vec<(Bytes, f64)>, StoreError> {
        let keys = [Bytes::copy_from_slice(key)];
        self.txn(&keys, false).zrange_score(
            key,
            min,
            min_exclusive,
            max,
            max_exclusive,
            reverse,
            offset,
            limit,
            now,
        )
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "The read API mirrors rank bounds, direction, pagination, and transaction time."
    )]
    pub fn zrange_rank(
        &self,
        key: &[u8],
        start: u32,
        stop: u32,
        reverse: bool,
        offset: usize,
        limit: Option<usize>,
        now: Instant,
    ) -> Result<Vec<(Bytes, f64)>, StoreError> {
        let keys = [Bytes::copy_from_slice(key)];
        self.txn(&keys, false)
            .zrange_rank(key, start, stop, reverse, offset, limit, now)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "The read API mirrors lex bounds, direction, pagination, and transaction time."
    )]
    pub fn zrange_lex(
        &self,
        key: &[u8],
        min: Option<(Bytes, bool)>,
        max: Option<(Bytes, bool)>,
        reverse: bool,
        offset: usize,
        limit: Option<usize>,
        now: Instant,
    ) -> Result<Vec<(Bytes, f64)>, StoreError> {
        let keys = [Bytes::copy_from_slice(key)];
        self.txn(&keys, false)
            .zrange_lex(key, min, max, reverse, offset, limit, now)
    }

    pub fn list_push(
        &self,
        key: Bytes,
        values: Vec<Bytes>,
        side: ListSide,
        only_existing: bool,
        now: Instant,
    ) -> Result<Option<usize>, StoreError> {
        let mut sink = EffectSink::Journal;
        let ready = !values.is_empty();
        let ready_key = key.clone();
        let result =
            self.lock(&key)
                .list_push(self, key, values, side, only_existing, now, &mut sink);
        if ready && result.is_ok() {
            self.serve_blocked(&ready_key);
        }
        result
    }

    pub fn list_pop(
        &self,
        key: &[u8],
        count: usize,
        side: ListSide,
        now: Instant,
    ) -> Result<Option<Vec<Bytes>>, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key)
            .list_pop(self, key, count, side, now, &mut sink)
    }

    pub fn list_len(&self, key: &[u8], now: Instant) -> Result<usize, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).list_len(self, key, now, &mut sink)
    }

    pub fn list_range(
        &self,
        key: &[u8],
        start: i64,
        stop: i64,
        now: Instant,
    ) -> Result<Vec<Bytes>, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key)
            .list_range(self, key, start, stop, now, &mut sink)
    }

    pub fn list_positions(
        &self,
        key: &[u8],
        element: &[u8],
        rank: i64,
        count: Option<usize>,
        maxlen: Option<usize>,
        now: Instant,
    ) -> Result<Vec<i64>, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key)
            .list_positions(self, key, element, rank, count, maxlen, now, &mut sink)
    }

    pub fn list_index(
        &self,
        key: &[u8],
        index: i64,
        now: Instant,
    ) -> Result<Option<Bytes>, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).list_index(self, key, index, now, &mut sink)
    }

    pub fn list_set(
        &self,
        key: &[u8],
        index: i64,
        value: Bytes,
        now: Instant,
    ) -> Result<(), StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key)
            .list_set(self, key, index, value, now, &mut sink)
    }

    pub fn list_trim(
        &self,
        key: &[u8],
        start: i64,
        stop: i64,
        now: Instant,
    ) -> Result<(), StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key)
            .list_trim(self, key, start, stop, now, &mut sink)
    }

    pub fn list_rem(
        &self,
        key: &[u8],
        count: i64,
        value: &[u8],
        now: Instant,
    ) -> Result<usize, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key)
            .list_rem(self, key, count, value, now, &mut sink)
    }

    pub fn list_move(
        &self,
        src: Bytes,
        dst: Bytes,
        from: ListSide,
        to: ListSide,
        now: Instant,
    ) -> Result<Option<Bytes>, StoreError> {
        let keys = [src.clone(), dst.clone()];
        let result = {
            let mut txn = self.txn(&keys, false);
            txn.list_move(&src, &dst, from, to, now)
        };
        if result.as_ref().is_ok_and(Option::is_some) {
            self.serve_blocked(&dst);
        }
        result
    }

    pub fn set(
        &self,
        key: Bytes,
        val: Bytes,
        opts: SetOpts,
        now: Instant,
    ) -> Result<(bool, Option<Bytes>), StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(&key).set(self, key, val, opts, now, &mut sink)
    }

    /// `INCRBY`. Keeps any existing TTL, like Redis.
    pub fn incr_by(&self, key: &[u8], delta: i64, now: Instant) -> Result<i64, StoreError> {
        let mut sink = EffectSink::Journal;
        self.lock(key).incr_by(self, key, delta, now, &mut sink)
    }

    /// `DEL`: removes all keys atomically, returning how many existed.
    pub fn del<K: AsRef<[u8]>>(&self, keys: &[K], now: Instant) -> i64 {
        let mut m = self.lock_many(keys);
        let mut sink = EffectSink::Journal;
        let mut gone: Vec<Bytes> = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            if m.shard(i).del_key(self, k.as_ref(), now, &mut sink) {
                gone.push(Bytes::copy_from_slice(k.as_ref()));
            }
        }
        sink.del(self, &gone);
        gone.len() as i64
    }

    /// `EXISTS`: counts live keys; repeated keys count repeatedly.
    pub fn exists<K: AsRef<[u8]>>(&self, keys: &[K], now: Instant) -> i64 {
        let mut m = self.lock_many(keys);
        let mut sink = EffectSink::Journal;
        (0..keys.len())
            .filter(|&i| m.shard(i).exists(self, keys[i].as_ref(), now, &mut sink))
            .count() as i64
    }

    /// `MGET`: a consistent snapshot of all keys.
    pub fn mget<K: AsRef<[u8]>>(&self, keys: &[K], now: Instant) -> Vec<Option<Bytes>> {
        self.mget_checked(keys, now)
            .unwrap_or_else(|_| vec![None; keys.len()])
    }

    pub fn mget_checked<K: AsRef<[u8]>>(
        &self,
        keys: &[K],
        now: Instant,
    ) -> Result<Vec<Option<Bytes>>, StoreError> {
        let mut m = self.lock_many(keys);
        let mut sink = EffectSink::Journal;
        (0..keys.len())
            .map(|i| m.shard(i).mget(self, keys[i].as_ref(), now, &mut sink))
            .collect()
    }

    /// `MSET`: all pairs become visible at once. Clears TTLs, like Redis.
    pub fn mset(&self, pairs: Vec<(Bytes, Bytes)>, now: Instant) -> Result<(), StoreError> {
        if pairs.is_empty() {
            return Ok(());
        }
        let keys: Vec<&[u8]> = pairs.iter().map(|(k, _)| &k[..]).collect();
        let mut m = self.lock_many(&keys);
        drop(keys);
        let mut sink = EffectSink::Journal;
        self.mset_locked(&mut m, pairs, now, &mut sink)
    }

    fn mset_locked(
        &self,
        m: &mut Multi<'_>,
        pairs: Vec<(Bytes, Bytes)>,
        now: Instant,
        sink: &mut EffectSink<'_>,
    ) -> Result<(), StoreError> {
        for (key, _) in &pairs {
            let shard = m.shard_id(self.shard_of(key));
            if shard.live(key, now, self, sink).is_some_and(|entry| {
                matches!(
                    &entry.val,
                    Value::Hash(_)
                        | Value::Set(_)
                        | Value::List(_)
                        | Value::ZSet(_)
                        | Value::Stream(_)
                )
            }) {
                return Err(StoreError::WrongType);
            }
        }
        let Some(budget) = self.memory_budget() else {
            for (key, _) in &pairs {
                m.shard_id(self.shard_of(key)).live(key, now, self, sink);
            }
            sink.mset(self, &pairs);
            for (key, val) in pairs {
                let shard = m.shard_id(self.shard_of(&key));
                shard.insert(key, Value::Str(val), None, now);
            }
            return Ok(());
        };

        let mut by_shard: HashMap<usize, Vec<(Bytes, Bytes)>> = HashMap::new();
        for (key, val) in &pairs {
            let entries = by_shard.entry(self.shard_of(key)).or_default();
            if let Some((_, existing_val)) = entries.iter_mut().find(|(k, _)| k == key) {
                *existing_val = val.clone();
            } else {
                entries.push((key.clone(), val.clone()));
            }
        }

        let mut plans = HashMap::new();
        for (shard_id, shard) in &mut m.guards {
            let Some(entries) = by_shard.get(shard_id) else {
                continue;
            };
            let protected: Vec<Bytes> = entries.iter().map(|(key, _)| key.clone()).collect();
            let mut target_used = shard.used;
            for (key, val) in entries {
                let old_size = shard
                    .map
                    .get(key)
                    .map_or(0, |e| shard.accounted_entry_size(key, &e.val));
                target_used = target_used
                    .checked_sub(old_size)
                    .and_then(|used| {
                        used.checked_add(shard.accounted_entry_size(key, &Value::Str(val.clone())))
                    })
                    .ok_or(StoreError::Oom)?;
            }
            let victims = shard
                .eviction_plan(target_used, &protected, budget, self.eviction_policy())
                .ok_or(StoreError::Oom)?;
            plans.insert(*shard_id, victims);
        }

        for (key, _) in &pairs {
            m.shard_id(self.shard_of(key)).live(key, now, self, sink);
        }
        let victims: Vec<Bytes> = plans
            .values()
            .flat_map(|shard_victims| shard_victims.iter().cloned())
            .collect();
        if !victims.is_empty() {
            sink.del(self, &victims);
        }
        sink.mset(self, &pairs);

        for (shard_id, shard) in &mut m.guards {
            if let Some(victims) = plans.get(shard_id) {
                for victim in victims {
                    shard.remove(victim);
                }
            }
            if let Some(entries) = by_shard.get(shard_id) {
                for (key, val) in entries {
                    shard.insert(key.clone(), Value::Str(val.clone()), None, now);
                }
            }
        }
        if !victims.is_empty() {
            self.record_evicted(&victims);
        }
        Ok(())
    }

    /// `EXPIRE`/`PEXPIRE` with an absolute deadline; a deadline at or before
    /// `now` deletes the key. Returns whether the key existed.
    pub fn expire_at(&self, key: &[u8], at: Instant, now: Instant) -> bool {
        let mut sink = EffectSink::Journal;
        self.lock(key).expire_at(self, key, at, now, &mut sink)
    }

    /// `PERSIST`: returns whether a TTL was removed.
    pub fn persist(&self, key: &[u8], now: Instant) -> bool {
        let mut sink = EffectSink::Journal;
        self.lock(key).persist(self, key, now, &mut sink)
    }

    pub fn ttl(&self, key: &[u8], now: Instant) -> Ttl {
        let mut sink = EffectSink::Journal;
        self.lock(key).ttl(self, key, now, &mut sink)
    }

    /// `FLUSHALL`. Holds every shard lock so the journal sees one cut: no
    /// concurrent write lands on both sides of it.
    pub fn flush(&self) {
        let mut all: Vec<_> = self.shards.iter().map(|s| s.0.lock()).collect();
        let mut sink = EffectSink::Journal;
        sink.flush(self);
        for s in all.iter_mut() {
            s.clear();
        }
        drop(all);
        self.tracking.invalidate_all();
    }

    pub fn flush_checked(&self) -> Result<(), StoreError> {
        let mut all: Vec<_> = self.shards.iter().map(|s| s.0.lock()).collect();
        if all.iter().any(|shard| {
            shard
                .migrations
                .values()
                .any(|entry| entry.writers > 0 || entry.migrating)
        }) {
            return Err(StoreError::Migrating);
        }
        let mut sink = EffectSink::Journal;
        sink.flush(self);
        for shard in all.iter_mut() {
            shard.clear();
        }
        drop(all);
        self.tracking.invalidate_all();
        Ok(())
    }

    /// Active expiry: removes up to `budget` due keys per shard and skips
    /// contended shards until the next tick.
    pub fn sweep(&self, now: Instant, budget: usize) -> usize {
        if self.replica.load(Relaxed) {
            return 0;
        }
        let mut removed = 0;
        for (index, s) in self.shards.iter().enumerate() {
            let Some(mut s) = s.0.try_lock() else {
                continue;
            };
            for _ in 0..budget {
                match s.deadlines.peek() {
                    Some(Reverse((at, _))) if *at <= now => {}
                    _ => break,
                }
                let Reverse((at, key)) = s.deadlines.pop().expect("peeked");
                // Skip stale deadlines left by overwrites, PERSIST or re-EXPIRE.
                if s.map.get(&key).is_some_and(|e| e.exp == Some(at)) {
                    s.remove(&key);
                    self.log(|j| j.del(&[&key]));
                    self.record_expired(&key);
                    removed += 1;
                }
            }
            let (keys, flush) = s.take_tracking_changes();
            drop(s);
            self.finish_tracking_changes(index, keys, flush);
        }
        removed
    }

    /// Applies a journal record (AOF replay, replication) without consulting
    /// expiry time or enforcing the local memory limit.
    pub fn apply(&self, e: Effect) {
        match e {
            Effect::Set { key, val, exp } => {
                let exp = exp.map(|ms| clock().instant(ms));
                let mut s = self.lock(&key);
                self.log(|j| j.set(&key, &val, exp));
                s.insert(key, Value::Str(val), exp, Instant::now());
            }
            Effect::SetKeepTtl { key, val } => {
                let mut s = self.lock(&key);
                self.log(|j| {
                    j.effect(Effect::SetKeepTtl {
                        key: key.clone(),
                        val: val.clone(),
                    })
                });
                s.apply_set_keep_ttl(key, val, Instant::now());
            }
            Effect::SetRange { key, offset, data } => {
                let mut s = self.lock(&key);
                self.log(|j| {
                    j.effect(Effect::SetRange {
                        key: key.clone(),
                        offset,
                        data: data.clone(),
                    })
                });
                s.apply_set_range(key, offset, &data, Instant::now());
            }
            Effect::PfAdd { key, elements } => {
                let mut s = self.lock(&key);
                self.log(|j| {
                    j.effect(Effect::PfAdd {
                        key: key.clone(),
                        elements: elements.clone(),
                    })
                });
                s.apply_pfadd(&key, elements.as_slice(), Instant::now());
            }
            Effect::MSet(pairs) => self.apply_mset(pairs),
            Effect::HSet { key, fields } => {
                let mut s = self.lock(&key);
                self.log(|j| j.hset(&key, &fields));
                s.apply_hset(key, &fields, Instant::now());
            }
            Effect::HDel { key, fields } => {
                let mut s = self.lock(&key);
                self.log(|j| j.hdel(&key, &fields));
                s.apply_hdel(&key, &fields);
            }
            Effect::SAdd { key, members } => {
                let mut s = self.lock(&key);
                self.log(|j| j.sadd(&key, &members));
                s.apply_sadd(key, &members, Instant::now());
            }
            Effect::SRem { key, members } => {
                let mut s = self.lock(&key);
                self.log(|j| j.srem(&key, &members));
                s.apply_srem(&key, &members);
            }
            Effect::ZAdd { key, entries } => {
                let mut s = self.lock(&key);
                self.log(|j| j.zadd(&key, &entries));
                s.apply_zadd(key, &entries, Instant::now());
            }
            Effect::ZRem { key, members } => {
                let mut s = self.lock(&key);
                self.log(|j| j.zrem(&key, &members));
                s.apply_zrem(&key, &members);
            }
            Effect::ListPush { key, values, left } => {
                let mut s = self.lock(&key);
                self.log(|j| j.list_push(&key, &values, left));
                s.apply_list_push(key, &values, left, Instant::now());
            }
            Effect::ListInsert {
                key,
                before,
                pivot,
                value,
            } => {
                let mut s = self.lock(&key);
                s.apply_list_insert(&key, before, &pivot, &value);
                self.log(|j| {
                    j.effect(Effect::ListInsert {
                        key,
                        before,
                        pivot,
                        value,
                    })
                });
            }
            Effect::ListPop { key, count, left } => {
                let mut s = self.lock(&key);
                self.log(|j| j.list_pop(&key, count, left));
                s.apply_list_pop(&key, count, left);
            }
            Effect::ListSet { key, index, value } => {
                let mut s = self.lock(&key);
                self.log(|j| j.list_set(&key, index, &value));
                s.apply_list_set(&key, index, &value);
            }
            Effect::ListTrim { key, start, stop } => {
                let mut s = self.lock(&key);
                self.log(|j| j.list_trim(&key, start, stop));
                s.apply_list_trim(&key, start, stop);
            }
            Effect::ListRem { key, count, value } => {
                let mut s = self.lock(&key);
                self.log(|j| j.list_rem(&key, count, &value));
                s.apply_list_rem(&key, count, &value);
            }
            effect @ (Effect::XAdd { .. }
            | Effect::XDel { .. }
            | Effect::XGroupCreate { .. }
            | Effect::XGroupSetId { .. }
            | Effect::XGroupDestroy { .. }
            | Effect::XConsumerCreate { .. }
            | Effect::XConsumerDel { .. }
            | Effect::XDeliver { .. }
            | Effect::XAck { .. }
            | Effect::XClaimSet { .. }
            | Effect::XStreamMeta { .. }
            | Effect::XConsumerState { .. }) => self.apply_txn(vec![effect]),
            Effect::Del(keys) => {
                let mut m = self.lock_many(&keys);
                self.log(|j| j.del(&keys));
                for (i, k) in keys.iter().enumerate() {
                    let shard = m.shard(i);
                    if shard.map.contains_key(k) {
                        shard.remove(k);
                    } else {
                        shard.bump_watch(k);
                    }
                }
            }
            Effect::ExpireAt(key, ms) => {
                let at = clock().instant(ms);
                let mut s = self.lock(&key);
                if let Some(e) = s.map.get_mut(&key) {
                    self.log(|j| j.expire_at(&key, at));
                    e.exp = Some(at);
                    s.bump_watch(&key);
                    s.push_deadline(at, key);
                } else {
                    s.bump_watch(&key);
                }
            }
            Effect::Persist(key) => {
                let mut s = self.lock(&key);
                if let Some(e) = s.map.get_mut(&key) {
                    e.exp = None;
                    self.log(|j| j.persist(&key));
                    s.bump_watch(&key);
                } else {
                    s.bump_watch(&key);
                }
            }
            Effect::Flush => self.flush(),
            Effect::FlushShards(shards) => {
                self.apply_txn(vec![Effect::FlushShards(shards)]);
            }
            Effect::Txn(effects) => self.apply_txn(effects),
        }
    }

    fn apply_txn(&self, effects: Vec<Effect>) {
        let mut keys = Vec::new();
        let mut global = false;
        for effect in &effects {
            match effect {
                Effect::Set { key, .. }
                | Effect::SetKeepTtl { key, .. }
                | Effect::SetRange { key, .. }
                | Effect::PfAdd { key, .. }
                | Effect::HSet { key, .. }
                | Effect::HDel { key, .. }
                | Effect::SAdd { key, .. }
                | Effect::SRem { key, .. }
                | Effect::ZAdd { key, .. }
                | Effect::ZRem { key, .. }
                | Effect::ListPush { key, .. }
                | Effect::ListInsert { key, .. }
                | Effect::ListPop { key, .. }
                | Effect::ListSet { key, .. }
                | Effect::ListTrim { key, .. }
                | Effect::ListRem { key, .. }
                | Effect::XAdd { key, .. }
                | Effect::XDel { key, .. }
                | Effect::XGroupCreate { key, .. }
                | Effect::XGroupSetId { key, .. }
                | Effect::XGroupDestroy { key, .. }
                | Effect::XConsumerCreate { key, .. }
                | Effect::XConsumerDel { key, .. }
                | Effect::XDeliver { key, .. }
                | Effect::XAck { key, .. }
                | Effect::XClaimSet { key, .. }
                | Effect::XStreamMeta { key, .. }
                | Effect::XConsumerState { key, .. }
                | Effect::ExpireAt(key, _)
                | Effect::Persist(key) => keys.push(key.clone()),
                Effect::MSet(pairs) => keys.extend(pairs.iter().map(|(key, _)| key.clone())),
                Effect::Del(del_keys) => keys.extend(del_keys.iter().cloned()),
                Effect::Flush | Effect::FlushShards(_) => global = true,
                Effect::Txn(_) => unreachable!("nested transaction effect"),
            }
        }
        let mut txn = self.txn(&keys, global);
        txn.apply_record(&effects);
    }

    fn apply_mset(&self, pairs: Vec<(Bytes, Bytes)>) {
        let now = Instant::now();
        let keys: Vec<&[u8]> = pairs.iter().map(|(key, _)| &key[..]).collect();
        let mut m = self.lock_many(&keys);
        drop(keys);
        self.log(|j| j.mset(&pairs));
        for (i, (key, val)) in pairs.into_iter().enumerate() {
            m.shard(i).insert(key, Value::Str(val), None, now);
        }
    }

    /// In replica mode an expired key is hidden from reads but stays until
    /// the leader's `DEL` arrives. Expiring locally would diverge: with the
    /// replica's clock ahead, it would drop a key the leader then `PERSIST`s.
    pub fn set_replica(&self, on: bool) {
        self.replica.store(on, Relaxed);
    }

    /// `(keys, digest)` of the raw contents, independent of shard layout and
    /// insertion order. Two servers with equal digests hold the same keys,
    /// values and deadlines (up to a 64-bit collision).
    pub fn digest(&self) -> (usize, u64) {
        let (mut n, mut x) = (0, 0u64);
        for i in 0..self.shards.len() {
            for (key, value, exp) in self.dump_shard(i) {
                x ^= digest_entry(&key, &value, exp);
                n += 1;
            }
        }
        (n, x)
    }

    /// Copies one shard for a snapshot: `(key, value, deadline in Unix ms)`.
    /// Values are reference-counted, so the lock is held for a pointer copy
    /// per key, and only for this shard.
    pub fn dump_shard(&self, i: usize) -> Vec<(Bytes, Value, Option<u64>)> {
        self.dump_shard_with_marker(i, || ()).0
    }

    pub fn dump_shard_with_marker<T>(
        &self,
        i: usize,
        marker: impl FnOnce() -> T,
    ) -> (Vec<(Bytes, Value, Option<u64>)>, T) {
        let s = self.shards[i].0.lock();
        let marker = marker();
        let entries = s
            .map
            .iter()
            .map(|(k, e)| {
                (
                    k.clone(),
                    e.val.clone(),
                    e.exp.map(|at| clock().unix_ms(at)),
                )
            })
            .collect();
        (entries, marker)
    }

    /// Inserts a snapshot entry without journalling it.
    pub fn load(&self, key: Bytes, val: Bytes, exp: Option<u64>) {
        self.load_value(key, Value::Str(val), exp);
    }

    pub fn load_value(&self, key: Bytes, val: Value, exp: Option<u64>) {
        let exp = exp.map(|ms| clock().instant(ms));
        self.lock(&key).insert(key, val, exp, Instant::now());
    }

    pub fn dump_value(
        &self,
        key: &[u8],
        now: Instant,
    ) -> Result<Option<(Value, Option<u64>)>, StoreError> {
        let mut shard = self.lock(key);
        let mut sink = EffectSink::Journal;
        let Some(entry) = shard.live(key, now, self, &mut sink) else {
            return Ok(None);
        };
        entry.last_access = now;
        Ok(Some((
            entry.val.clone(),
            entry.exp.map(|expires_at| clock().unix_ms(expires_at)),
        )))
    }

    pub fn restore_value(
        &self,
        key: Bytes,
        value: Value,
        expires_at: Option<u64>,
        replace: bool,
        now: Instant,
    ) -> Result<(), StoreError> {
        let mut txn = self.txn(std::slice::from_ref(&key), false);
        if txn.exists(std::slice::from_ref(&key), now) > 0 && !replace {
            return Err(StoreError::BusyKey);
        }

        let victims = {
            let shard = txn.locked.shard_id(self.shard_of(&key));
            if let Some(budget) = self.memory_budget() {
                let old_size = shard
                    .map
                    .get(&key)
                    .map_or(0, |entry| shard.accounted_entry_size(&key, &entry.val));
                let target_used = shard
                    .used
                    .checked_sub(old_size)
                    .and_then(|used| used.checked_add(shard.accounted_entry_size(&key, &value)))
                    .ok_or(StoreError::Oom)?;
                let protected = [key.clone()];
                let victims = shard
                    .eviction_plan(target_used, &protected, budget, self.eviction_policy())
                    .ok_or(StoreError::Oom)?;
                for victim in &victims {
                    shard.remove(victim);
                }
                victims
            } else {
                Vec::new()
            }
        };
        if !victims.is_empty() {
            txn.effects.push(Effect::Del(victims.clone()));
            self.record_evicted(&victims);
        }
        if replace {
            txn.del(std::slice::from_ref(&key), now);
        }

        match value {
            Value::Str(value) => {
                txn.set(key.clone(), value, SetOpts::default(), now)?;
            }
            Value::Hash(fields) => {
                let fields: Vec<_> = fields.into_iter().collect();
                for chunk in fields.chunks(1024) {
                    txn.hset(key.clone(), chunk.to_vec(), now)?;
                }
            }
            Value::Set(members) => {
                let mut members = members.into_iter().collect::<Vec<_>>();
                members.sort_unstable();
                for chunk in members.chunks(1024) {
                    txn.sadd(key.clone(), chunk, now)?;
                }
            }
            Value::List(values) => {
                let values: Vec<_> = values.into_iter().collect();
                for chunk in values.chunks(1024) {
                    txn.list_push(key.clone(), chunk.to_vec(), ListSide::Right, false, now)?;
                }
            }
            Value::ZSet(zset) => {
                let pairs = zset
                    .ordered()
                    .into_iter()
                    .map(|(member, score)| (score, member))
                    .collect::<Vec<_>>();
                for chunk in pairs.chunks(1024) {
                    txn.zadd(key.clone(), chunk, ZAddOptions::default(), now)?;
                }
            }
            Value::Stream(stream) => {
                let now_ms = clock().unix_ms(now);
                for (id, fields) in &stream.entries {
                    txn.stream_add(
                        key.clone(),
                        StreamIdSpec::Explicit(*id),
                        fields.clone(),
                        now_ms,
                        now,
                    )?;
                }
                if stream.entries.is_empty() && stream.groups.is_empty() {
                    let temporary = Bytes::from_static(b"\0kvd-restore-empty");
                    txn.stream_create_group(
                        key.clone(),
                        temporary.clone(),
                        StreamId::ZERO,
                        None,
                        true,
                        now,
                    )?;
                    txn.stream_group_destroy(&key, &temporary, now)?;
                }
                for (group_name, group) in &stream.groups {
                    txn.stream_create_group(
                        key.clone(),
                        group_name.clone(),
                        group.last_delivered,
                        group.entries_read,
                        true,
                        now,
                    )?;
                    for consumer_name in group.consumers.keys() {
                        txn.stream_create_consumer(
                            &key,
                            group_name,
                            consumer_name.clone(),
                            now_ms,
                            now,
                        )?;
                    }
                    for (id, pending) in &group.pel {
                        txn.stream_claim_set(
                            &key,
                            group_name,
                            pending.consumer.clone(),
                            pending.delivery_ms,
                            &[(*id, pending.count)],
                            true,
                            now,
                        )?;
                    }
                    txn.stream_group_set_id(
                        &key,
                        group_name,
                        group.last_delivered,
                        group.entries_read,
                        now,
                    )?;
                    for (consumer_name, consumer) in &group.consumers {
                        txn.stream_restore_consumer_state(
                            &key,
                            group_name,
                            consumer_name,
                            consumer.seen_ms,
                            consumer.active_ms,
                            now,
                        )?;
                    }
                }
                txn.stream_restore_metadata(
                    &key,
                    stream.last_id,
                    stream.entries_added,
                    stream.max_deleted_id,
                    now,
                )?;
            }
        }
        if let Some(expires_at) = expires_at {
            txn.expire_at(&key, clock().instant(expires_at), now);
        }
        Ok(())
    }

    #[cfg(test)]
    fn deadlines(&self) -> usize {
        self.shards.iter().map(|s| s.0.lock().deadlines.len()).sum()
    }

    #[cfg(test)]
    fn check_invariants(&self) {
        for (shard_id, shard) in self.shards.iter().enumerate() {
            let shard = shard.0.lock();
            assert_eq!(shard.keys.len(), shard.map.len());
            assert!(shard.map.keys().all(|key| self.shard_of(key) == shard_id));
            let used: usize = shard
                .map
                .iter()
                .map(|(key, entry)| shard.accounted_entry_size(key, &entry.val))
                .sum();
            assert_eq!(shard.used, used);
            if let Some(slot_keys) = &shard.slot_keys {
                let mut expected: HashMap<u16, HashSet<Bytes>> = HashMap::new();
                for key in shard.map.keys() {
                    expected
                        .entry(key_slot(key))
                        .or_default()
                        .insert(key.clone());
                }
                assert_eq!(slot_keys, &expected);
            }
            for (key, entry) in &shard.map {
                assert_eq!(shard.keys[entry.slot as usize], *key);
            }
        }
    }

    #[cfg(test)]
    fn check_budget(&self) {
        if let Some(budget) = self.memory_budget() {
            for shard in &self.shards {
                let shard = shard.0.lock();
                assert!(
                    shard.used <= budget,
                    "shard used {} exceeds budget {budget}",
                    shard.used
                );
            }
        }
    }
}

struct ShardGuard<'a> {
    store: &'a Store,
    index: usize,
    guard: Option<MutexGuard<'a, Shard>>,
}

impl Deref for ShardGuard<'_> {
    type Target = Shard;

    fn deref(&self) -> &Self::Target {
        self.guard.as_deref().expect("shard guard is present")
    }
}

impl DerefMut for ShardGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.guard.as_deref_mut().expect("shard guard is present")
    }
}

impl Drop for ShardGuard<'_> {
    fn drop(&mut self) {
        let mut guard = self.guard.take().expect("shard guard is present");
        let (keys, flush) = guard.take_tracking_changes();
        drop(guard);
        self.store.finish_tracking_changes(self.index, keys, flush);
    }
}

struct Multi<'a> {
    store: &'a Store,
    idx: Vec<usize>,
    guards: Vec<(usize, MutexGuard<'a, Shard>)>,
}

impl Multi<'_> {
    /// The locked shard holding the `i`-th key.
    fn shard(&mut self, i: usize) -> &mut Shard {
        let want = self.idx[i];
        self.shard_id(want)
    }

    fn shard_id(&mut self, want: usize) -> &mut Shard {
        let at = self
            .guards
            .binary_search_by_key(&want, |(i, _)| *i)
            .expect("locked");
        &mut self.guards[at].1
    }
}

impl Drop for Multi<'_> {
    fn drop(&mut self) {
        let changes = self
            .guards
            .iter_mut()
            .map(|(index, shard)| {
                let (keys, flush) = shard.take_tracking_changes();
                (*index, keys, flush)
            })
            .collect::<Vec<_>>();
        let guards = std::mem::take(&mut self.guards);
        drop(guards);
        if changes.iter().any(|(_, _, flush)| *flush) {
            self.store.tracking.invalidate_all();
        } else {
            self.store.tracking.invalidate_many(
                changes
                    .into_iter()
                    .map(|(index, keys, _)| (index, keys))
                    .collect(),
            );
        }
    }
}

pub struct Txn<'a> {
    store: &'a Store,
    locked: Multi<'a>,
    effects: Vec<Effect>,
}

impl Txn<'_> {
    pub fn get(&mut self, key: &[u8], now: Instant) -> Option<Bytes> {
        self.get_checked(key, now).ok().flatten()
    }

    pub fn get_checked(&mut self, key: &[u8], now: Instant) -> Result<Option<Bytes>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .get(store, key, now, &mut sink)
    }

    pub fn key_type(&mut self, key: &[u8], now: Instant) -> Option<ValueType> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .key_type(store, key, now, &mut sink)
    }

    pub fn object_info(
        &mut self,
        key: &[u8],
        now: Instant,
    ) -> Option<(Value, Option<u64>, Duration)> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let entry = self
            .locked
            .shard_id(store.shard_of(key))
            .live(key, now, store, &mut sink)?;
        Some((
            entry.val.clone(),
            entry.exp.map(|expires_at| clock().unix_ms(expires_at)),
            now.saturating_duration_since(entry.last_access),
        ))
    }

    pub fn expiration_ms(&mut self, key: &[u8], now: Instant) -> Option<Option<u64>> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let entry = self
            .locked
            .shard_id(store.shard_of(key))
            .live(key, now, store, &mut sink)?;
        Some(entry.exp.map(|expires_at| clock().unix_ms(expires_at)))
    }

    pub fn touch(&mut self, keys: &[Bytes], now: Instant) -> usize {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        keys.iter()
            .filter(|key| {
                let shard = self.locked.shard_id(store.shard_of(key));
                let Some(entry) = shard.live(key, now, store, &mut sink) else {
                    return false;
                };
                entry.last_access = now;
                true
            })
            .count()
    }

    pub fn replace_value(
        &mut self,
        key: Bytes,
        value: Value,
        expires_at: Option<u64>,
        now: Instant,
    ) -> Result<(), StoreError> {
        self.del(std::slice::from_ref(&key), now);
        self.effects.push(Effect::Del(vec![key.clone()]));
        match value {
            Value::Str(value) => {
                self.set(
                    key.clone(),
                    value,
                    SetOpts {
                        expires_at: expires_at.map(|at| clock().instant(at)),
                        ..SetOpts::default()
                    },
                    now,
                )?;
            }
            Value::Hash(fields) => {
                let fields = fields.into_iter().collect::<Vec<_>>();
                for chunk in fields.chunks(1024) {
                    self.hset(key.clone(), chunk.to_vec(), now)?;
                }
            }
            Value::Set(members) => {
                let mut members = members.into_iter().collect::<Vec<_>>();
                members.sort_unstable();
                for chunk in members.chunks(1024) {
                    self.sadd(key.clone(), chunk, now)?;
                }
            }
            Value::List(values) => {
                let values = values.into_iter().collect::<Vec<_>>();
                for chunk in values.chunks(1024) {
                    self.list_push(key.clone(), chunk.to_vec(), ListSide::Right, false, now)?;
                }
            }
            Value::ZSet(zset) => {
                let pairs = zset
                    .ordered()
                    .into_iter()
                    .map(|(member, score)| (score, member))
                    .collect::<Vec<_>>();
                for chunk in pairs.chunks(1024) {
                    self.zadd(key.clone(), chunk, ZAddOptions::default(), now)?;
                }
            }
            Value::Stream(stream) => {
                let now_ms = clock().unix_ms(now);
                for (id, fields) in &stream.entries {
                    self.stream_add(
                        key.clone(),
                        StreamIdSpec::Explicit(*id),
                        fields.clone(),
                        now_ms,
                        now,
                    )?;
                }
                if stream.entries.is_empty() && stream.groups.is_empty() {
                    let temporary = Bytes::from_static(b"\0kvd-restore-empty");
                    self.stream_create_group(
                        key.clone(),
                        temporary.clone(),
                        StreamId::ZERO,
                        None,
                        true,
                        now,
                    )?;
                    self.stream_group_destroy(&key, &temporary, now)?;
                }
                for (group_name, group) in &stream.groups {
                    self.stream_create_group(
                        key.clone(),
                        group_name.clone(),
                        group.last_delivered,
                        group.entries_read,
                        true,
                        now,
                    )?;
                    for consumer_name in group.consumers.keys() {
                        self.stream_create_consumer(
                            &key,
                            group_name,
                            consumer_name.clone(),
                            now_ms,
                            now,
                        )?;
                    }
                    for (id, pending) in &group.pel {
                        self.stream_claim_set(
                            &key,
                            group_name,
                            pending.consumer.clone(),
                            pending.delivery_ms,
                            &[(*id, pending.count)],
                            true,
                            now,
                        )?;
                    }
                    self.stream_group_set_id(
                        &key,
                        group_name,
                        group.last_delivered,
                        group.entries_read,
                        now,
                    )?;
                    for (consumer_name, consumer) in &group.consumers {
                        self.stream_restore_consumer_state(
                            &key,
                            group_name,
                            consumer_name,
                            consumer.seen_ms,
                            consumer.active_ms,
                            now,
                        )?;
                    }
                }
                self.stream_restore_metadata(
                    &key,
                    stream.last_id,
                    stream.entries_added,
                    stream.max_deleted_id,
                    now,
                )?;
            }
        }
        if let Some(expires_at) = expires_at {
            self.expire_at(&key, clock().instant(expires_at), now);
        }
        Ok(())
    }

    pub fn replace_zset(
        &mut self,
        key: Bytes,
        values: Vec<(Bytes, f64)>,
        now: Instant,
    ) -> Result<(), StoreError> {
        let effects_before = self.effects.len();
        self.del(std::slice::from_ref(&key), now);
        if !self.effects[effects_before..]
            .iter()
            .any(|effect| matches!(effect, Effect::Del(keys) if keys.iter().any(|deleted| deleted == &key)))
        {
            self.effects.push(Effect::Del(vec![key.clone()]));
        }
        if !values.is_empty() {
            let store = self.store;
            let mut sink = EffectSink::Buffer(&mut self.effects);
            self.locked
                .shard_id(store.shard_of(&key))
                .replace_zset(store, key, values, now, &mut sink)?;
        }
        Ok(())
    }

    pub fn replace_list(
        &mut self,
        key: Bytes,
        values: &[Bytes],
        now: Instant,
    ) -> Result<(), StoreError> {
        let effects_before = self.effects.len();
        self.del(std::slice::from_ref(&key), now);
        if !self.effects[effects_before..]
            .iter()
            .any(|effect| matches!(effect, Effect::Del(keys) if keys.iter().any(|deleted| deleted == &key)))
        {
            self.effects.push(Effect::Del(vec![key.clone()]));
        }
        if !values.is_empty() {
            self.list_push(key, values.to_vec(), ListSide::Right, false, now)?;
        }
        Ok(())
    }

    pub fn scan(
        &self,
        cursor: u64,
        count: usize,
        pattern: Option<&[u8]>,
        type_filter: Option<&[u8]>,
        now: Instant,
    ) -> Option<(u64, Vec<Bytes>)> {
        let total = self.store.shards.len().checked_mul(SCAN_BUCKETS)?;
        let mut index = scan_start(cursor, total)?;
        let mut candidates = 0usize;
        let mut keys = Vec::new();
        while index < total {
            let shard_index = index / SCAN_BUCKETS;
            let bucket = index % SCAN_BUCKETS;
            let (locked_index, shard) = self.locked.guards.get(shard_index)?;
            if *locked_index != shard_index {
                return None;
            }
            scan_bucket(
                &shard.map,
                bucket,
                pattern,
                type_filter,
                now,
                &mut candidates,
                &mut keys,
            );
            index += 1;
            if candidates >= count.max(1) {
                break;
            }
        }
        Some((scan_next_cursor(index, total), keys))
    }

    pub(crate) fn collection_scan(
        &mut self,
        key: &[u8],
        options: CollectionScanOptions<'_>,
        now: Instant,
    ) -> Result<(u64, CollectionScanPage), StoreError> {
        let CollectionScanOptions {
            cursor,
            count,
            pattern,
            no_values,
            kind,
        } = options;
        let store = self.store;
        let shard = self.locked.shard_id(store.shard_of(key));
        let current_members = {
            let mut sink = EffectSink::Buffer(&mut self.effects);
            match shard.live(key, now, store, &mut sink) {
                Some(entry) => {
                    entry.last_access = now;
                    match (&entry.val, kind) {
                        (Value::Set(members), CollectionScanKind::Set) => {
                            members.iter().cloned().collect()
                        }
                        (Value::Hash(fields), CollectionScanKind::Hash) => {
                            fields.keys().cloned().collect()
                        }
                        (Value::ZSet(values), CollectionScanKind::ZSet) => values
                            .ordered()
                            .into_iter()
                            .map(|(member, _)| member)
                            .collect(),
                        _ => return Err(StoreError::WrongType),
                    }
                }
                None => Vec::new(),
            }
        };
        let (next, members) =
            store
                .scan_cursors
                .lock()
                .page(key, kind, cursor, count, current_members, now);
        let current = shard.map.get(key).map(|entry| &entry.val);
        let mut values = Vec::with_capacity(members.len());
        for member in members {
            if pattern.is_some_and(|pattern| !crate::acl::glob_match(pattern, &member)) {
                continue;
            }
            match (current, kind) {
                (Some(Value::Set(current)), CollectionScanKind::Set)
                    if current.contains(&member) =>
                {
                    values.push((member, None));
                }
                (Some(Value::Set(_)), CollectionScanKind::Set) => {}
                (Some(Value::Hash(current)), CollectionScanKind::Hash) => {
                    if let Some(value) = current.get(&member) {
                        values.push((member, (!no_values).then(|| value.clone())));
                    }
                }
                (Some(Value::ZSet(current)), CollectionScanKind::ZSet) => {
                    if let Some(score) = current.score(&member) {
                        values.push((member, Some(crate::zset::format_score(score).into())));
                    }
                }
                (None, _) => {}
                _ => return Err(StoreError::WrongType),
            }
        }
        Ok((next, values))
    }

    pub fn with_stream<T>(
        &mut self,
        key: &[u8],
        now: Instant,
        f: impl FnOnce(Option<&Stream>) -> T,
    ) -> Result<T, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(key));
        let Some(entry) = shard.live(key, now, store, &mut sink) else {
            return Ok(f(None));
        };
        entry.last_access = now;
        match &entry.val {
            Value::Stream(stream) => Ok(f(Some(stream))),
            _ => Err(StoreError::WrongType),
        }
    }

    pub fn stream_add(
        &mut self,
        key: Bytes,
        spec: StreamIdSpec,
        fields: Box<[(Bytes, Bytes)]>,
        now_ms: u64,
        now: Instant,
    ) -> Result<StreamId, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(&key));
        if shard.live(&key, now, store, &mut sink).is_some() {
            let id = match shard.map.get(&key).map(|entry| &entry.val) {
                Some(Value::Stream(stream)) => stream.resolve_id(spec, now_ms),
                Some(_) => return Err(StoreError::WrongType),
                None => unreachable!("live stream key disappeared under its shard lock"),
            }
            .map_err(|error| match error {
                AddError::Invalid => StoreError::InvalidStreamId,
                AddError::NotGreater => StoreError::StreamIdNotGreater,
            })?;
            let growth = 16
                + Stream::ENTRY_OVERHEAD
                + fields
                    .iter()
                    .map(|(field, value)| field.len() + value.len())
                    .sum::<usize>();
            shard.ensure_growth(store, &key, growth, &mut sink)?;
            let entry = shard.map.get_mut(&key).expect("live stream key");
            let Value::Stream(stream) = &mut entry.val else {
                unreachable!("stream type changed under its shard lock");
            };
            stream
                .add(id, fields.clone())
                .expect("resolved id is increasing");
            entry.last_access = now;
            shard.used += growth;
            shard.bump_watch(&key);
            sink.stream(
                store,
                Effect::XAdd {
                    key,
                    id,
                    fields: fields.into_vec(),
                },
            );
            Ok(id)
        } else {
            let mut stream = Stream::default();
            let id = stream
                .resolve_id(spec, now_ms)
                .map_err(|error| match error {
                    AddError::Invalid => StoreError::InvalidStreamId,
                    AddError::NotGreater => StoreError::StreamIdNotGreater,
                })?;
            stream
                .add(id, fields.clone())
                .expect("resolved id is increasing");
            let value = Value::Stream(Box::new(stream));
            let growth = shard.accounted_entry_size(&key, &value);
            shard.ensure_growth(store, &key, growth, &mut sink)?;
            sink.stream(
                store,
                Effect::XAdd {
                    key: key.clone(),
                    id,
                    fields: fields.into_vec(),
                },
            );
            shard.insert(key, value, None, now);
            Ok(id)
        }
    }

    pub fn stream_delete_ids(
        &mut self,
        key: &[u8],
        ids: &[StreamId],
        now: Instant,
    ) -> Result<usize, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(key));
        let Some(entry) = shard.live(key, now, store, &mut sink) else {
            return Ok(0);
        };
        entry.last_access = now;
        let Value::Stream(stream) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let deleted = ids
            .iter()
            .copied()
            .filter(|id| stream.entries.contains_key(id))
            .collect::<Vec<_>>();
        if deleted.is_empty() {
            return Ok(0);
        }
        let old_size = deleted
            .iter()
            .map(|id| {
                let fields = &stream.entries[id];
                16 + Stream::ENTRY_OVERHEAD
                    + fields
                        .iter()
                        .map(|(field, value)| field.len() + value.len())
                        .sum::<usize>()
                    + stream
                        .groups
                        .values()
                        .filter(|group| group.pel.contains_key(id))
                        .count()
                        * Stream::PEL_OVERHEAD
            })
            .sum::<usize>();
        let entry = shard.map.get_mut(key).expect("live stream");
        let Value::Stream(stream) = &mut entry.val else {
            unreachable!("stream type changed under its shard lock");
        };
        stream.delete(&deleted);
        shard.used -= old_size;
        shard.bump_watch(key);
        sink.stream(
            store,
            Effect::XDel {
                key: Bytes::copy_from_slice(key),
                ids: deleted.clone(),
            },
        );
        Ok(deleted.len())
    }

    pub fn stream_create_group(
        &mut self,
        key: Bytes,
        group_name: Bytes,
        id: StreamId,
        entries_read: Option<u64>,
        mkstream: bool,
        now: Instant,
    ) -> Result<bool, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(&key));
        let exists = shard.live(&key, now, store, &mut sink).is_some();
        if !exists && !mkstream {
            return Err(StoreError::NoSuchKey);
        }
        if exists {
            match shard.map.get(&key).map(|entry| &entry.val) {
                Some(Value::Stream(stream)) if stream.groups.contains_key(&group_name) => {
                    return Ok(false)
                }
                Some(Value::Stream(_)) => {}
                Some(_) => return Err(StoreError::WrongType),
                None => unreachable!("live key disappeared under its shard lock"),
            }
        }
        let growth = if exists {
            group_name.len() + Stream::GROUP_OVERHEAD
        } else {
            key.len()
                + ENTRY_OVERHEAD
                + usize::from(shard.slot_keys.is_some()) * SLOT_INDEX_OVERHEAD
                + group_name.len()
                + Stream::GROUP_OVERHEAD
        };
        shard.ensure_growth(store, &key, growth, &mut sink)?;
        if !exists {
            shard.insert(key.clone(), Value::Stream(Box::default()), None, now);
        }
        let entry = shard.map.get_mut(&key).expect("stream exists");
        let Value::Stream(stream) = &mut entry.val else {
            unreachable!("stream type changed under its shard lock");
        };
        stream.groups.insert(
            group_name.clone(),
            Group {
                last_delivered: id,
                entries_read,
                ..Group::default()
            },
        );
        shard.used += group_name.len() + Stream::GROUP_OVERHEAD;
        shard.bump_watch(&key);
        sink.stream(
            store,
            Effect::XGroupCreate {
                key,
                group: group_name,
                id,
                entries_read,
                mkstream,
            },
        );
        Ok(true)
    }

    pub fn stream_group_set_id(
        &mut self,
        key: &[u8],
        group_name: &[u8],
        id: StreamId,
        entries_read: Option<u64>,
        now: Instant,
    ) -> Result<bool, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(key));
        let Some(entry) = shard.live(key, now, store, &mut sink) else {
            return Err(StoreError::NoSuchKey);
        };
        entry.last_access = now;
        let Value::Stream(stream) = &mut entry.val else {
            return Err(StoreError::WrongType);
        };
        let Some(group) = stream.groups.get_mut(group_name) else {
            return Err(StoreError::NoGroup);
        };
        group.last_delivered = id;
        group.entries_read = entries_read;
        shard.bump_watch(key);
        sink.stream(
            store,
            Effect::XGroupSetId {
                key: Bytes::copy_from_slice(key),
                group: Bytes::copy_from_slice(group_name),
                id,
                entries_read,
            },
        );
        Ok(true)
    }

    pub fn stream_restore_metadata(
        &mut self,
        key: &[u8],
        last_id: StreamId,
        entries_added: u64,
        max_deleted_id: StreamId,
        now: Instant,
    ) -> Result<(), StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(key));
        let Some(entry) = shard.live(key, now, store, &mut sink) else {
            return Err(StoreError::NoSuchKey);
        };
        let Value::Stream(stream) = &mut entry.val else {
            return Err(StoreError::WrongType);
        };
        stream.last_id = last_id;
        stream.entries_added = entries_added;
        stream.max_deleted_id = max_deleted_id;
        shard.bump_watch(key);
        sink.stream(
            store,
            Effect::XStreamMeta {
                key: Bytes::copy_from_slice(key),
                last_id,
                entries_added,
                max_deleted_id,
            },
        );
        Ok(())
    }

    pub fn stream_restore_consumer_state(
        &mut self,
        key: &[u8],
        group_name: &[u8],
        consumer_name: &[u8],
        seen_ms: u64,
        active_ms: u64,
        now: Instant,
    ) -> Result<(), StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(key));
        let Some(entry) = shard.live(key, now, store, &mut sink) else {
            return Err(StoreError::NoSuchKey);
        };
        let Value::Stream(stream) = &mut entry.val else {
            return Err(StoreError::WrongType);
        };
        let Some(consumer) = stream
            .groups
            .get_mut(group_name)
            .and_then(|group| group.consumers.get_mut(consumer_name))
        else {
            return Err(StoreError::NoGroup);
        };
        consumer.seen_ms = seen_ms;
        consumer.active_ms = active_ms;
        shard.bump_watch(key);
        sink.stream(
            store,
            Effect::XConsumerState {
                key: Bytes::copy_from_slice(key),
                group: Bytes::copy_from_slice(group_name),
                consumer: Bytes::copy_from_slice(consumer_name),
                seen_ms,
                active_ms,
            },
        );
        Ok(())
    }

    pub fn stream_group_destroy(
        &mut self,
        key: &[u8],
        group_name: &[u8],
        now: Instant,
    ) -> Result<bool, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(key));
        let Some(entry) = shard.live(key, now, store, &mut sink) else {
            return Ok(false);
        };
        entry.last_access = now;
        let Value::Stream(stream) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let Some(group) = stream.groups.get(group_name) else {
            return Ok(false);
        };
        let removed_size = group_name.len()
            + Stream::GROUP_OVERHEAD
            + group.pel.len() * Stream::PEL_OVERHEAD
            + group
                .consumers
                .keys()
                .map(|name| name.len() + Stream::CONSUMER_OVERHEAD)
                .sum::<usize>();
        let entry = shard.map.get_mut(key).expect("stream exists");
        let Value::Stream(stream) = &mut entry.val else {
            unreachable!("stream type changed under its shard lock");
        };
        stream.groups.remove(group_name);
        shard.used -= removed_size;
        shard.bump_watch(key);
        sink.stream(
            store,
            Effect::XGroupDestroy {
                key: Bytes::copy_from_slice(key),
                group: Bytes::copy_from_slice(group_name),
            },
        );
        Ok(true)
    }

    pub fn stream_create_consumer(
        &mut self,
        key: &[u8],
        group_name: &[u8],
        consumer_name: Bytes,
        now_ms: u64,
        now: Instant,
    ) -> Result<bool, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(key));
        let Some(entry) = shard.live(key, now, store, &mut sink) else {
            return Err(StoreError::NoSuchKey);
        };
        entry.last_access = now;
        let Value::Stream(stream) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let Some(group) = stream.groups.get(group_name) else {
            return Err(StoreError::NoGroup);
        };
        if group.consumers.contains_key(&consumer_name) {
            return Ok(false);
        }
        shard.ensure_growth(
            store,
            key,
            consumer_name.len() + Stream::CONSUMER_OVERHEAD,
            &mut sink,
        )?;
        let entry = shard.map.get_mut(key).expect("stream exists");
        let Value::Stream(stream) = &mut entry.val else {
            unreachable!("stream type changed under its shard lock");
        };
        stream
            .groups
            .get_mut(group_name)
            .expect("group exists")
            .consumers
            .insert(
                consumer_name.clone(),
                Consumer {
                    seen_ms: now_ms,
                    active_ms: now_ms,
                    ..Consumer::default()
                },
            );
        shard.used += consumer_name.len() + Stream::CONSUMER_OVERHEAD;
        shard.bump_watch(key);
        sink.stream(
            store,
            Effect::XConsumerCreate {
                key: Bytes::copy_from_slice(key),
                group: Bytes::copy_from_slice(group_name),
                consumer: consumer_name,
                now_ms,
            },
        );
        Ok(true)
    }

    pub fn stream_delete_consumer(
        &mut self,
        key: &[u8],
        group_name: &[u8],
        consumer_name: &[u8],
        now: Instant,
    ) -> Result<Option<usize>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(key));
        let Some(entry) = shard.live(key, now, store, &mut sink) else {
            return Err(StoreError::NoSuchKey);
        };
        entry.last_access = now;
        let Value::Stream(stream) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let Some(group) = stream.groups.get(group_name) else {
            return Err(StoreError::NoGroup);
        };
        let Some(consumer) = group.consumers.get(consumer_name) else {
            return Ok(None);
        };
        let pending = consumer.pel.len();
        let removed =
            pending * Stream::PEL_OVERHEAD + consumer_name.len() + Stream::CONSUMER_OVERHEAD;
        let entry = shard.map.get_mut(key).expect("stream exists");
        let Value::Stream(stream) = &mut entry.val else {
            unreachable!("stream type changed under its shard lock");
        };
        let group = stream.groups.get_mut(group_name).expect("group exists");
        let consumer = group
            .consumers
            .remove(consumer_name)
            .expect("consumer exists");
        for id in consumer.pel {
            group.pel.remove(&id);
        }
        shard.used -= removed;
        shard.bump_watch(key);
        sink.stream(
            store,
            Effect::XConsumerDel {
                key: Bytes::copy_from_slice(key),
                group: Bytes::copy_from_slice(group_name),
                consumer: Bytes::copy_from_slice(consumer_name),
            },
        );
        Ok(Some(pending))
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "Stream delivery records the group, consumer, cursor, and transaction time separately."
    )]
    pub fn stream_deliver(
        &mut self,
        key: &[u8],
        group_name: &[u8],
        consumer_name: Bytes,
        ids: &[StreamId],
        now_ms: u64,
        last_delivered: StreamId,
        entries_read: Option<u64>,
        now: Instant,
    ) -> Result<Vec<StreamId>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(key));
        let Some(entry) = shard.live(key, now, store, &mut sink) else {
            return Err(StoreError::NoSuchKey);
        };
        entry.last_access = now;
        let Value::Stream(stream) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let Some(group) = stream.groups.get(group_name) else {
            return Err(StoreError::NoGroup);
        };
        let ids = ids
            .iter()
            .copied()
            .filter(|id| stream.entries.contains_key(id))
            .collect::<Vec<_>>();
        let new_consumer = !group.consumers.contains_key(&consumer_name);
        let new_pending = ids.iter().filter(|id| !group.pel.contains_key(id)).count();
        let growth = usize::from(new_consumer) * (consumer_name.len() + Stream::CONSUMER_OVERHEAD)
            + new_pending * Stream::PEL_OVERHEAD;
        shard.ensure_growth(store, key, growth, &mut sink)?;
        let entry = shard.map.get_mut(key).expect("stream exists");
        let Value::Stream(stream) = &mut entry.val else {
            unreachable!("stream type changed under its shard lock");
        };
        let group = stream.groups.get_mut(group_name).expect("group exists");
        if new_consumer {
            group.consumers.insert(
                consumer_name.clone(),
                Consumer {
                    seen_ms: now_ms,
                    active_ms: now_ms,
                    ..Consumer::default()
                },
            );
        }
        for id in &ids {
            if let Some(pending) = group.pel.get(id) {
                if let Some(owner) = group.consumers.get_mut(&pending.consumer) {
                    owner.pel.remove(id);
                }
            }
            let count = group.pel.get(id).map_or(1, |pending| pending.count + 1);
            group.pel.insert(
                *id,
                Pending {
                    consumer: consumer_name.clone(),
                    delivery_ms: now_ms,
                    count,
                },
            );
            group
                .consumers
                .get_mut(&consumer_name)
                .expect("consumer exists")
                .pel
                .insert(*id);
        }
        let consumer = group
            .consumers
            .get_mut(&consumer_name)
            .expect("consumer exists");
        consumer.seen_ms = now_ms;
        consumer.active_ms = now_ms;
        group.last_delivered = last_delivered;
        group.entries_read = entries_read;
        shard.used += growth;
        shard.bump_watch(key);
        sink.stream(
            store,
            Effect::XDeliver {
                key: Bytes::copy_from_slice(key),
                group: Bytes::copy_from_slice(group_name),
                consumer: consumer_name,
                now_ms,
                last_delivered,
                entries_read,
                ids: ids.clone(),
            },
        );
        Ok(ids)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "Stream claiming records ownership, delivery metadata, options, and transaction time."
    )]
    pub fn stream_claim_set(
        &mut self,
        key: &[u8],
        group_name: &[u8],
        consumer_name: Bytes,
        delivery_ms: u64,
        ids: &[(StreamId, u64)],
        force: bool,
        now: Instant,
    ) -> Result<Vec<StreamId>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(key));
        let Some(entry) = shard.live(key, now, store, &mut sink) else {
            return Err(StoreError::NoSuchKey);
        };
        entry.last_access = now;
        let Value::Stream(stream) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let Some(group) = stream.groups.get(group_name) else {
            return Err(StoreError::NoGroup);
        };
        let ids = ids
            .iter()
            .filter(|(id, _)| {
                group.pel.contains_key(id) || (force && stream.entries.contains_key(id))
            })
            .copied()
            .collect::<Vec<_>>();
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let new_consumer = !group.consumers.contains_key(&consumer_name);
        let new_pending = ids
            .iter()
            .filter(|(id, _)| !group.pel.contains_key(id))
            .count();
        let growth = usize::from(new_consumer) * (consumer_name.len() + Stream::CONSUMER_OVERHEAD)
            + new_pending * Stream::PEL_OVERHEAD;
        shard.ensure_growth(store, key, growth, &mut sink)?;
        let entry = shard.map.get_mut(key).expect("stream exists");
        let Value::Stream(stream) = &mut entry.val else {
            unreachable!("stream type changed under its shard lock");
        };
        let group = stream.groups.get_mut(group_name).expect("group exists");
        if new_consumer {
            group
                .consumers
                .insert(consumer_name.clone(), Consumer::default());
        }
        for (id, count) in &ids {
            if let Some(pending) = group.pel.get_mut(id) {
                if let Some(owner) = group.consumers.get_mut(&pending.consumer) {
                    owner.pel.remove(id);
                }
                pending.consumer = consumer_name.clone();
                pending.delivery_ms = delivery_ms;
                pending.count = *count;
            } else {
                group.pel.insert(
                    *id,
                    Pending {
                        consumer: consumer_name.clone(),
                        delivery_ms,
                        count: *count,
                    },
                );
            }
            group
                .consumers
                .get_mut(&consumer_name)
                .expect("consumer exists")
                .pel
                .insert(*id);
        }
        let consumer = group
            .consumers
            .get_mut(&consumer_name)
            .expect("consumer exists");
        consumer.seen_ms = delivery_ms;
        consumer.active_ms = delivery_ms;
        shard.used += growth;
        shard.bump_watch(key);
        sink.stream(
            store,
            Effect::XClaimSet {
                key: Bytes::copy_from_slice(key),
                group: Bytes::copy_from_slice(group_name),
                consumer: consumer_name,
                delivery_ms,
                ids: ids.clone(),
            },
        );
        Ok(ids.into_iter().map(|(id, _)| id).collect())
    }

    pub fn stream_ack(
        &mut self,
        key: &[u8],
        group_name: &[u8],
        ids: &[StreamId],
        now: Instant,
    ) -> Result<usize, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(key));
        let Some(entry) = shard.live(key, now, store, &mut sink) else {
            return Ok(0);
        };
        entry.last_access = now;
        let Value::Stream(stream) = &entry.val else {
            return Err(StoreError::WrongType);
        };
        let Some(group) = stream.groups.get(group_name) else {
            return Ok(0);
        };
        let acked = ids
            .iter()
            .filter(|id| group.pel.contains_key(id))
            .copied()
            .collect::<Vec<_>>();
        if acked.is_empty() {
            return Ok(0);
        }
        let entry = shard.map.get_mut(key).expect("stream exists");
        let Value::Stream(stream) = &mut entry.val else {
            unreachable!("stream type changed under its shard lock");
        };
        let group = stream.groups.get_mut(group_name).expect("group exists");
        for id in &acked {
            if let Some(pending) = group.pel.remove(id) {
                if let Some(consumer) = group.consumers.get_mut(&pending.consumer) {
                    consumer.pel.remove(id);
                }
            }
        }
        shard.used -= acked.len() * Stream::PEL_OVERHEAD;
        shard.bump_watch(key);
        sink.stream(
            store,
            Effect::XAck {
                key: Bytes::copy_from_slice(key),
                group: Bytes::copy_from_slice(group_name),
                ids: acked.clone(),
            },
        );
        Ok(acked.len())
    }

    pub fn hget(
        &mut self,
        key: &[u8],
        field: &[u8],
        now: Instant,
    ) -> Result<Option<Bytes>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .hget(store, key, field, now, &mut sink)
    }

    pub fn hmget(
        &mut self,
        key: &[u8],
        fields: &[Bytes],
        now: Instant,
    ) -> Result<Vec<Option<Bytes>>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .hmget(store, key, fields, now, &mut sink)
    }

    pub fn hgetall(&mut self, key: &[u8], now: Instant) -> Result<Vec<(Bytes, Bytes)>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .hgetall(store, key, now, &mut sink)
    }

    pub fn hlen(&mut self, key: &[u8], now: Instant) -> Result<usize, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .hlen(store, key, now, &mut sink)
    }

    pub fn hexists(&mut self, key: &[u8], field: &[u8], now: Instant) -> Result<bool, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .hexists(store, key, field, now, &mut sink)
    }

    pub fn hset(
        &mut self,
        key: Bytes,
        fields: Vec<(Bytes, Bytes)>,
        now: Instant,
    ) -> Result<i64, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(&key))
            .hset(store, key, fields, false, now, &mut sink)
            .map(|(added, _)| added)
    }

    pub fn hsetnx(
        &mut self,
        key: Bytes,
        field: Bytes,
        val: Bytes,
        now: Instant,
    ) -> Result<bool, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(&key))
            .hset(store, key, vec![(field, val)], true, now, &mut sink)
            .map(|(_, inserted)| inserted)
    }

    pub fn hdel(&mut self, key: &[u8], fields: &[Bytes], now: Instant) -> Result<i64, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .hdel(store, key, fields, now, &mut sink)
    }

    pub fn sadd(&mut self, key: Bytes, members: &[Bytes], now: Instant) -> Result<i64, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(&key))
            .sadd(store, key, members, now, &mut sink)
    }

    pub fn srem(&mut self, key: &[u8], members: &[Bytes], now: Instant) -> Result<i64, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .srem(store, key, members, now, &mut sink)
    }

    pub fn sismember(
        &mut self,
        key: &[u8],
        member: &[u8],
        now: Instant,
    ) -> Result<bool, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .sismember(store, key, member, now, &mut sink)
    }

    pub fn smismember(
        &mut self,
        key: &[u8],
        members: &[Bytes],
        now: Instant,
    ) -> Result<Vec<bool>, StoreError> {
        let set = self.smembers(key, now)?.into_iter().collect::<HashSet<_>>();
        Ok(members.iter().map(|member| set.contains(member)).collect())
    }

    pub fn smembers(&mut self, key: &[u8], now: Instant) -> Result<Vec<Bytes>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .smembers(store, key, now, &mut sink)
    }

    pub fn scard(&mut self, key: &[u8], now: Instant) -> Result<usize, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .scard(store, key, now, &mut sink)
    }

    pub fn spop(
        &mut self,
        key: &[u8],
        count: usize,
        now: Instant,
    ) -> Result<Vec<Bytes>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .spop(store, key, count, now, &mut sink)
    }

    pub fn srandmember(
        &mut self,
        key: &[u8],
        count: i64,
        now: Instant,
    ) -> Result<Vec<Bytes>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .srandmember(store, key, count, now, &mut sink)
    }

    pub fn smove(
        &mut self,
        src: &[u8],
        dst: &[u8],
        member: Bytes,
        now: Instant,
    ) -> Result<bool, StoreError> {
        if src == dst {
            return self.sismember(src, &member, now);
        }
        if !self.sismember(src, &member, now)? {
            return Ok(false);
        }
        let already_in_destination = self.sismember(dst, &member, now)?;
        if already_in_destination {
            self.effects.push(Effect::SAdd {
                key: Bytes::copy_from_slice(dst),
                members: vec![member.clone()],
            });
        } else if self.sadd(
            Bytes::copy_from_slice(dst),
            std::slice::from_ref(&member),
            now,
        )? == 0
        {
            return Err(StoreError::WrongType);
        }
        Ok(self.srem(src, std::slice::from_ref(&member), now)? != 0)
    }

    fn set_values(&mut self, key: &[u8], now: Instant) -> Result<HashSet<Bytes>, StoreError> {
        Ok(self.smembers(key, now)?.into_iter().collect())
    }

    pub fn sinter(&mut self, keys: &[Bytes], now: Instant) -> Result<Vec<Bytes>, StoreError> {
        let Some((first, rest)) = keys.split_first() else {
            return Ok(Vec::new());
        };
        let mut result = self.set_values(first, now)?;
        for key in rest {
            let next = self.set_values(key, now)?;
            result.retain(|member| next.contains(member));
        }
        let mut result = result.into_iter().collect::<Vec<_>>();
        result.sort_unstable();
        Ok(result)
    }

    pub fn sintercard(
        &mut self,
        keys: &[Bytes],
        limit: Option<usize>,
        now: Instant,
    ) -> Result<usize, StoreError> {
        let intersection = self.sinter(keys, now)?;
        Ok(limit.map_or(intersection.len(), |limit| {
            if limit == 0 {
                intersection.len()
            } else {
                intersection.len().min(limit)
            }
        }))
    }

    pub fn sunion(&mut self, keys: &[Bytes], now: Instant) -> Result<Vec<Bytes>, StoreError> {
        let mut result = HashSet::new();
        for key in keys {
            result.extend(self.set_values(key, now)?);
        }
        let mut result = result.into_iter().collect::<Vec<_>>();
        result.sort_unstable();
        Ok(result)
    }

    pub fn sdiff(&mut self, keys: &[Bytes], now: Instant) -> Result<Vec<Bytes>, StoreError> {
        let Some((first, rest)) = keys.split_first() else {
            return Ok(Vec::new());
        };
        let mut result = self.set_values(first, now)?;
        for key in rest {
            let next = self.set_values(key, now)?;
            result.retain(|member| !next.contains(member));
        }
        let mut result = result.into_iter().collect::<Vec<_>>();
        result.sort_unstable();
        Ok(result)
    }

    pub fn set_store(
        &mut self,
        destination: Bytes,
        members: &[Bytes],
        now: Instant,
    ) -> Result<usize, StoreError> {
        self.del(std::slice::from_ref(&destination), now);
        if !members.is_empty() {
            self.sadd(destination, members, now)?;
        }
        Ok(members.len())
    }

    pub fn hincrby(
        &mut self,
        key: Bytes,
        field: Bytes,
        delta: i64,
        now: Instant,
    ) -> Result<i64, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(&key))
            .hincrby(store, key, field, delta, now, &mut sink)
    }

    pub fn hincrbyfloat(
        &mut self,
        key: Bytes,
        field: Bytes,
        delta: f64,
        now: Instant,
    ) -> Result<Bytes, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(&key))
            .hincrbyfloat(store, key, field, delta, now, &mut sink)
    }

    pub fn zadd(
        &mut self,
        key: Bytes,
        pairs: &[(f64, Bytes)],
        options: ZAddOptions,
        now: Instant,
    ) -> Result<ZAddResult, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(&key))
            .zadd(store, key, pairs, options, now, &mut sink)
    }

    pub fn zrem(&mut self, key: &[u8], members: &[Bytes], now: Instant) -> Result<i64, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .zrem(store, key, members, now, &mut sink)
    }

    pub fn zpop(
        &mut self,
        key: &[u8],
        count: usize,
        min: bool,
        now: Instant,
    ) -> Result<Vec<(Bytes, f64)>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .zpop(store, key, count, min, now, &mut sink)
    }

    pub fn zcard(&mut self, key: &[u8], now: Instant) -> Result<usize, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        Ok(self
            .locked
            .shard_id(store.shard_of(key))
            .with_zset(store, key, now, &mut sink, ZSet::len)?
            .unwrap_or(0))
    }

    pub fn zscore(
        &mut self,
        key: &[u8],
        member: &[u8],
        now: Instant,
    ) -> Result<Option<f64>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        Ok(self
            .locked
            .shard_id(store.shard_of(key))
            .with_zset(store, key, now, &mut sink, |zset| zset.score(member))?
            .flatten())
    }

    pub fn zrank(
        &mut self,
        key: &[u8],
        member: &[u8],
        reverse: bool,
        now: Instant,
    ) -> Result<Option<u32>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let rank = self.locked.shard_id(store.shard_of(key)).with_zset(
            store,
            key,
            now,
            &mut sink,
            |zset| {
                zset.rank(member).map(|rank| {
                    if reverse {
                        zset.len() as u32 - rank - 1
                    } else {
                        rank
                    }
                })
            },
        )?;
        Ok(rank.flatten())
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "The transaction API mirrors Redis score-range bounds, direction, and pagination."
    )]
    pub fn zrange_score(
        &mut self,
        key: &[u8],
        min: f64,
        min_exclusive: bool,
        max: f64,
        max_exclusive: bool,
        reverse: bool,
        offset: usize,
        limit: Option<usize>,
        now: Instant,
    ) -> Result<Vec<(Bytes, f64)>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        Ok(self
            .locked
            .shard_id(store.shard_of(key))
            .with_zset(store, key, now, &mut sink, |zset| {
                zset.score_range(
                    min,
                    min_exclusive,
                    max,
                    max_exclusive,
                    reverse,
                    offset,
                    limit,
                )
            })?
            .unwrap_or_default())
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "The transaction API mirrors Redis rank-range bounds, direction, and pagination."
    )]
    pub fn zrange_rank(
        &mut self,
        key: &[u8],
        start: u32,
        stop: u32,
        reverse: bool,
        offset: usize,
        limit: Option<usize>,
        now: Instant,
    ) -> Result<Vec<(Bytes, f64)>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        Ok(self
            .locked
            .shard_id(store.shard_of(key))
            .with_zset(store, key, now, &mut sink, |zset| {
                zset.range_by_rank(start, stop, reverse, offset, limit)
            })?
            .unwrap_or_default())
    }

    pub fn zset<'a>(
        &'a mut self,
        key: &[u8],
        now: Instant,
    ) -> Result<Option<&'a ZSet>, StoreError> {
        let key = Bytes::copy_from_slice(key);
        Ok(self.zsets(std::slice::from_ref(&key), now)?.pop().flatten())
    }

    pub fn zsets<'a>(
        &'a mut self,
        keys: &[Bytes],
        now: Instant,
    ) -> Result<Vec<Option<&'a ZSet>>, StoreError> {
        let store = self.store;
        for key in keys {
            let mut sink = EffectSink::Buffer(&mut self.effects);
            self.locked.shard_id(store.shard_of(key)).with_zset(
                store,
                key,
                now,
                &mut sink,
                |_| (),
            )?;
        }
        keys.iter()
            .map(|key| {
                let shard_index = store.shard_of(key);
                let (_, shard) = self
                    .locked
                    .guards
                    .iter()
                    .find(|(index, _)| *index == shard_index)
                    .expect("transaction locks every source shard");
                match shard.map.get(key).map(|entry| &entry.val) {
                    None => Ok(None),
                    Some(Value::ZSet(zset)) => Ok(Some(zset)),
                    Some(_) => Err(StoreError::WrongType),
                }
            })
            .collect()
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "The transaction API mirrors Redis lex-range bounds, direction, and pagination."
    )]
    pub fn zrange_lex(
        &mut self,
        key: &[u8],
        min: Option<(Bytes, bool)>,
        max: Option<(Bytes, bool)>,
        reverse: bool,
        offset: usize,
        limit: Option<usize>,
        now: Instant,
    ) -> Result<Vec<(Bytes, f64)>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        Ok(self
            .locked
            .shard_id(store.shard_of(key))
            .with_zset(store, key, now, &mut sink, |zset| {
                zset.lex_range(
                    min.as_ref()
                        .map(|(value, exclusive)| (&value[..], *exclusive)),
                    max.as_ref()
                        .map(|(value, exclusive)| (&value[..], *exclusive)),
                    reverse,
                    offset,
                    limit,
                )
            })?
            .unwrap_or_default())
    }

    pub fn list_push(
        &mut self,
        key: Bytes,
        values: Vec<Bytes>,
        side: ListSide,
        only_existing: bool,
        now: Instant,
    ) -> Result<Option<usize>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked.shard_id(store.shard_of(&key)).list_push(
            store,
            key,
            values,
            side,
            only_existing,
            now,
            &mut sink,
        )
    }

    pub fn list_insert(
        &mut self,
        key: Bytes,
        before: bool,
        pivot: &[u8],
        value: Bytes,
        now: Instant,
    ) -> Result<Option<usize>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked.shard_id(store.shard_of(&key)).list_insert(
            store,
            key,
            ListInsertArgs {
                before,
                pivot,
                value,
            },
            now,
            &mut sink,
        )
    }

    pub fn list_pop(
        &mut self,
        key: &[u8],
        count: usize,
        side: ListSide,
        now: Instant,
    ) -> Result<Option<Vec<Bytes>>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .list_pop(store, key, count, side, now, &mut sink)
    }

    pub fn list_len(&mut self, key: &[u8], now: Instant) -> Result<usize, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .list_len(store, key, now, &mut sink)
    }

    pub fn list_range(
        &mut self,
        key: &[u8],
        start: i64,
        stop: i64,
        now: Instant,
    ) -> Result<Vec<Bytes>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .list_range(store, key, start, stop, now, &mut sink)
    }

    pub fn list_positions(
        &mut self,
        key: &[u8],
        element: &[u8],
        rank: i64,
        count: Option<usize>,
        maxlen: Option<usize>,
        now: Instant,
    ) -> Result<Vec<i64>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .list_positions(store, key, element, rank, count, maxlen, now, &mut sink)
    }

    pub fn list_index(
        &mut self,
        key: &[u8],
        index: i64,
        now: Instant,
    ) -> Result<Option<Bytes>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .list_index(store, key, index, now, &mut sink)
    }

    pub fn list_set(
        &mut self,
        key: &[u8],
        index: i64,
        value: Bytes,
        now: Instant,
    ) -> Result<(), StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .list_set(store, key, index, value, now, &mut sink)
    }

    pub fn list_trim(
        &mut self,
        key: &[u8],
        start: i64,
        stop: i64,
        now: Instant,
    ) -> Result<(), StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .list_trim(store, key, start, stop, now, &mut sink)
    }

    pub fn list_rem(
        &mut self,
        key: &[u8],
        count: i64,
        value: &[u8],
        now: Instant,
    ) -> Result<usize, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .list_rem(store, key, count, value, now, &mut sink)
    }

    pub fn list_move(
        &mut self,
        src: &[u8],
        dst: &[u8],
        from: ListSide,
        to: ListSide,
        now: Instant,
    ) -> Result<Option<Bytes>, StoreError> {
        let store = self.store;
        let src_id = store.shard_of(src);
        let dst_id = store.shard_of(dst);
        let mut sink = EffectSink::Buffer(&mut self.effects);
        if src == dst {
            let shard = self.locked.shard_id(src_id);
            let Some(entry) = shard.live(src, now, store, &mut sink) else {
                return Ok(None);
            };
            let restore_exp = match &entry.val {
                Value::List(elements) if elements.len() == 1 => {
                    entry.exp.map(|at| clock().unix_ms(at))
                }
                _ => None,
            };
            let Value::List(elements) = &mut entry.val else {
                return Err(StoreError::WrongType);
            };
            let value = match from {
                ListSide::Left => elements.pop_front(),
                ListSide::Right => elements.pop_back(),
            };
            let Some(value) = value else {
                return Ok(None);
            };
            match to {
                ListSide::Left => elements.push_front(value.clone()),
                ListSide::Right => elements.push_back(value.clone()),
            }
            entry.last_access = now;
            shard.bump_watch(src);
            sink.list_move(store, src, dst, from, to, &value, restore_exp);
            return Ok(Some(value));
        }

        let (value, source_len) = {
            let shard = self.locked.shard_id(src_id);
            let Some(entry) = shard.live(src, now, store, &mut sink) else {
                return Ok(None);
            };
            let Value::List(elements) = &entry.val else {
                return Err(StoreError::WrongType);
            };
            (
                match from {
                    ListSide::Left => elements.front().cloned(),
                    ListSide::Right => elements.back().cloned(),
                },
                elements.len(),
            )
        };
        let Some(value) = value else {
            return Ok(None);
        };
        let dest_exists = {
            let shard = self.locked.shard_id(dst_id);
            if let Some(entry) = shard.live(dst, now, store, &mut sink) {
                if !matches!(&entry.val, Value::List(_)) {
                    return Err(StoreError::WrongType);
                }
                true
            } else {
                false
            }
        };
        let target_used = {
            let shard = self.locked.shard_id(dst_id);
            let add = value
                .len()
                .checked_add(LIST_ELEMENT_OVERHEAD)
                .and_then(|size| {
                    if dest_exists {
                        Some(size)
                    } else {
                        dst.len()
                            .checked_add(ENTRY_OVERHEAD)
                            .and_then(|entry| {
                                entry.checked_add(
                                    usize::from(shard.slot_keys.is_some()) * SLOT_INDEX_OVERHEAD,
                                )
                            })
                            .and_then(|entry| entry.checked_add(size))
                    }
                })
                .ok_or(StoreError::Oom)?;
            let reduction = if src_id == dst_id {
                value
                    .len()
                    .checked_add(LIST_ELEMENT_OVERHEAD)
                    .and_then(|size| {
                        if source_len == 1 && src != dst {
                            src.len()
                                .checked_add(ENTRY_OVERHEAD)
                                .and_then(|entry| {
                                    entry.checked_add(
                                        usize::from(shard.slot_keys.is_some())
                                            * SLOT_INDEX_OVERHEAD,
                                    )
                                })
                                .and_then(|entry| size.checked_add(entry))
                        } else {
                            Some(size)
                        }
                    })
                    .ok_or(StoreError::Oom)?
            } else {
                0
            };
            shard
                .used
                .checked_add(add)
                .and_then(|used| used.checked_sub(reduction))
                .ok_or(StoreError::Oom)?
        };
        let protected = [Bytes::copy_from_slice(src), Bytes::copy_from_slice(dst)];
        let victims = {
            let shard = self.locked.shard_id(dst_id);
            if let Some(budget) = store.memory_budget() {
                shard
                    .eviction_plan(target_used, &protected, budget, store.eviction_policy())
                    .ok_or(StoreError::Oom)?
            } else {
                Vec::new()
            }
        };
        if !victims.is_empty() {
            sink.del(store, &victims);
            let shard = self.locked.shard_id(dst_id);
            for victim in &victims {
                shard.remove(victim);
            }
            store.record_evicted(&victims);
        }
        sink.list_move(store, src, dst, from, to, &value, None);
        {
            let shard = self.locked.shard_id(src_id);
            if source_len == 1 {
                shard.remove(src);
            } else {
                let entry = shard.map.get_mut(src).expect("source list remained live");
                let Value::List(elements) = &mut entry.val else {
                    unreachable!("source list type changed while shards were locked");
                };
                match from {
                    ListSide::Left => {
                        elements.pop_front();
                    }
                    ListSide::Right => {
                        elements.pop_back();
                    }
                }
                entry.last_access = now;
                shard.used -= value.len() + LIST_ELEMENT_OVERHEAD;
                shard.bump_watch(src);
            }
        }
        {
            let shard = self.locked.shard_id(dst_id);
            match shard.map.get_mut(dst) {
                Some(entry) => {
                    let Value::List(elements) = &mut entry.val else {
                        unreachable!("destination list type changed while shards were locked");
                    };
                    match to {
                        ListSide::Left => elements.push_front(value.clone()),
                        ListSide::Right => elements.push_back(value.clone()),
                    }
                    entry.last_access = now;
                    shard.used += value.len() + LIST_ELEMENT_OVERHEAD;
                    shard.bump_watch(dst);
                }
                None => {
                    let mut elements = VecDeque::new();
                    elements.push_back(value.clone());
                    shard.insert(dst.to_vec().into(), Value::List(elements), None, now);
                }
            }
        }
        Ok(Some(value))
    }

    pub fn set(
        &mut self,
        key: Bytes,
        val: Bytes,
        opts: SetOpts,
        now: Instant,
    ) -> Result<(bool, Option<Bytes>), StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(&key))
            .set(store, key, val, opts, now, &mut sink)
    }

    pub fn set_range(
        &mut self,
        key: &[u8],
        offset: usize,
        data: &[u8],
        now: Instant,
    ) -> Result<usize, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .set_range(store, key, offset, data, now, &mut sink)
    }

    pub fn set_ranges(
        &mut self,
        key: &[u8],
        ranges: &[(usize, Bytes)],
        now: Instant,
    ) -> Result<usize, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .set_ranges(store, key, ranges, now, &mut sink)
    }

    pub(crate) fn pfadd(
        &mut self,
        key: &Bytes,
        elements: &[Bytes],
        now: Instant,
    ) -> Result<Result<bool, crate::hll::Error>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let shard = self.locked.shard_id(store.shard_of(key));
        if shard
            .migrations
            .get(key)
            .is_some_and(|migration| migration.migrating)
        {
            return Err(StoreError::Migrating);
        }
        shard.pfadd(store, key, elements, now, &mut sink)
    }

    pub fn cache_string(
        &mut self,
        key: &[u8],
        value: Bytes,
        now: Instant,
    ) -> Result<(), StoreError> {
        let store = self.store;
        self.locked
            .shard_id(store.shard_of(key))
            .cache_string(key, value, now)
    }

    pub fn incr_by(&mut self, key: &[u8], delta: i64, now: Instant) -> Result<i64, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .incr_by(store, key, delta, now, &mut sink)
    }

    pub fn del<K: AsRef<[u8]>>(&mut self, keys: &[K], now: Instant) -> i64 {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        let mut gone = Vec::new();
        for key in keys {
            let key = key.as_ref();
            if self
                .locked
                .shard_id(store.shard_of(key))
                .del_key(store, key, now, &mut sink)
            {
                gone.push(Bytes::copy_from_slice(key));
            }
        }
        sink.del(store, &gone);
        gone.len() as i64
    }

    pub fn exists<K: AsRef<[u8]>>(&mut self, keys: &[K], now: Instant) -> i64 {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        keys.iter()
            .filter(|key| {
                self.locked.shard_id(store.shard_of(key.as_ref())).exists(
                    store,
                    key.as_ref(),
                    now,
                    &mut sink,
                )
            })
            .count() as i64
    }

    pub fn mget<K: AsRef<[u8]>>(&mut self, keys: &[K], now: Instant) -> Vec<Option<Bytes>> {
        self.mget_checked(keys, now)
            .unwrap_or_else(|_| vec![None; keys.len()])
    }

    pub fn mget_checked<K: AsRef<[u8]>>(
        &mut self,
        keys: &[K],
        now: Instant,
    ) -> Result<Vec<Option<Bytes>>, StoreError> {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        keys.iter()
            .map(|key| {
                self.locked.shard_id(store.shard_of(key.as_ref())).mget(
                    store,
                    key.as_ref(),
                    now,
                    &mut sink,
                )
            })
            .collect()
    }

    pub fn mset(&mut self, pairs: Vec<(Bytes, Bytes)>, now: Instant) -> Result<(), StoreError> {
        if pairs.is_empty() {
            return Ok(());
        }
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        store.mset_locked(&mut self.locked, pairs, now, &mut sink)
    }

    pub fn msetnx(&mut self, pairs: Vec<(Bytes, Bytes)>, now: Instant) -> Result<bool, StoreError> {
        if pairs.is_empty() {
            return Ok(true);
        }
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        if pairs.iter().any(|(key, _)| {
            self.locked
                .shard_id(store.shard_of(key))
                .exists(store, key, now, &mut sink)
        }) {
            return Ok(false);
        }
        store.mset_locked(&mut self.locked, pairs, now, &mut sink)?;
        Ok(true)
    }

    pub fn expire_at(&mut self, key: &[u8], at: Instant, now: Instant) -> bool {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .expire_at(store, key, at, now, &mut sink)
    }

    pub fn persist(&mut self, key: &[u8], now: Instant) -> bool {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .persist(store, key, now, &mut sink)
    }

    pub fn ttl(&mut self, key: &[u8], now: Instant) -> Ttl {
        let store = self.store;
        let mut sink = EffectSink::Buffer(&mut self.effects);
        self.locked
            .shard_id(store.shard_of(key))
            .ttl(store, key, now, &mut sink)
    }

    pub fn flush(&mut self) {
        assert_eq!(self.locked.guards.len(), self.store.shards.len());
        let mut sink = EffectSink::Buffer(&mut self.effects);
        sink.flush(self.store);
        for (_, shard) in &mut self.locked.guards {
            shard.clear();
        }
    }

    pub fn len(&self) -> usize {
        assert_eq!(self.locked.guards.len(), self.store.shards.len());
        self.locked
            .guards
            .iter()
            .map(|(_, shard)| shard.len())
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn used_memory(&self) -> usize {
        assert_eq!(self.locked.guards.len(), self.store.shards.len());
        self.locked.guards.iter().map(|(_, shard)| shard.used).sum()
    }

    pub fn digest(&self) -> (usize, u64) {
        assert_eq!(self.locked.guards.len(), self.store.shards.len());
        let (mut count, mut digest) = (0, 0u64);
        for (_, shard) in &self.locked.guards {
            for (key, entry) in &shard.map {
                digest ^= digest_entry(key, &entry.val, entry.exp.map(|at| clock().unix_ms(at)));
                count += 1;
            }
        }
        (count, digest)
    }

    pub fn check_no_active_writes(&self) -> Result<(), StoreError> {
        if self.locked.guards.iter().any(|(_, shard)| {
            shard
                .migrations
                .values()
                .any(|entry| entry.writers > 0 || entry.migrating)
        }) {
            Err(StoreError::Migrating)
        } else {
            Ok(())
        }
    }

    pub fn watches_valid(&mut self, tokens: &[WatchToken]) -> bool {
        tokens.iter().all(|token| {
            self.locked
                .shard_id(token.shard)
                .watches
                .get(&token.key)
                .is_some_and(|slot| slot.version == token.version)
        })
    }

    pub fn unwatch(&mut self, tokens: &[WatchToken]) {
        for token in tokens {
            self.locked.shard_id(token.shard).unwatch(&token.key);
        }
    }

    fn apply_record(&mut self, effects: &[Effect]) {
        let now = Instant::now();
        let mut journal_effects = Vec::with_capacity(effects.len());
        for effect in effects {
            match effect {
                Effect::Set { key, val, exp } => {
                    self.locked.shard_id(self.store.shard_of(key)).insert(
                        key.clone(),
                        Value::Str(val.clone()),
                        exp.map(|ms| clock().instant(ms)),
                        now,
                    )
                }
                Effect::SetKeepTtl { key, val } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_set_keep_ttl(key.clone(), val.clone(), now),
                Effect::SetRange { key, offset, data } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_set_range(key.clone(), *offset, data, now),
                Effect::PfAdd { key, elements } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_pfadd(key, elements.as_slice(), now),
                Effect::MSet(pairs) => {
                    for (key, val) in pairs {
                        self.locked.shard_id(self.store.shard_of(key)).insert(
                            key.clone(),
                            Value::Str(val.clone()),
                            None,
                            now,
                        );
                    }
                }
                Effect::HSet { key, fields } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_hset(key.clone(), fields, now),
                Effect::HDel { key, fields } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_hdel(key, fields),
                Effect::SAdd { key, members } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_sadd(key.clone(), members, now),
                Effect::SRem { key, members } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_srem(key, members),
                Effect::ZAdd { key, entries } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_zadd(key.clone(), entries, now),
                Effect::ZRem { key, members } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_zrem(key, members),
                Effect::ListPush { key, values, left } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_list_push(key.clone(), values, *left, now),
                Effect::ListInsert {
                    key,
                    before,
                    pivot,
                    value,
                } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_list_insert(key, *before, pivot, value),
                Effect::ListPop { key, count, left } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_list_pop(key, *count, *left),
                Effect::ListSet { key, index, value } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_list_set(key, *index, value),
                Effect::ListTrim { key, start, stop } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_list_trim(key, *start, *stop),
                Effect::ListRem { key, count, value } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_list_rem(key, *count, value),
                Effect::XAdd { key, id, fields } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_xadd(key.clone(), *id, fields, now),
                Effect::XDel { key, ids } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_xdel(key, ids),
                Effect::XGroupCreate {
                    key,
                    group,
                    id,
                    entries_read,
                    mkstream,
                } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_xgroup_create(
                        key.clone(),
                        group.clone(),
                        *id,
                        *entries_read,
                        *mkstream,
                        now,
                    ),
                Effect::XGroupSetId {
                    key,
                    group,
                    id,
                    entries_read,
                } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_xgroup_setid(key, group, *id, *entries_read),
                Effect::XGroupDestroy { key, group } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_xgroup_destroy(key, group),
                Effect::XConsumerCreate {
                    key,
                    group,
                    consumer,
                    now_ms,
                } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_xconsumer_create(key, group, consumer.clone(), *now_ms),
                Effect::XConsumerDel {
                    key,
                    group,
                    consumer,
                } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_xconsumer_del(key, group, consumer),
                Effect::XDeliver {
                    key,
                    group,
                    consumer,
                    now_ms,
                    last_delivered,
                    entries_read,
                    ids,
                } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_xdeliver(
                        key,
                        group,
                        consumer.clone(),
                        *now_ms,
                        *last_delivered,
                        *entries_read,
                        ids,
                    ),
                Effect::XAck { key, group, ids } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_xack(key, group, ids),
                Effect::XClaimSet {
                    key,
                    group,
                    consumer,
                    delivery_ms,
                    ids,
                } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_xclaimset(key, group, consumer.clone(), *delivery_ms, ids),
                Effect::XStreamMeta {
                    key,
                    last_id,
                    entries_added,
                    max_deleted_id,
                } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_xstream_meta(key, *last_id, *entries_added, *max_deleted_id),
                Effect::XConsumerState {
                    key,
                    group,
                    consumer,
                    seen_ms,
                    active_ms,
                } => self
                    .locked
                    .shard_id(self.store.shard_of(key))
                    .apply_xconsumer_state(key, group, consumer, *seen_ms, *active_ms),
                Effect::Del(keys) => {
                    for key in keys {
                        let shard = self.locked.shard_id(self.store.shard_of(key));
                        if shard.map.contains_key(key) {
                            shard.remove(key);
                        } else {
                            shard.bump_watch(key);
                        }
                    }
                }
                Effect::ExpireAt(key, ms) => {
                    let at = clock().instant(*ms);
                    let shard = self.locked.shard_id(self.store.shard_of(key));
                    if let Some(entry) = shard.map.get_mut(key) {
                        entry.exp = Some(at);
                        shard.bump_watch(key);
                        shard.push_deadline(at, key.clone());
                    } else {
                        shard.bump_watch(key);
                    }
                }
                Effect::Persist(key) => {
                    let shard = self.locked.shard_id(self.store.shard_of(key));
                    if let Some(entry) = shard.map.get_mut(key) {
                        entry.exp = None;
                        shard.bump_watch(key);
                    } else {
                        shard.bump_watch(key);
                    }
                }
                Effect::Flush => {
                    for (_, shard) in &mut self.locked.guards {
                        shard.clear();
                    }
                }
                Effect::FlushShards(indices) => {
                    let mut keys = Vec::new();
                    for (index, shard) in &mut self.locked.guards {
                        if indices.contains(index) {
                            keys.extend(shard.map.keys().cloned());
                            shard.clear_partial();
                        }
                    }
                    if !keys.is_empty() {
                        journal_effects.push(Effect::Del(keys));
                    }
                }
                Effect::Txn(_) => unreachable!("nested transaction effect"),
            }
            if !matches!(effect, Effect::FlushShards(_)) {
                journal_effects.push(effect.clone());
            }
        }
        self.effects.extend(journal_effects);
    }
}

impl Drop for Txn<'_> {
    fn drop(&mut self) {
        if !self.effects.is_empty() {
            self.store.log(|journal| journal.txn(&self.effects));
        }
    }
}

fn normalize_list_index(index: i64, len: usize) -> Option<usize> {
    let len = i64::try_from(len).ok()?;
    let index = if index < 0 {
        len.checked_add(index)?
    } else {
        index
    };
    (0 <= index && index < len).then_some(index as usize)
}

fn list_range_bounds(start: i64, stop: i64, len: usize) -> Option<(usize, usize)> {
    let len = i64::try_from(len).ok()?;
    if len == 0 {
        return None;
    }
    let start = if start < 0 {
        len.saturating_add(start)
    } else {
        start
    }
    .max(0);
    let stop = if stop < 0 {
        len.saturating_add(stop)
    } else {
        stop
    }
    .min(len - 1);
    (start < len && start <= stop).then_some((start as usize, stop as usize))
}

pub fn parse_i64(b: &[u8]) -> Option<i64> {
    // Redis rejects leading '+', whitespace and leading zeros; so does this.
    let s = std::str::from_utf8(b).ok()?;
    let digits = s.strip_prefix('-').unwrap_or(s);
    if digits.is_empty() || digits.starts_with('+') || (digits.len() > 1 && digits.starts_with('0'))
    {
        return None;
    }
    if s == "-0" {
        return None;
    }
    s.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resp::{parse_command, Limits};
    use proptest::prelude::*;
    use std::sync::Arc;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn scan_options(
        cursor: u64,
        count: usize,
        kind: CollectionScanKind,
    ) -> CollectionScanOptions<'static> {
        CollectionScanOptions {
            cursor,
            count,
            pattern: None,
            no_values: false,
            kind,
        }
    }

    fn take_effect(journal: &Journal) -> Effect {
        let (mut aof, _) = journal.take_aof(Duration::ZERO);
        let args = parse_command(&mut aof, &Limits::default())
            .unwrap()
            .unwrap();
        assert!(parse_command(&mut aof, &Limits::default())
            .unwrap()
            .is_none());
        Effect::parse(&args).unwrap()
    }

    fn string_entry_size(key: &[u8], val: &[u8]) -> usize {
        Shard::entry_size(key, &Value::Str(Bytes::copy_from_slice(val)))
    }
    const S: Duration = Duration::from_secs(1);

    #[test]
    fn journal_append_runs_while_the_touched_shard_is_locked() {
        let journal = Arc::new(Journal::new());
        journal.enable_aof();
        let store = Arc::new(Store::with_journal(4, journal.clone()));
        let key = b("journal-lock");
        let shard = store.shard_of(&key);
        let observed = Arc::new(AtomicBool::new(false));
        let hook_store = store.clone();
        let hook_observed = observed.clone();
        journal.set_append_hook(Some(Box::new(move || {
            assert!(hook_store.shards[shard].0.try_lock().is_none());
            hook_observed.store(true, Relaxed);
        })));

        store
            .set(key, b("value"), SetOpts::default(), Instant::now())
            .unwrap();

        assert!(observed.load(Relaxed));
        journal.set_append_hook(None);
    }

    #[test]
    fn shard_assignment_is_stable_across_store_instances() {
        let left = Store::new(16);
        let right = Store::new(16);
        for i in 0..10_000 {
            let key = format!("key-{i}");
            assert_eq!(
                left.shard_of(key.as_bytes()),
                right.shard_of(key.as_bytes())
            );
        }
    }

    #[test]
    fn string_range_and_msetnx_replay_as_idempotent_transactions() {
        let journal = Arc::new(Journal::new());
        journal.enable_aof();
        let store = Store::with_journal(4, journal.clone());
        let now = Instant::now();
        let range_key = b("range-replay");
        let mut txn = store.txn(std::slice::from_ref(&range_key), false);
        assert_eq!(txn.set_range(&range_key, 0, b"abc", now), Ok(3));
        drop(txn);
        let range_effect = take_effect(&journal);
        assert_eq!(
            range_effect,
            Effect::Txn(vec![Effect::SetRange {
                key: range_key.clone(),
                offset: 0,
                data: b("abc"),
            }])
        );
        store.apply(range_effect.clone());
        store.apply(range_effect);
        assert_eq!(store.get_checked(&range_key, now), Ok(Some(b("abc"))));
        let _ = journal.take_aof(Duration::ZERO);

        let left = b("msetnx-left");
        let right = (0..100)
            .map(|index| b(&format!("msetnx-right-{index}")))
            .find(|key| store.shard_of(key) != store.shard_of(&left))
            .expect("find a key on a different shard");
        let keys = [left.clone(), right.clone()];
        let mut txn = store.txn(&keys, false);
        assert_eq!(
            txn.msetnx(
                vec![(left.clone(), b("one")), (right.clone(), b("two"))],
                now,
            ),
            Ok(true)
        );
        drop(txn);
        assert_eq!(
            take_effect(&journal),
            Effect::Txn(vec![Effect::MSet(vec![
                (left.clone(), b("one")),
                (right.clone(), b("two")),
            ])])
        );

        let mut txn = store.txn(&keys, false);
        assert_eq!(
            txn.msetnx(vec![(left, b("changed")), (right, b("changed"))], now,),
            Ok(false)
        );
        drop(txn);
        assert_eq!(journal.take_aof(Duration::ZERO).0.len(), 0);
    }

    #[test]
    fn huge_string_range_is_rejected_before_allocation() {
        let store = Store::with_limits(1, 1, Eviction::NoEviction);
        let key = b("huge-range");
        let now = Instant::now();
        let mut txn = store.txn(std::slice::from_ref(&key), false);
        assert_eq!(
            txn.set_range(&key, MAX_STRING_LEN - 1, b"x", now),
            Err(StoreError::Oom)
        );
        assert_eq!(
            txn.set_range(&key, MAX_STRING_LEN, b"x", now),
            Err(StoreError::StringTooLarge)
        );
        drop(txn);
        assert_eq!(store.exists(&[key], now), 0);
    }

    #[test]
    fn list_positions_scan_rank_count_and_maxlen() {
        let store = Store::new(4);
        let key = b("list-positions");
        let now = Instant::now();
        store
            .list_push(
                key.clone(),
                vec![b("a"), b("b"), b("a"), b("b"), b("a")],
                ListSide::Right,
                false,
                now,
            )
            .unwrap();

        assert_eq!(
            store.list_positions(&key, b"a", 1, None, None, now),
            Ok(vec![0])
        );
        assert_eq!(
            store.list_positions(&key, b"a", 1, Some(0), None, now),
            Ok(vec![0, 2, 4])
        );
        assert_eq!(
            store.list_positions(&key, b"a", -2, Some(0), None, now),
            Ok(vec![2, 0])
        );
        assert_eq!(
            store.list_positions(&key, b"a", -1, Some(2), None, now),
            Ok(vec![4, 2])
        );
        assert_eq!(
            store.list_positions(&key, b"a", 2, Some(1), Some(3), now),
            Ok(vec![2])
        );
        assert_eq!(
            store.list_positions(&key, b"a", 2, Some(1), Some(2), now),
            Ok(Vec::new())
        );
        assert_eq!(
            store.list_positions(
                b("missing-list-positions").as_ref(),
                b"a",
                1,
                Some(0),
                None,
                now
            ),
            Ok(Vec::new())
        );
        let wrong_type = b("string-list-positions");
        store
            .set(wrong_type.clone(), b("value"), SetOpts::default(), now)
            .unwrap();
        assert_eq!(
            store.list_positions(&wrong_type, b"a", 1, None, None, now),
            Err(StoreError::WrongType)
        );

        let keys = [key.clone()];
        let mut txn = store.txn(&keys, false);
        assert_eq!(
            txn.list_positions(&key, b"a", -1, Some(2), None, now),
            Ok(vec![4, 2])
        );
    }

    #[test]
    fn list_move_is_one_value_carrying_transaction_for_same_or_distinct_keys() {
        for same_key in [false, true] {
            let journal = Arc::new(Journal::new());
            journal.enable_aof();
            let store = Store::with_journal(4, journal.clone());
            let src = b("move-src");
            let dst = if same_key { src.clone() } else { b("move-dst") };
            store.apply(Effect::ListPush {
                key: src.clone(),
                values: vec![b("first"), b("second")],
                left: false,
            });
            let _ = journal.take_aof(Duration::ZERO);

            assert_eq!(
                store
                    .list_move(
                        src.clone(),
                        dst.clone(),
                        ListSide::Left,
                        ListSide::Right,
                        Instant::now(),
                    )
                    .unwrap(),
                Some(b("first"))
            );
            let (mut aof, _) = journal.take_aof(Duration::ZERO);
            let args = parse_command(&mut aof, &Limits::default())
                .unwrap()
                .unwrap();
            assert_eq!(&args[0][..], b"__TXN");
            assert_eq!(
                Effect::parse(&args),
                Some(Effect::Txn(vec![
                    Effect::ListPop {
                        key: src.clone(),
                        count: 1,
                        left: true,
                    },
                    Effect::ListPush {
                        key: dst,
                        values: vec![b("first")],
                        left: false,
                    },
                ]))
            );
            assert!(parse_command(&mut aof, &Limits::default())
                .unwrap()
                .is_none());
        }
        assert!(Effect::parse(&[b("LMOVE"), b("a"), b("b"), b("LEFT"), b("RIGHT")]).is_none());
    }

    #[test]
    fn set_move_and_store_are_single_transaction_records() {
        let journal = Arc::new(Journal::new());
        journal.enable_aof();
        let store = Store::with_journal(4, journal.clone());
        let now = Instant::now();
        let left = b("set-left");
        let right = b("set-right");
        let move_src = b("set-move-src");
        let move_dst = b("set-move-dst");
        for (key, members) in [
            (left.clone(), vec![b("one"), b("shared")]),
            (right.clone(), vec![b("shared"), b("two")]),
            (move_src.clone(), vec![b("member")]),
            (move_dst.clone(), vec![b("old")]),
        ] {
            store.sadd(key, &members, now).unwrap();
        }
        let _ = journal.take_aof(Duration::ZERO);

        assert!(store
            .smove(move_src.clone(), move_dst.clone(), b("member"), now,)
            .unwrap());
        assert_eq!(
            take_effect(&journal),
            Effect::Txn(vec![
                Effect::SAdd {
                    key: move_dst.clone(),
                    members: vec![b("member")],
                },
                Effect::SRem {
                    key: move_src,
                    members: vec![b("member")],
                },
            ])
        );

        for (destination, operation, expected) in [
            (b("set-intersection"), 0, vec![b("shared")]),
            (b("set-union"), 1, vec![b("one"), b("shared"), b("two")]),
            (b("set-difference"), 2, vec![b("one")]),
        ] {
            store.sadd(destination.clone(), &[b("old")], now).unwrap();
            let _ = journal.take_aof(Duration::ZERO);
            match operation {
                0 => {
                    store
                        .sinterstore(destination.clone(), &[left.clone(), right.clone()], now)
                        .unwrap();
                }
                1 => {
                    store
                        .sunionstore(destination.clone(), &[left.clone(), right.clone()], now)
                        .unwrap();
                }
                _ => {
                    store
                        .sdiffstore(destination.clone(), &[left.clone(), right.clone()], now)
                        .unwrap();
                }
            }
            assert_eq!(
                take_effect(&journal),
                Effect::Txn(vec![
                    Effect::Del(vec![destination.clone()]),
                    Effect::SAdd {
                        key: destination,
                        members: expected,
                    },
                ])
            );
        }

        let empty_destination = b("set-empty-destination");
        store
            .sadd(empty_destination.clone(), &[b("old")], now)
            .unwrap();
        let _ = journal.take_aof(Duration::ZERO);
        assert_eq!(
            store
                .sinterstore(
                    empty_destination.clone(),
                    &[left.clone(), b("set-missing")],
                    now,
                )
                .unwrap(),
            0
        );
        assert_eq!(
            take_effect(&journal),
            Effect::Txn(vec![Effect::Del(vec![empty_destination])])
        );

        let large_source = b("set-large-source");
        let large_destination = b("set-large-destination");
        let large_members = (0..2_050)
            .map(|index| b(&format!("member-{index:04}")))
            .collect::<Vec<_>>();
        store
            .sadd(large_source.clone(), &large_members, now)
            .unwrap();
        store
            .sadd(large_destination.clone(), &[b("old")], now)
            .unwrap();
        let _ = journal.take_aof(Duration::ZERO);
        assert_eq!(
            store
                .sunionstore(
                    large_destination.clone(),
                    std::slice::from_ref(&large_source),
                    now,
                )
                .unwrap(),
            large_members.len()
        );
        let Effect::Txn(effects) = take_effect(&journal) else {
            panic!("large STORE was not journaled as a transaction");
        };
        assert_eq!(effects.len(), 4);
        assert_eq!(effects[0], Effect::Del(vec![large_destination.clone()]));
        let chunks = effects[1..]
            .iter()
            .map(|effect| match effect {
                Effect::SAdd { key, members } => {
                    assert_eq!(key, &large_destination);
                    members.len()
                }
                effect => panic!("unexpected large STORE effect: {effect:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(chunks, vec![1024, 1024, 2]);
        assert_eq!(store.scard(&large_destination, now).unwrap(), 2_050);
    }

    #[test]
    fn collection_replacements_emit_one_delete_for_existing_and_missing_keys() {
        let journal = Arc::new(Journal::new());
        journal.enable_aof();
        let store = Store::with_journal(4, journal.clone());
        let now = Instant::now();
        let zset_key = b("replace:zset");
        let list_key = b("replace:list");

        for existing in [false, true] {
            if existing {
                store
                    .zadd(
                        zset_key.clone(),
                        &[(0.5, b("old"))],
                        ZAddOptions::default(),
                        now,
                    )
                    .unwrap();
            }
            let _ = journal.take_aof(Duration::ZERO);
            let mut txn = store.txn(std::slice::from_ref(&zset_key), false);
            txn.replace_zset(zset_key.clone(), vec![(b("member"), 1.0)], now)
                .unwrap();
            drop(txn);
            let zset_effect = take_effect(&journal);
            assert_eq!(
                zset_effect,
                Effect::Txn(vec![
                    Effect::Del(vec![zset_key.clone()]),
                    Effect::ZAdd {
                        key: zset_key.clone(),
                        entries: vec![(b("1"), b("member"))],
                    },
                ])
            );
            let replica = Store::new(4);
            replica.apply(zset_effect.clone());
            replica.apply(zset_effect);
            assert_eq!(replica.zscore(&zset_key, b"member", now), Ok(Some(1.0)));

            if existing {
                store
                    .list_push(
                        list_key.clone(),
                        vec![b("old")],
                        ListSide::Right,
                        false,
                        now,
                    )
                    .unwrap();
            }
            let _ = journal.take_aof(Duration::ZERO);
            let mut txn = store.txn(std::slice::from_ref(&list_key), false);
            txn.replace_list(list_key.clone(), &[b("one"), b("two")], now)
                .unwrap();
            drop(txn);
            let list_effect = take_effect(&journal);
            assert_eq!(
                list_effect,
                Effect::Txn(vec![
                    Effect::Del(vec![list_key.clone()]),
                    Effect::ListPush {
                        key: list_key.clone(),
                        values: vec![b("one"), b("two")],
                        left: false,
                    },
                ])
            );
            let replica = Store::new(4);
            replica.apply(list_effect.clone());
            replica.apply(list_effect);
            assert_eq!(
                replica.list_range(&list_key, 0, -1, now).unwrap(),
                vec![b("one"), b("two")]
            );
        }
    }

    #[test]
    fn txn_zset_accessor_borrows_sets_and_reports_wrongtype() {
        let store = Store::new(4);
        let now = Instant::now();
        let key = b("borrowed-zset");
        let missing = b("missing-borrowed-zset");
        let wrong_type = b("wrongtype-borrowed-zset");
        store
            .zadd(
                key.clone(),
                &[(1.0, b("member"))],
                ZAddOptions::default(),
                now,
            )
            .unwrap();
        store
            .set(wrong_type.clone(), b("value"), SetOpts::default(), now)
            .unwrap();

        let keys = [key.clone(), missing.clone(), wrong_type.clone()];
        let mut txn = store.txn(&keys, false);
        let sets = txn.zsets(&keys[..2], now).unwrap();
        assert_eq!(sets[0].unwrap().score(b"member"), Some(1.0));
        assert!(sets[1].is_none());
        drop(sets);
        assert!(matches!(
            txn.zset(&wrong_type, now),
            Err(StoreError::WrongType)
        ));
    }

    #[test]
    fn set_effects_are_idempotent_and_spop_journals_srem() {
        let journal = Arc::new(Journal::new());
        journal.enable_aof();
        let store = Store::with_journal(4, journal.clone());
        let key = b("set:replay");
        let members = vec![b("one"), b("two")];
        let now = Instant::now();
        store.sadd(key.clone(), &members, now).unwrap();
        assert_eq!(
            take_effect(&journal),
            Effect::SAdd {
                key: key.clone(),
                members: members.clone(),
            }
        );
        let popped = store.spop(&key, 1, now).unwrap();
        assert_eq!(popped.len(), 1);
        let removal = take_effect(&journal);
        assert_eq!(
            removal,
            Effect::SRem {
                key: key.clone(),
                members: popped,
            }
        );

        let replay = Store::new(4);
        let add = Effect::SAdd {
            key: key.clone(),
            members: members.clone(),
        };
        replay.apply(add.clone());
        replay.apply(add);
        replay.apply(removal.clone());
        replay.apply(removal);
        assert_eq!(
            replay.smembers(&key, now).unwrap(),
            store.smembers(&key, now).unwrap()
        );
    }

    #[test]
    fn sets_account_member_memory_enforce_type_and_delete_when_empty() {
        let store = Store::new(4);
        let key = b("set:type");
        let now = Instant::now();
        let members = vec![b("one"), b("two")];
        store.sadd(key.clone(), &members, now).unwrap();
        assert_eq!(store.key_type(&key, now), Some(ValueType::Set));
        assert_eq!(
            store.used_memory(),
            Shard::entry_size(
                &key,
                &Value::Set(members.iter().cloned().collect::<HashSet<_>>())
            )
        );
        assert_eq!(store.hlen(&key, now), Err(StoreError::WrongType));
        assert_eq!(
            store.srem(&key, &[b("one"), b("two"), b("two")], now),
            Ok(2)
        );
        assert_eq!(store.key_type(&key, now), None);
        assert_eq!(store.len(), 0);
        assert_eq!(store.used_memory(), 0);
    }

    #[test]
    fn set_conditions_and_get_old() {
        let st = Store::new(4);
        let t = Instant::now();
        let nx = SetOpts {
            cond: Cond::Nx,
            ..Default::default()
        };
        let xx = SetOpts {
            cond: Cond::Xx,
            ..Default::default()
        };
        assert_eq!(st.set(b("k"), b("1"), xx, t).unwrap(), (false, None));
        assert_eq!(st.set(b("k"), b("1"), nx, t).unwrap(), (true, None));
        assert_eq!(
            st.set(b("k"), b("2"), nx, t).unwrap(),
            (false, Some(b("1")))
        );
        assert_eq!(st.set(b("k"), b("3"), xx, t).unwrap(), (true, Some(b("1"))));
        assert_eq!(st.get(b"k", t), Some(b("3")));
    }

    #[test]
    fn replica_hides_expired_keys_until_the_leader_deletes_them() {
        let st = Store::new(4);
        let t = Instant::now();
        let ttl = SetOpts {
            expires_at: Some(t + S),
            ..Default::default()
        };
        st.set(b("k"), b("v"), ttl, t).unwrap();
        st.set_replica(true);
        let late = t + 2 * S;
        assert_eq!(st.get(b"k", late), None);
        assert_eq!(st.sweep(late, 100), 0);
        assert_eq!(st.digest().0, 1, "still stored");
        // The leader, whose clock decides, kept the key.
        st.apply(Effect::Persist(b("k")));
        assert_eq!(st.get(b"k", late), Some(b("v")));

        st.set(b("k"), b("v"), ttl, t).unwrap();
        let before = st.digest();
        assert_eq!(st.get(b"k", late), None);
        assert_eq!(st.digest(), before);
        st.apply(Effect::Del(vec![b("k")]));
        assert_eq!(st.digest(), (0, 0));

        // A leader again: expiry is local.
        st.set(b("k"), b("v"), ttl, t).unwrap();
        st.set_replica(false);
        assert_eq!(st.get(b"k", late), None);
        assert_eq!(st.digest(), (0, 0));
    }

    #[test]
    fn ttl_lifecycle() {
        let st = Store::new(4);
        let t = Instant::now();
        st.set(
            b("k"),
            b("v"),
            SetOpts {
                expires_at: Some(t + 10 * S),
                ..Default::default()
            },
            t,
        )
        .unwrap();
        assert_eq!(st.ttl(b"k", t + S), Ttl::Expires(9 * S));
        let keep = SetOpts {
            keep_ttl: true,
            ..Default::default()
        };
        st.set(b("k"), b("v2"), keep, t).unwrap();
        assert_eq!(st.ttl(b"k", t), Ttl::Expires(10 * S));
        assert!(st.persist(b"k", t));
        assert!(!st.persist(b"k", t));
        assert_eq!(st.ttl(b"k", t + 100 * S), Ttl::Persistent);
        assert!(st.expire_at(b"k", t + 5 * S, t));
        assert_eq!(st.get(b"k", t + 5 * S), None);
        assert_eq!(st.ttl(b"k", t), Ttl::Missing);
        assert_eq!(st.expired_total(), 1);
        st.set(b("x"), b("v"), SetOpts::default(), t).unwrap();
        assert!(st.expire_at(b"x", t, t));
        assert_eq!(st.get(b"x", t), None);
    }

    #[test]
    fn sweep_removes_only_current_deadlines() {
        let st = Store::new(2);
        let t = Instant::now();
        let ex = |s| SetOpts {
            expires_at: Some(t + s * S),
            ..Default::default()
        };
        st.set(b("a"), b("1"), ex(1), t).unwrap();
        st.set(b("b"), b("1"), ex(1), t).unwrap();
        st.set(b("b"), b("2"), ex(100), t).unwrap(); // stale 1s deadline remains in heap
        st.set(b("c"), b("1"), ex(1), t).unwrap();
        st.persist(b"c", t);
        assert_eq!(st.sweep(t + 2 * S, 100), 1);
        assert_eq!(st.get(b"a", t), None);
        assert_eq!(st.get(b"b", t + 2 * S), Some(b("2")));
        assert_eq!(st.get(b"c", t + 1000 * S), Some(b("1")));
        assert_eq!(st.sweep(t + 2 * S, 100), 0);
    }

    #[test]
    fn deadline_heap_stays_bounded_under_overwrites() {
        let st = Store::new(1);
        let t = Instant::now();
        for i in 0..100_000u32 {
            st.set(
                b("k"),
                b("v"),
                SetOpts {
                    expires_at: Some(t + S + Duration::from_nanos(i.into())),
                    ..Default::default()
                },
                t,
            )
            .unwrap();
        }
        assert!(st.deadlines() <= 1026, "{}", st.deadlines());
    }

    #[test]
    fn deadline_heap_rebuild_keeps_newest_expiry() {
        let st = Store::new(1);
        let t = Instant::now();
        for i in 0..=1024u32 {
            st.set(
                b("k"),
                b("v"),
                SetOpts {
                    expires_at: Some(t + S + Duration::from_nanos(i.into())),
                    ..Default::default()
                },
                t,
            )
            .unwrap();
        }
        assert_eq!(st.sweep(t + 2 * S, 2048), 1);
        assert_eq!(st.get(b"k", t + 2 * S), None);
    }

    #[test]
    fn incr_semantics() {
        let st = Store::new(4);
        let t = Instant::now();
        assert_eq!(st.incr_by(b"n", 5, t), Ok(5));
        assert_eq!(st.incr_by(b"n", -7, t), Ok(-2));
        st.set(b("n"), b(&i64::MAX.to_string()), SetOpts::default(), t)
            .unwrap();
        assert_eq!(st.incr_by(b"n", 1, t), Err(StoreError::Overflow));
        for bad in ["x", "", " 1", "+1", "01", "-0", "1.5"] {
            st.set(b("s"), b(bad), SetOpts::default(), t).unwrap();
            assert_eq!(
                st.incr_by(b"s", 1, t),
                Err(StoreError::NotInteger),
                "{bad:?}"
            );
        }
        st.set(
            b("e"),
            b("1"),
            SetOpts {
                expires_at: Some(t + S),
                ..Default::default()
            },
            t,
        )
        .unwrap();
        st.incr_by(b"e", 1, t).unwrap();
        assert_eq!(st.ttl(b"e", t), Ttl::Expires(S));
    }

    #[test]
    fn multi_key_ops() {
        let st = Store::new(16);
        let t = Instant::now();
        let pairs: Vec<_> = (0..50)
            .map(|i| (b(&format!("k{i}")), b(&i.to_string())))
            .collect();
        st.mset(pairs, t).unwrap();
        let keys: Vec<String> = (0..52).map(|i| format!("k{i}")).collect();
        let got = st.mget(&keys, t);
        assert_eq!(got[49], Some(b("49")));
        assert_eq!(got[50], None);
        assert_eq!(st.exists(&["k1", "k1", "nope"], t), 2);
        assert_eq!(st.del(&["k1", "k1", "k2", "nope"], t), 2);
        assert_eq!(st.len(), 48);
    }

    #[test]
    fn txn_locks_distinct_shards_in_ascending_order() {
        let st = Store::new(8);
        let mut first = None;
        let mut second = None;
        for i in 0..1000 {
            let key = b(&format!("k{i}"));
            let shard = st.shard_of(&key);
            if let Some((_, first_shard)) = first.as_ref() {
                if shard != *first_shard {
                    second = Some((key, shard));
                    break;
                }
            } else {
                first = Some((key, shard));
            }
        }
        let (first_key, first_shard) = first.unwrap();
        let (second_key, second_shard) = second.unwrap();
        let keys = [second_key, first_key];
        let txn = st.txn(&keys, false);
        let locked: Vec<_> = txn.locked.guards.iter().map(|(i, _)| *i).collect();
        assert_eq!(
            locked,
            vec![first_shard.min(second_shard), first_shard.max(second_shard)]
        );
    }

    #[test]
    fn txn_is_one_journal_record_and_replays_atomically() {
        let journal = Arc::new(Journal::new());
        journal.enable_aof();
        let store = Store::with_journal(8, journal.clone());
        let now = Instant::now();
        let keys = [b("a"), b("b")];
        let empty = store.txn(&[], false);
        drop(empty);
        assert_eq!(journal.offset(), 0);
        {
            let mut txn = store.txn(&keys, false);
            txn.set(b("a"), b("1"), SetOpts::default(), now).unwrap();
            txn.incr_by(b"b", 2, now).unwrap();
        }
        let (mut bytes, _) = journal.take_aof(Duration::ZERO);
        let args = parse_command(&mut bytes, &Limits::default())
            .unwrap()
            .unwrap();
        let effect = Effect::parse(&args).unwrap();
        assert_eq!(
            effect,
            Effect::Txn(vec![
                Effect::Set {
                    key: b("a"),
                    val: b("1"),
                    exp: None,
                },
                Effect::Set {
                    key: b("b"),
                    val: b("2"),
                    exp: None,
                },
            ])
        );
        assert!(bytes.is_empty());

        let replica_journal = Arc::new(Journal::new());
        replica_journal.enable_aof();
        let replica = Store::with_journal(8, replica_journal.clone());
        replica.apply(effect);
        assert_eq!(replica.get(b"a", now), Some(b("1")));
        assert_eq!(replica.get(b"b", now), Some(b("2")));
        let (mut replica_bytes, _) = replica_journal.take_aof(Duration::ZERO);
        let replicated = parse_command(&mut replica_bytes, &Limits::default())
            .unwrap()
            .unwrap();
        assert!(matches!(Effect::parse(&replicated), Some(Effect::Txn(_))));
        assert!(replica_bytes.is_empty());
    }

    fn watch_is_valid(store: &Store, token: &WatchToken) -> bool {
        let keys = [token.key.clone()];
        let mut txn = store.txn(&keys, false);
        let valid = txn.watches_valid(std::slice::from_ref(token));
        txn.unwatch(std::slice::from_ref(token));
        valid
    }

    #[test]
    fn watch_versions_track_key_mutations_but_not_same_shard_neighbors() {
        let store = Store::new(8);
        let now = Instant::now();
        let watched = b("watched");
        let unrelated = (0..1000)
            .map(|i| b(&format!("unrelated-{i}")))
            .find(|key| store.shard_of(key) == store.shard_of(&watched))
            .unwrap();
        let token = store.watch(&watched);
        store
            .set(unrelated, b("v"), SetOpts::default(), now)
            .unwrap();
        assert!(watch_is_valid(&store, &token));
        store.set(watched, b("v"), SetOpts::default(), now).unwrap();
        assert!(!watch_is_valid(&store, &token));

        let expiring = b("expiring");
        store
            .set(
                expiring.clone(),
                b("v"),
                SetOpts {
                    expires_at: Some(now + S),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        let lazy = store.watch(&expiring);
        store.get(&expiring, now + 2 * S);
        assert!(!watch_is_valid(&store, &lazy));

        let swept = b("swept");
        store
            .set(
                swept.clone(),
                b("v"),
                SetOpts {
                    expires_at: Some(now + S),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        let sweep_token = store.watch(&swept);
        store.sweep(now + 2 * S, 16);
        assert!(!watch_is_valid(&store, &sweep_token));

        let persistent = b("persistent");
        store
            .set(
                persistent.clone(),
                b("v"),
                SetOpts {
                    expires_at: Some(now + 10 * S),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        let persist_token = store.watch(&persistent);
        store.persist(&persistent, now);
        assert!(!watch_is_valid(&store, &persist_token));
    }

    #[test]
    fn watch_versions_include_eviction_flush_and_applied_effects() {
        let now = Instant::now();
        let store = Store::with_limits(1, 80, Eviction::AllKeysRandom);
        let key = b("k");
        store
            .set(key.clone(), b("v"), SetOpts::default(), now)
            .unwrap();
        let evicted = store.watch(&key);
        store
            .set(b("next"), b("v"), SetOpts::default(), now)
            .unwrap();
        assert!(!watch_is_valid(&store, &evicted));

        let flushed = store.watch(b"next");
        store.flush();
        assert!(!watch_is_valid(&store, &flushed));

        let applied = store.watch(b"applied");
        store.apply(Effect::Set {
            key: b("applied"),
            val: b("v"),
            exp: None,
        });
        assert!(!watch_is_valid(&store, &applied));

        store
            .set(b("ttl"), b("v"), SetOpts::default(), now)
            .unwrap();
        let expire_applied = store.watch(b"ttl");
        store.apply(Effect::ExpireAt(b("ttl"), clock().unix_ms(now + S)));
        assert!(!watch_is_valid(&store, &expire_applied));

        let persist_applied = store.watch(b"ttl");
        store.apply(Effect::Persist(b("ttl")));
        assert!(!watch_is_valid(&store, &persist_applied));

        let txn_applied = store.watch(b"txn-applied");
        store.apply(Effect::Txn(vec![Effect::Set {
            key: b("txn-applied"),
            val: b("v"),
            exp: None,
        }]));
        assert!(!watch_is_valid(&store, &txn_applied));
    }

    #[test]
    fn concurrent_increments_are_not_lost() {
        let st = Arc::new(Store::new(8));
        let threads: Vec<_> = (0..8)
            .map(|id| {
                let st = st.clone();
                std::thread::spawn(move || {
                    let t = Instant::now();
                    for i in 0..20_000u64 {
                        st.incr_by(b"shared", 1, t).unwrap();
                        st.incr_by(format!("k{}", (i * 7 + id) % 64).as_bytes(), 1, t)
                            .unwrap();
                    }
                })
            })
            .collect();
        threads.into_iter().for_each(|h| h.join().unwrap());
        let t = Instant::now();
        assert_eq!(st.get(b"shared", t), Some(b("160000")));
        let keys: Vec<String> = (0..64).map(|i| format!("k{i}")).collect();
        let sum: i64 = st
            .mget(&keys, t)
            .iter()
            .map(|v| parse_i64(v.as_ref().unwrap()).unwrap())
            .sum();
        assert_eq!(sum, 160_000);
    }

    #[test]
    fn mset_is_atomic_across_shards() {
        let st = Arc::new(Store::new(64));
        let keys: Vec<Bytes> = (0..8).map(|i| b(&format!("atom{i}"))).collect();
        let distinct: std::collections::HashSet<_> = keys.iter().map(|k| st.shard_of(k)).collect();
        assert!(distinct.len() > 1);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writers: Vec<_> = (0..4)
            .map(|w| {
                let (st, keys, stop) = (st.clone(), keys.clone(), stop.clone());
                std::thread::spawn(move || {
                    let mut i = 0u64;
                    while !stop.load(Relaxed) {
                        let v = b(&format!("{w}-{i}"));
                        st.mset(
                            keys.iter().map(|k| (k.clone(), v.clone())).collect(),
                            Instant::now(),
                        )
                        .unwrap();
                        i += 1;
                    }
                })
            })
            .collect();
        for _ in 0..50_000 {
            let got = st.mget(&keys, Instant::now());
            assert!(got.windows(2).all(|w| w[0] == w[1]), "torn MSET: {got:?}");
        }
        stop.store(true, Relaxed);
        writers.into_iter().for_each(|h| h.join().unwrap());
    }

    proptest! {
        #[test]
        fn cluster_slot_index_matches_scan_after_mutations(
            ops in prop::collection::vec((0u8..6, 0u8..16, 0u8..8), 0..200)
        ) {
            let mut st = Store::new(8);
            st.enable_cluster_index();
            let now = Instant::now();
            let slots: HashSet<u16> = (0u8..16)
                .map(|id| key_slot(format!("idx{{{id}}}").as_bytes()))
                .collect();
            for (op, id, value_id) in ops {
                let key = b(&format!("idx{{{id}}}"));
                let value = b(&format!("value-{value_id}"));
                match op {
                    0 => { let _ = st.set(key, value, SetOpts::default(), now); }
                    1 => { st.del(&[key], now); }
                    2 => {
                        st.apply(Effect::Set { key, val: value, exp: None });
                    }
                    3 => {
                        st.apply(Effect::Del(vec![key]));
                    }
                    4 => {
                        let _ = st.set(
                            key.clone(),
                            value,
                            SetOpts {
                                expires_at: Some(now - Duration::from_millis(1)),
                                ..Default::default()
                            },
                            now,
                        );
                        let _ = st.get(&key, now);
                    }
                    _ => st.flush(),
                }
                st.check_invariants();
                for slot in &slots {
                    let indexed: HashSet<Bytes> = st
                        .keys_in_slot(*slot, usize::MAX)
                        .unwrap()
                        .into_iter()
                        .collect();
                    let scanned: HashSet<Bytes> = (0..st.shard_count())
                        .flat_map(|shard| st.dump_shard(shard).into_iter().map(|entry| entry.0))
                        .filter(|key| key_slot(key) == *slot)
                        .collect();
                    assert_eq!(indexed, scanned);
                    assert_eq!(st.count_keys_in_slot(*slot), Some(indexed.len() as u32));
                }
            }
        }

        #[test]
        fn accounting_invariants_hold_after_random_operations(
            ops in prop::collection::vec((0u8..11, 0u8..8, 0u8..32), 0..250)
        ) {
            let st = Store::new(4);
            let base = Instant::now();
            for (step, (op, key_id, value_id)) in ops.into_iter().enumerate() {
                let now = base + Duration::from_millis(step as u64);
                let key = b(&format!("k{key_id}"));
                let value = b(&"v".repeat(value_id as usize));
                match op {
                    0 | 1 => {
                        let opts = if op == 1 {
                            SetOpts {
                                expires_at: Some(now + Duration::from_millis(value_id as u64)),
                                ..Default::default()
                            }
                        } else {
                            SetOpts::default()
                        };
                        let _ = st.set(key, value, opts, now);
                    }
                    2 => {
                        let _ = st.incr_by(&key, i64::from(value_id), now);
                    }
                    3 => {
                        st.del(&[key], now);
                    }
                    4 => {
                        let other = b(&format!("k{}", (key_id + 1) % 8));
                        st.mset(vec![(key, value), (other, b("mset"))], now).unwrap();
                    }
                    5 => {
                        let at = if value_id % 2 == 0 {
                            now + Duration::from_millis(value_id as u64)
                        } else {
                            now.checked_sub(Duration::from_millis(value_id as u64)).unwrap_or(now)
                        };
                        st.expire_at(&key, at, now);
                    }
                    6 => {
                        st.sweep(now, value_id as usize);
                    }
                    7 => {
                        st.flush();
                    }
                    8 => {
                        st.persist(&key, now);
                    }
                    9 => {
                        let other = b(&format!("k{}", (key_id + 1) % 8));
                        match value_id % 6 {
                            0 => st.apply(Effect::Set {
                                key,
                                val: value,
                                exp: None,
                            }),
                            1 => st.apply(Effect::MSet(vec![
                                (key, value),
                                (other, b("applied")),
                            ])),
                            2 => st.apply(Effect::Del(vec![key, other])),
                            3 => st.apply(Effect::ExpireAt(
                                key,
                                clock().unix_ms(now + Duration::from_millis(10)),
                            )),
                            4 => st.apply(Effect::Persist(key)),
                            _ => st.apply(Effect::Flush),
                        }
                    }
                    _ => st.load(key, value, None),
                }
                st.check_invariants();
            }
        }

        #[test]
        fn replay_and_snapshot_load_ignore_the_memory_limit(
            ops in prop::collection::vec((0u8..4, 0u8..16, 0u8..64), 1..100)
        ) {
            let st = Store::with_limits(1, 1, Eviction::NoEviction);
            st.apply(Effect::Set {
                key: b("initial"),
                val: b("over-budget"),
                exp: None,
            });
            for (op, key_id, value_id) in ops {
                let key = b(&format!("recovered-{key_id}"));
                let value = b(&"v".repeat(value_id as usize + 1));
                match op {
                    0 => st.apply(Effect::Set {
                        key,
                        val: value,
                        exp: None,
                    }),
                    1 => st.apply(Effect::MSet(vec![(key, value)])),
                    2 => st.load(key, value, None),
                    _ => st.apply(Effect::Del(vec![key])),
                }
                st.check_invariants();
            }
            prop_assert_eq!(st.evicted_total(), 0);
            prop_assert!(st.used_memory() > st.maxmemory());
        }
    }

    #[test]
    fn allkeys_lru_preserves_recently_accessed_keys() {
        let budget = 1000 * string_entry_size(b"k0000", b"v");
        let st = Store::with_limits(1, budget, Eviction::AllKeysLru);
        let base = Instant::now();
        for i in 0..1000 {
            let key = b(&format!("k{i:04}"));
            st.set(
                key,
                b("v"),
                SetOpts::default(),
                base + Duration::from_millis(i),
            )
            .unwrap();
        }
        let mut access = 0u64;
        for _ in 0..5 {
            for i in 0..500 {
                let key = format!("k{i:04}");
                st.get(
                    key.as_bytes(),
                    base + Duration::from_secs(10) + Duration::from_millis(access),
                );
                access += 1;
            }
        }
        for i in 0..500 {
            let key = b(&format!("n{i:04}"));
            st.set(
                key,
                b("v"),
                SetOpts::default(),
                base + Duration::from_secs(20) + Duration::from_millis(i),
            )
            .unwrap();
        }
        let checked_at = base + Duration::from_secs(20_000);
        let hot_survivors = (0..500)
            .filter(|i| st.get(format!("k{i:04}").as_bytes(), checked_at).is_some())
            .count();
        let cold_survivors = (500..1000)
            .filter(|i| st.get(format!("k{i:04}").as_bytes(), checked_at).is_some())
            .count();
        println!(
            "LRU survivors: hot {hot_survivors}/500 ({:.1}%), cold {cold_survivors}/500 ({:.1}%)",
            hot_survivors as f64 / 5.0,
            cold_survivors as f64 / 5.0
        );
        assert!(
            hot_survivors >= 450,
            "hot LRU survivors: {hot_survivors}/500 ({:.1}%)",
            hot_survivors as f64 / 5.0
        );
        assert!(
            cold_survivors <= 200,
            "cold LRU survivors: {cold_survivors}/500 ({:.1}%)",
            cold_survivors as f64 / 5.0
        );
        st.check_invariants();
        st.check_budget();
    }

    #[test]
    fn sampled_lru_falls_back_when_draws_miss_the_only_eligible_key() {
        let now = Instant::now();
        let mut shard = Shard::new(
            6,
            std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            0,
        );
        for i in 0..10 {
            shard.insert(b(&format!("k{i:02}")), Value::Str(b("v")), None, now);
        }
        let protected: Vec<Bytes> = (0..9).map(|i| b(&format!("k{i:02}"))).collect();
        let budget = shard.used;
        let victims = shard
            .eviction_plan(budget + 1, &protected, budget, Eviction::AllKeysLru)
            .unwrap();
        assert_eq!(victims, vec![b("k09")]);
    }

    #[test]
    fn segmented_map_routes_by_unused_stable_hash_bits_and_keeps_indexes_consistent() {
        let now = Instant::now();
        let mut map = SegmentedMap::new(3);
        let mut keys = HashSet::new();
        let mut buckets = HashSet::new();
        for index in 0..10_000u32 {
            let key = b(&format!("segmented-{index}"));
            let bucket = ((stable_shard_hash(&key) >> 3) as usize) & (SCAN_BUCKETS - 1);
            assert_eq!(map.bucket(&key), bucket);
            buckets.insert(bucket);
            assert!(map
                .insert(
                    key.clone(),
                    Entry {
                        val: Value::Str(b("value")),
                        exp: None,
                        slot: index,
                        last_access: now,
                    },
                )
                .is_none());
            assert!(map.get(&key).is_some());
            keys.insert(key);
        }

        assert!(buckets.len() > SCAN_BUCKETS * 9 / 10);
        assert_eq!(map.len(), keys.len());
        assert_eq!(map.iter().count(), keys.len());
        assert_eq!(map.keys().cloned().collect::<HashSet<_>>(), keys);

        for key in keys.iter().take(5_000) {
            assert!(map.remove(key).is_some());
        }
        assert_eq!(map.len(), 5_000);
        map.clear();
        assert_eq!(map.len(), 0);
        assert_eq!(map.iter().count(), 0);
    }

    #[test]
    fn scan_covers_every_key_across_fixed_shard_buckets() {
        let now = Instant::now();
        let store = Store::new(8);
        let expected = (0..10_000)
            .map(|index| {
                let key = b(&format!("scan:{index}"));
                store
                    .set(key.clone(), b("value"), SetOpts::default(), now)
                    .unwrap();
                key
            })
            .collect::<HashSet<_>>();
        let mut cursor = 0;
        let mut seen = HashSet::new();
        for _ in 0..20_000 {
            let (next, keys) = store.scan(cursor, 17, None, None, now).unwrap();
            seen.extend(keys);
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
        assert_eq!(cursor, 0);
        assert_eq!(seen, expected);
    }

    #[test]
    fn scan_filters_types_patterns_and_expired_keys() {
        let now = Instant::now();
        let store = Store::new(4);
        store
            .set(b("scan:string:one"), b("value"), SetOpts::default(), now)
            .unwrap();
        store
            .set(
                b("scan:string:expired"),
                b("value"),
                SetOpts {
                    expires_at: Some(now + S),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        store
            .hset(b("scan:hash"), vec![(b("field"), b("value"))], now)
            .unwrap();
        store.sadd(b("scan:set"), &[b("member")], now).unwrap();

        let (_, strings) = store
            .scan(
                0,
                usize::MAX,
                Some(b"scan:string:*"),
                Some(b"string"),
                now + 2 * S,
            )
            .unwrap();
        assert_eq!(strings, vec![b("scan:string:one")]);
        let (_, hashes) = store.scan(0, usize::MAX, None, Some(b"hash"), now).unwrap();
        assert_eq!(hashes, vec![b("scan:hash")]);
        let (_, sets) = store.scan(0, usize::MAX, None, Some(b"set"), now).unwrap();
        assert_eq!(sets, vec![b("scan:set")]);
    }

    #[test]
    fn collection_scan_snapshot_omits_removed_members_and_reads_current_values() {
        let now = Instant::now();
        let store = Store::new(4);
        let key = b("scan:set:members");
        let members = (0..130)
            .map(|index| b(&format!("member-{index:03}")))
            .collect::<Vec<_>>();
        store.sadd(key.clone(), &members, now).unwrap();

        let keys = [key.clone()];
        let mut txn = store.txn(&keys, false);
        let (cursor, first) = txn
            .collection_scan(&key, scan_options(0, 5, CollectionScanKind::Set), now)
            .unwrap();
        drop(txn);
        assert_ne!(cursor, 0);
        assert_eq!(first.len(), 5);

        store.srem(&key, &[b("member-007")], now).unwrap();
        store.sadd(key.clone(), &[b("member-130")], now).unwrap();
        assert_eq!(store.key_type(&key, now), Some(ValueType::Set));
        assert_eq!(store.scard(&key, now).unwrap(), 130);
        let mut txn = store.txn(&keys, false);
        let (next, second) = txn
            .collection_scan(&key, scan_options(cursor, 5, CollectionScanKind::Set), now)
            .unwrap();
        assert_ne!(next, 0);
        assert!(!second
            .iter()
            .any(|(member, _)| member.as_ref() == b"member-007"));
        assert!(!second
            .iter()
            .any(|(member, _)| member.as_ref() == b"member-130"));
        drop(txn);

        let hash = b("scan:hash:values");
        let fields = (0..130)
            .map(|index| (b(&format!("field-{index:03}")), b("old")))
            .collect::<Vec<_>>();
        store.hset(hash.clone(), fields, now).unwrap();
        let hash_keys = [hash.clone()];
        let mut txn = store.txn(&hash_keys, false);
        let (cursor, _) = txn
            .collection_scan(&hash, scan_options(0, 5, CollectionScanKind::Hash), now)
            .unwrap();
        drop(txn);
        store
            .hset(hash.clone(), vec![(b("field-005"), b("new"))], now)
            .unwrap();
        let mut txn = store.txn(&hash_keys, false);
        let (_, values) = txn
            .collection_scan(
                &hash,
                scan_options(cursor, 5, CollectionScanKind::Hash),
                now,
            )
            .unwrap();
        assert!(values.iter().any(|(field, value)| {
            field.as_ref() == b"field-005" && value.as_deref() == Some(b"new")
        }));
        drop(txn);

        let zset = b("scan:zset:values");
        let members = (0..130)
            .map(|index| (index as f64, b(&format!("member-{index:03}"))))
            .collect::<Vec<_>>();
        store
            .zadd(zset.clone(), &members, ZAddOptions::default(), now)
            .unwrap();
        let zset_keys = [zset.clone()];
        let mut txn = store.txn(&zset_keys, false);
        let (cursor, _) = txn
            .collection_scan(&zset, scan_options(0, 5, CollectionScanKind::ZSet), now)
            .unwrap();
        drop(txn);
        store
            .zadd(
                zset.clone(),
                &[(1005.0, b("member-005"))],
                ZAddOptions::default(),
                now,
            )
            .unwrap();
        let mut txn = store.txn(&zset_keys, false);
        let (_, values) = txn
            .collection_scan(
                &zset,
                scan_options(cursor, 5, CollectionScanKind::ZSet),
                now,
            )
            .unwrap();
        assert!(values.iter().any(|(member, value)| {
            member.as_ref() == b"member-005" && value.as_deref() == Some(b"1005")
        }));
    }

    #[test]
    fn collection_scan_cache_lru_and_idle_expiry_restart_with_fresh_snapshot() {
        let now = Instant::now();
        let mut cache = ScanCursorCache::default();
        let members = (0..129)
            .map(|index| b(&format!("member-{index:03}")))
            .collect::<Vec<_>>();
        let (old_cursor, _) = cache.page(
            b"cache-key",
            CollectionScanKind::Set,
            0,
            1,
            members.clone(),
            now,
        );
        assert_ne!(old_cursor, 0);
        let (_, wrong_key) = cache.page(
            b"other-key",
            CollectionScanKind::Set,
            old_cursor,
            1,
            vec![b("other")],
            now,
        );
        assert_eq!(wrong_key, vec![b("other")]);
        let (_, wrong_kind) = cache.page(
            b"cache-key",
            CollectionScanKind::Hash,
            old_cursor,
            1,
            vec![b("hash")],
            now,
        );
        assert_eq!(wrong_kind, vec![b("hash")]);
        for index in 0..ScanCursorCache::CAPACITY {
            let current = vec![b(&format!("fresh-{index}")); 129];
            cache.page(b"cache-key", CollectionScanKind::Set, 0, 1, current, now);
        }
        assert_eq!(cache.entries.len(), ScanCursorCache::CAPACITY);
        let (_, restarted) = cache.page(
            b"cache-key",
            CollectionScanKind::Set,
            old_cursor,
            1,
            vec![b("fresh")],
            now,
        );
        assert_eq!(restarted, vec![b("fresh")]);

        let (cursor, _) = cache.page(b"cache-key", CollectionScanKind::Set, 0, 1, members, now);
        assert_ne!(cursor, 0);
        let (_, restarted) = cache.page(
            b"cache-key",
            CollectionScanKind::Set,
            cursor,
            1,
            vec![b("after-expiry")],
            now + ScanCursorCache::IDLE_TTL + Duration::from_secs(1),
        );
        assert_eq!(restarted, vec![b("after-expiry")]);
        assert!(cache.entries.len() <= 1);
    }

    #[test]
    fn collection_scan_memory_metric_tracks_live_snapshots() {
        let now = Instant::now();
        let store = Store::new(2);
        let key = b("scan:metric");
        let members = (0..129)
            .map(|index| b(&format!("member-{index:03}")))
            .collect::<Vec<_>>();
        store.sadd(key.clone(), &members, now).unwrap();
        assert_eq!(store.scan_cursor_bytes(), 0);

        let keys = [key.clone()];
        let mut txn = store.txn(&keys, false);
        let (cursor, _) = txn
            .collection_scan(&key, scan_options(0, 5, CollectionScanKind::Set), now)
            .unwrap();
        drop(txn);
        assert_ne!(cursor, 0);
        assert!(store.scan_cursor_bytes() > 0);

        let mut txn = store.txn(&keys, false);
        let (next, _) = txn
            .collection_scan(
                &key,
                scan_options(cursor, 256, CollectionScanKind::Set),
                now,
            )
            .unwrap();
        drop(txn);
        assert_eq!(next, 0);
        assert_eq!(store.scan_cursor_bytes(), 0);
    }

    #[test]
    fn scan_iteration_survives_concurrent_add_delete_and_expiry() {
        let now = Instant::now();
        let store = Arc::new(Store::new(8));
        let stable = (0..512)
            .map(|index| {
                let key = b(&format!("scan:stable:{index}"));
                store
                    .set(key.clone(), b("value"), SetOpts::default(), now)
                    .unwrap();
                key
            })
            .collect::<HashSet<_>>();
        let mut existing_universe = stable.clone();
        for index in 0..127 {
            let key = b(&format!("scan:changing:{index}"));
            store
                .set(key.clone(), b("value"), SetOpts::default(), now)
                .unwrap();
            existing_universe.insert(key.clone());
            store.del(&[key], now);
        }
        let start = Arc::new(std::sync::Barrier::new(2));
        let writer = {
            let store = store.clone();
            let start = start.clone();
            std::thread::spawn(move || {
                start.wait();
                for index in 0..10_000 {
                    let key = b(&format!("scan:changing:{}", index % 127));
                    let at = Instant::now();
                    store
                        .set(key.clone(), b("value"), SetOpts::default(), at)
                        .unwrap();
                    if index % 2 == 0 {
                        store.del(&[key], Instant::now());
                    } else if index % 5 == 0 {
                        store.expire_at(&key, Instant::now() - S, Instant::now());
                    }
                }
            })
        };

        start.wait();
        let mut cursor = 0;
        let mut seen = HashSet::new();
        let mut pages = 0;
        loop {
            let (next, keys) = store.scan(cursor, 1, None, None, Instant::now()).unwrap();
            assert!(keys.iter().all(|key| existing_universe.contains(key)));
            seen.extend(keys);
            pages += 1;
            assert!(pages <= store.shards.len() * SCAN_BUCKETS + 1);
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
        writer.join().unwrap();
        assert!(stable.is_subset(&seen));
    }

    #[test]
    fn allkeys_lru_allows_a_large_write_that_needs_nine_evictions() {
        let small_size = string_entry_size(b"k000", b"v");
        let budget = 10 * small_size;
        let st = Store::with_limits(1, budget, Eviction::AllKeysLru);
        let now = Instant::now();
        for i in 0..10 {
            st.set(b(&format!("k{i:03}")), b("v"), SetOpts::default(), now)
                .unwrap();
        }

        let large_key = b("large");
        let large_value_len = 9 * small_size - large_key.len() - ENTRY_OVERHEAD;
        let large_value = Bytes::from(vec![b'x'; large_value_len]);
        assert_eq!(string_entry_size(&large_key, &large_value), 9 * small_size);
        st.set(large_key.clone(), large_value, SetOpts::default(), now)
            .unwrap();
        assert_eq!(st.used_memory(), budget);
        assert_eq!(st.len(), 2);
        assert_eq!(st.evicted_total(), 9);
        st.check_invariants();
        st.check_budget();
    }

    #[test]
    fn noeviction_returns_oom_but_del_and_reads_still_work() {
        let budget = string_entry_size(b"k", b"v");
        let st = Store::with_limits(1, budget, Eviction::NoEviction);
        let now = Instant::now();
        st.set(b("k"), b("v"), SetOpts::default(), now).unwrap();
        assert_eq!(st.get(b"k", now), Some(b("v")));
        assert_eq!(
            st.set(b("x"), b("v"), SetOpts::default(), now),
            Err(StoreError::Oom)
        );
        assert_eq!(st.del(&[b"k"], now), 1);
        assert_eq!(
            st.set(b("x"), b("v"), SetOpts::default(), now),
            Ok((true, None))
        );
        st.check_invariants();
        st.check_budget();
    }

    #[test]
    fn volatile_lru_only_evicts_keys_with_a_ttl() {
        let budget = string_entry_size(b"k", b"v");
        let now = Instant::now();
        let no_volatile = Store::with_limits(1, budget, Eviction::VolatileLru);
        no_volatile
            .set(b("k"), b("v"), SetOpts::default(), now)
            .unwrap();
        assert_eq!(
            no_volatile.set(b("x"), b("v"), SetOpts::default(), now),
            Err(StoreError::Oom)
        );
        assert_eq!(no_volatile.get(b"k", now), Some(b("v")));

        let with_volatile = Store::with_limits(1, budget, Eviction::VolatileLru);
        with_volatile
            .set(
                b("k"),
                b("v"),
                SetOpts {
                    expires_at: Some(now + S),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        with_volatile
            .set(b("x"), b("v"), SetOpts::default(), now)
            .unwrap();
        assert_eq!(with_volatile.get(b"k", now), None);
        assert_eq!(with_volatile.evicted_total(), 1);
        with_volatile.check_invariants();
        with_volatile.check_budget();
    }

    #[test]
    fn mset_does_not_write_any_key_if_one_shard_cannot_fit() {
        let budget = string_entry_size(b"k0000", b"v");
        let st = Store::with_limits(2, budget * 2, Eviction::NoEviction);
        let keys: Vec<String> = (0..10_000).map(|i| format!("k{i:04}")).collect();
        let existing = keys
            .iter()
            .find(|key| st.shard_of(key.as_bytes()) == 0)
            .cloned()
            .unwrap();
        let empty_shard_key = keys
            .iter()
            .find(|key| st.shard_of(key.as_bytes()) == 1)
            .cloned()
            .unwrap();
        let full_shard_key = keys
            .iter()
            .find(|key| st.shard_of(key.as_bytes()) == 0 && key.as_str() != existing.as_str())
            .cloned()
            .unwrap();
        let now = Instant::now();
        st.set(b(&existing), b("v"), SetOpts::default(), now)
            .unwrap();
        assert_eq!(
            st.mset(
                vec![(b(&empty_shard_key), b("v")), (b(&full_shard_key), b("v")),],
                now,
            ),
            Err(StoreError::Oom)
        );
        assert_eq!(st.get(empty_shard_key.as_bytes(), now), None);
        assert_eq!(st.get(full_shard_key.as_bytes(), now), None);
        assert_eq!(st.get(existing.as_bytes(), now), Some(b("v")));
        st.check_invariants();
    }

    #[test]
    fn successful_writes_respect_each_shard_budget() {
        let st = Store::with_limits(4, 1024, Eviction::AllKeysRandom);
        let now = Instant::now();
        for i in 0..200 {
            let key = b(&format!("k{i:04}"));
            if st.set(key.clone(), b("v"), SetOpts::default(), now).is_ok() {
                st.check_invariants();
            }
            if i % 10 == 0 {
                let _ = st.incr_by(&key, 1, now);
                st.check_invariants();
                st.check_budget();
            }
        }
    }

    #[test]
    fn hash_growth_uses_the_shard_budget_and_keeps_the_hash_as_one_key() {
        let budget = string_entry_size(b"hash", b"");
        let store = Store::with_limits(1, budget + FIELD_OVERHEAD + 9, Eviction::NoEviction);
        let now = Instant::now();
        assert_eq!(
            store.hset(b("hash"), vec![(b("f"), b("12345678"))], now),
            Ok(1)
        );
        assert_eq!(
            store.hset(b("hash"), vec![(b("g"), b("x"))], now),
            Err(StoreError::Oom)
        );
        assert_eq!(store.key_type(b"hash", now), Some(ValueType::Hash));
        assert_eq!(store.hlen(b"hash", now), Ok(1));
        store.check_invariants();
        store.check_budget();
    }

    proptest! {
        #[test]
        fn random_string_hash_and_list_operations_preserve_accounting(
            ops in prop::collection::vec((0u8..12, 0u8..16, 0u8..8, 0u8..32), 0..256)
        ) {
            let store = Store::with_limits(4, 512, Eviction::AllKeysLru);
            let base = Instant::now();
            for (i, (op, key_id, field_id, value_id)) in ops.into_iter().enumerate() {
                let now = base + Duration::from_millis(i as u64);
                let key = b(&format!("k{key_id}"));
                let field = b(&format!("f{field_id}"));
                let value = b(&format!("v{value_id}"));
                match op {
                    0 => { let _ = store.set(key, value, SetOpts::default(), now); }
                    1 => { let _ = store.hset(key, vec![(field, value)], now); }
                    2 => { let _ = store.hsetnx(key, field, value, now); }
                    3 => { let _ = store.hdel(&key, &[field], now); }
                    4 => { let _ = store.incr_by(&key, i as i64 % 5, now); }
                    5 => { let _ = store.hincrby(key, field, i as i64 % 5, now); }
                    6 => { let _ = store.expire_at(&key, now + S, now); }
                    7 => { let _ = store.del(&[key], now); }
                    8 => {
                        let side = if field_id % 2 == 0 { ListSide::Left } else { ListSide::Right };
                        let _ = store.list_push(key, vec![value], side, false, now);
                    }
                    9 => {
                        let side = if field_id % 2 == 0 { ListSide::Left } else { ListSide::Right };
                        let _ = store.list_pop(&key, 1, side, now);
                    }
                    10 => { let _ = store.list_set(&key, i as i64 % 5 - 2, value, now); }
                    _ => { let _ = store.list_trim(&key, -3, 4, now); }
                }
                store.check_invariants();
                store.check_budget();
            }
        }
    }

    #[test]
    fn eviction_del_precedes_write_and_oom_appends_nothing() {
        let journal = Arc::new(Journal::new());
        journal.enable_aof();
        let budget = string_entry_size(b"k1", b"v");
        let st = Store::with_journal_and_limits(1, journal.clone(), budget, Eviction::AllKeysLru);
        let now = Instant::now();
        st.set(b("k1"), b("v"), SetOpts::default(), now).unwrap();
        st.set(b("k2"), b("v"), SetOpts::default(), now).unwrap();

        let (mut encoded, _) = journal.take_aof(Duration::ZERO);
        let mut effects = Vec::new();
        while !encoded.is_empty() {
            let command = parse_command(&mut encoded, &Limits::default())
                .unwrap()
                .unwrap();
            effects.push(Effect::parse(&command).unwrap());
        }
        assert_eq!(
            effects,
            vec![
                Effect::Set {
                    key: b("k1"),
                    val: b("v"),
                    exp: None,
                },
                Effect::Del(vec![b("k1")]),
                Effect::Set {
                    key: b("k2"),
                    val: b("v"),
                    exp: None,
                },
            ]
        );

        let journal = Arc::new(Journal::new());
        journal.enable_aof();
        let st = Store::with_journal_and_limits(1, journal.clone(), budget, Eviction::NoEviction);
        st.set(b("k1"), b("v"), SetOpts::default(), now).unwrap();
        let offset = journal.offset();
        assert_eq!(
            st.set(b("k2"), b("v"), SetOpts::default(), now),
            Err(StoreError::Oom)
        );
        assert_eq!(journal.offset(), offset);
        st.check_invariants();
    }

    #[test]
    fn list_operations_keep_accounting_and_obey_budget() {
        let now = Instant::now();
        let store = Store::with_limits(1, 100, Eviction::NoEviction);
        assert_eq!(
            store
                .list_push(b("l"), vec![b("a")], ListSide::Right, false, now)
                .unwrap(),
            Some(1)
        );
        assert_eq!(store.used_memory(), 82);
        assert_eq!(
            store.list_push(
                b("l"),
                vec![b("12345678901234567890")],
                ListSide::Right,
                false,
                now
            ),
            Err(StoreError::Oom)
        );
        assert_eq!(store.list_range(b"l", 0, -1, now).unwrap(), vec![b("a")]);
        assert_eq!(
            store.list_set(b"missing", 0, b("v"), now),
            Err(StoreError::NoSuchKey)
        );
        assert_eq!(
            store.list_set(b"l", 4, b("v"), now),
            Err(StoreError::IndexOutOfRange)
        );
        assert_eq!(store.list_rem(b"l", 0, b"a", now).unwrap(), 1);
        assert_eq!(store.list_len(b"l", now).unwrap(), 0);
        assert_eq!(store.key_type(b"l", now), None);
        store.check_invariants();
        store.check_budget();

        let store = Store::with_limits(1, 100, Eviction::AllKeysLru);
        store
            .list_push(b("first"), vec![b("a")], ListSide::Right, false, now)
            .unwrap();
        store
            .list_push(b("second"), vec![b("b")], ListSide::Right, false, now)
            .unwrap();
        assert_eq!(store.key_type(b"first", now), None);
        assert_eq!(store.list_len(b"second", now).unwrap(), 1);
        assert_eq!(store.evicted_total(), 1);
        store.check_invariants();
    }

    #[tokio::test]
    async fn cross_shard_blocking_move_preserves_reliable_queue() {
        let store = Arc::new(Store::new(4));
        let src = b("source");
        let dst = (0..)
            .map(|n| b(&format!("queue-{n}")))
            .find(|key| store.shard_of(key) != store.shard_of(&src))
            .expect("found destination on another shard");
        assert_ne!(store.shard_of(&src), store.shard_of(&dst));

        let waiting = tokio::spawn({
            let store = store.clone();
            let (src, dst) = (src.clone(), dst.clone());
            async move {
                store
                    .blocking_move(
                        src,
                        dst,
                        ListSide::Left,
                        ListSide::Right,
                        Some(Duration::from_secs(2)),
                    )
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while store.blocked_clients() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("BLMOVE waiter was not registered");

        assert_eq!(
            store
                .list_push(
                    src.clone(),
                    vec![b("job-1")],
                    ListSide::Right,
                    false,
                    Instant::now()
                )
                .unwrap(),
            Some(1)
        );
        assert_eq!(waiting.await.unwrap().unwrap(), Some(b("job-1")));
        assert_eq!(store.list_len(&src, Instant::now()).unwrap(), 0);
        assert_eq!(
            store.list_range(&dst, 0, -1, Instant::now()).unwrap(),
            vec![b("job-1")]
        );
        store.check_invariants();
    }

    #[tokio::test]
    async fn blocking_stream_read_resolves_dollar_at_registration() {
        let store = Arc::new(Store::new(4));
        let key = b("events");
        let now = Instant::now();
        let mut txn = store.txn(std::slice::from_ref(&key), false);
        let first = txn
            .stream_add(
                key.clone(),
                StreamIdSpec::Explicit(StreamId { ms: 1, seq: 0 }),
                vec![(b("field"), b("old"))].into_boxed_slice(),
                1,
                now,
            )
            .unwrap();
        drop(txn);

        let waiting = tokio::spawn({
            let store = store.clone();
            let key = key.clone();
            async move {
                store
                    .blocking_stream_read(
                        vec![(key, StreamReadId::AtEnd)],
                        Some(1),
                        Some(Duration::from_secs(2)),
                    )
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while store.blocked_clients() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("XREAD waiter was not registered");

        let mut txn = store.txn(std::slice::from_ref(&key), false);
        let next = txn
            .stream_add(
                key.clone(),
                StreamIdSpec::Explicit(StreamId { ms: 2, seq: 0 }),
                vec![(b("field"), b("new"))].into_boxed_slice(),
                2,
                Instant::now(),
            )
            .unwrap();
        drop(txn);
        store.serve_blocked(&key);
        let entries = waiting.await.unwrap().unwrap().unwrap();
        assert_eq!(entries[0].1[0].0, next);
        assert_ne!(entries[0].1[0].0, first);
    }

    #[tokio::test]
    async fn blocking_group_read_delivers_to_pel_when_served() {
        let store = Arc::new(Store::new(4));
        let key = b("events");
        let now = Instant::now();
        let mut txn = store.txn(std::slice::from_ref(&key), false);
        txn.stream_add(
            key.clone(),
            StreamIdSpec::Explicit(StreamId { ms: 1, seq: 0 }),
            vec![(b("field"), b("old"))].into_boxed_slice(),
            1,
            now,
        )
        .unwrap();
        txn.stream_create_group(
            key.clone(),
            b("workers"),
            StreamId { ms: 1, seq: 0 },
            Some(1),
            false,
            now,
        )
        .unwrap();
        drop(txn);

        let waiting = tokio::spawn({
            let store = store.clone();
            let key = key.clone();
            async move {
                store
                    .blocking_stream_group_read(
                        vec![key],
                        b("workers"),
                        b("consumer-1"),
                        Some(1),
                        false,
                        Some(Duration::from_secs(2)),
                    )
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while store.blocked_clients() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("XREADGROUP waiter was not registered");

        let mut txn = store.txn(std::slice::from_ref(&key), false);
        let delivered = txn
            .stream_add(
                key.clone(),
                StreamIdSpec::Explicit(StreamId { ms: 2, seq: 0 }),
                vec![(b("field"), b("new"))].into_boxed_slice(),
                2,
                Instant::now(),
            )
            .unwrap();
        drop(txn);
        store.serve_blocked(&key);
        let entries = waiting.await.unwrap().unwrap().unwrap();
        assert_eq!(entries[0].1[0].0, delivered);

        let mut txn = store.txn(std::slice::from_ref(&key), false);
        let consumer = txn
            .with_stream(&key, Instant::now(), |stream| {
                stream
                    .and_then(|stream| stream.groups.get(&b("workers")))
                    .and_then(|group| group.pel.get(&delivered))
                    .map(|pending| pending.consumer.clone())
            })
            .unwrap();
        assert_eq!(consumer, Some(b("consumer-1")));
    }
}
