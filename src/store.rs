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
use std::collections::{BinaryHeap, HashMap};
use std::fmt;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard};

use crate::journal::{clock, Effect, Journal};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreError {
    NotInteger,
    Overflow,
    Oom,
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

struct Entry {
    val: Bytes,
    exp: Option<Instant>,
    slot: u32,
    last_access: Instant,
}

impl Entry {
    fn dead(&self, now: Instant) -> bool {
        self.exp.is_some_and(|e| e <= now)
    }
}

struct Shard {
    map: HashMap<Bytes, Entry>,
    keys: Vec<Bytes>,
    deadlines: BinaryHeap<Reverse<(Instant, Bytes)>>,
    used: usize,
    rng: u64,
    eviction_pool: Vec<(Bytes, Instant)>,
}

impl Shard {
    fn new(rng: u64) -> Shard {
        Shard {
            map: HashMap::new(),
            keys: Vec::new(),
            deadlines: BinaryHeap::new(),
            used: 0,
            rng: if rng == 0 { 0x9e37_79b9_7f4a_7c15 } else { rng },
            eviction_pool: Vec::new(),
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

    fn entry_size(key: &[u8], val: &[u8]) -> usize {
        key.len() + val.len() + ENTRY_OVERHEAD
    }

    fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let entry = self.map.remove(key)?;
        self.used -= Self::entry_size(key, &entry.val);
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

    fn insert(&mut self, key: Bytes, val: Bytes, exp: Option<Instant>, now: Instant) {
        self.remove(&key);
        let slot = u32::try_from(self.keys.len()).expect("shard contains more than u32::MAX keys");
        self.used += Self::entry_size(&key, &val);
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

    fn replace_value(&mut self, key: &[u8], val: Bytes, now: Instant) {
        let entry = self.map.get_mut(key).expect("live key");
        self.used -= entry.val.len();
        self.used += val.len();
        entry.val = val;
        entry.last_access = now;
    }

    fn clear(&mut self) {
        self.map.clear();
        self.keys.clear();
        self.deadlines.clear();
        self.used = 0;
        self.eviction_pool.clear();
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
                    freed += Self::entry_size(&victim, &entry.val);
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
            freed += Self::entry_size(&victim, &entry.val);
            victims.push(victim);
        }
        Some(victims)
    }
}

/// Pads each shard to its own cache lines so neighbouring locks do not
/// false-share.
#[repr(align(128))]
struct Padded(Mutex<Shard>);

pub struct Store {
    shards: Box<[Padded]>,
    mask: usize,
    hasher: RandomState,
    expired: AtomicU64,
    evicted: AtomicU64,
    maxmemory: usize,
    budget: Option<usize>,
    eviction: Eviction,
    journal: Option<Arc<Journal>>,
    /// A replica never expires keys itself; see [`Store::set_replica`].
    replica: AtomicBool,
}

impl Shard {
    /// Returns the live entry for `key`, deleting it first if it has expired.
    fn live(&mut self, key: &[u8], now: Instant, st: &Store) -> Option<&mut Entry> {
        if self.map.get(key).is_some_and(|e| e.dead(now)) {
            if st.replica.load(Relaxed) {
                return None;
            }
            self.remove(key);
            st.expired.fetch_add(1, Relaxed);
            st.log(|j| j.del(&[key]));
            return None;
        }
        self.map.get_mut(key)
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
        Self::with_components(shards, maxmemory, eviction, None)
    }

    pub fn with_journal(shards: usize, journal: Arc<Journal>) -> Store {
        Self::with_components(shards, 0, Eviction::NoEviction, Some(journal))
    }

    pub fn with_journal_and_limits(
        shards: usize,
        journal: Arc<Journal>,
        maxmemory: usize,
        eviction: Eviction,
    ) -> Store {
        Self::with_components(shards, maxmemory, eviction, Some(journal))
    }

    fn with_components(
        shards: usize,
        maxmemory: usize,
        eviction: Eviction,
        journal: Option<Arc<Journal>>,
    ) -> Store {
        let n = shards.max(1).next_power_of_two();
        let hasher = RandomState::new();
        let budget = (maxmemory > 0).then_some(maxmemory / n);
        Store {
            shards: (0..n)
                .map(|i| Padded(Mutex::new(Shard::new(hasher.hash_one(i)))))
                .collect(),
            mask: n - 1,
            hasher,
            expired: AtomicU64::new(0),
            evicted: AtomicU64::new(0),
            maxmemory,
            budget,
            eviction,
            journal,
            replica: AtomicBool::new(false),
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

    pub fn maxmemory(&self) -> usize {
        self.maxmemory
    }

    pub fn eviction_policy(&self) -> Eviction {
        self.eviction
    }

    pub fn evicted_total(&self) -> u64 {
        self.evicted.load(Relaxed)
    }

    pub fn used_memory(&self) -> usize {
        self.shards.iter().map(|s| s.0.lock().used).sum()
    }

    pub fn shard_of(&self, key: &[u8]) -> usize {
        // High bits: HashMap uses the low bits of its own (different) hash.
        (self.hasher.hash_one(key) >> 32) as usize & self.mask
    }

    fn lock(&self, key: &[u8]) -> MutexGuard<'_, Shard> {
        self.shards[self.shard_of(key)].0.lock()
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
        Multi { idx, guards }
    }

    /// Keys expired so far, lazily or by `sweep`.
    pub fn expired_total(&self) -> u64 {
        self.expired.load(Relaxed)
    }

    /// Number of stored keys, including expired keys not yet reclaimed.
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| s.0.lock().map.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, key: &[u8], now: Instant) -> Option<Bytes> {
        self.lock(key).live(key, now, self).map(|e| {
            e.last_access = now;
            e.val.clone()
        })
    }

    /// `SET`. Returns whether the value was written and the previous value.
    pub fn set(
        &self,
        key: Bytes,
        val: Bytes,
        opts: SetOpts,
        now: Instant,
    ) -> Result<(bool, Option<Bytes>), StoreError> {
        let mut s = self.lock(&key);
        let old = s.live(&key, now, self).map(|e| {
            e.last_access = now;
            (e.val.clone(), e.exp)
        });
        let ok = match opts.cond {
            Cond::Always => true,
            Cond::Nx => old.is_none(),
            Cond::Xx => old.is_some(),
        };
        if ok {
            let exp = match (opts.keep_ttl, &old) {
                (true, Some((_, exp))) => *exp,
                (true, None) => None,
                (false, _) => opts.expires_at,
            };
            if let Some(budget) = self.budget {
                let old_size = old
                    .as_ref()
                    .map_or(0, |(old_val, _)| Shard::entry_size(&key, old_val));
                let target_used = s
                    .used
                    .checked_sub(old_size)
                    .and_then(|used| used.checked_add(Shard::entry_size(&key, &val)))
                    .ok_or(StoreError::Oom)?;
                let protected = [key.clone()];
                let victims = s
                    .eviction_plan(target_used, &protected, budget, self.eviction)
                    .ok_or(StoreError::Oom)?;
                for victim in &victims {
                    s.remove(victim);
                }
                if !victims.is_empty() {
                    self.log(|j| j.del(&victims));
                    self.evicted.fetch_add(victims.len() as u64, Relaxed);
                }
            }
            self.log(|j| j.set(&key, &val, exp));
            s.insert(key, val, exp, now);
        }
        Ok((ok, old.map(|(v, _)| v)))
    }

    /// `INCRBY`. Keeps any existing TTL, like Redis.
    pub fn incr_by(&self, key: &[u8], delta: i64, now: Instant) -> Result<i64, StoreError> {
        let mut s = self.lock(key);
        let (cur, exp) = match s.live(key, now, self) {
            Some(e) => {
                e.last_access = now;
                (parse_i64(&e.val).ok_or(StoreError::NotInteger)?, e.exp)
            }
            None => (0, None),
        };
        let next = cur.checked_add(delta).ok_or(StoreError::Overflow)?;
        let val = Bytes::copy_from_slice(itoa::Buffer::new().format(next).as_bytes());
        if let Some(budget) = self.budget {
            let old_size = s.map.get(key).map_or(0, |e| Shard::entry_size(key, &e.val));
            let target_used = s
                .used
                .checked_sub(old_size)
                .and_then(|used| used.checked_add(Shard::entry_size(key, &val)))
                .ok_or(StoreError::Oom)?;
            let protected = [Bytes::copy_from_slice(key)];
            let victims = s
                .eviction_plan(target_used, &protected, budget, self.eviction)
                .ok_or(StoreError::Oom)?;
            for victim in &victims {
                s.remove(victim);
            }
            if !victims.is_empty() {
                self.log(|j| j.del(&victims));
                self.evicted.fetch_add(victims.len() as u64, Relaxed);
            }
        }
        self.log(|j| j.set(key, &val, exp));
        match s.map.get(key) {
            Some(_) => s.replace_value(key, val, now),
            None => s.insert(Bytes::copy_from_slice(key), val, exp, now),
        }
        Ok(next)
    }

    /// `DEL`: removes all keys atomically, returning how many existed.
    pub fn del<K: AsRef<[u8]>>(&self, keys: &[K], now: Instant) -> i64 {
        let mut m = self.lock_many(keys);
        let mut gone: Vec<Bytes> = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            let s = m.shard(i);
            if s.live(k.as_ref(), now, self).is_some() {
                s.remove(k.as_ref());
                gone.push(Bytes::copy_from_slice(k.as_ref()));
            }
        }
        self.log(|j| j.del(&gone));
        gone.len() as i64
    }

    /// `EXISTS`: counts live keys; repeated keys count repeatedly.
    pub fn exists<K: AsRef<[u8]>>(&self, keys: &[K], now: Instant) -> i64 {
        let mut m = self.lock_many(keys);
        (0..keys.len())
            .filter(|&i| m.shard(i).live(keys[i].as_ref(), now, self).is_some())
            .count() as i64
    }

    /// `MGET`: a consistent snapshot of all keys.
    pub fn mget<K: AsRef<[u8]>>(&self, keys: &[K], now: Instant) -> Vec<Option<Bytes>> {
        let mut m = self.lock_many(keys);
        (0..keys.len())
            .map(|i| {
                m.shard(i).live(keys[i].as_ref(), now, self).map(|e| {
                    e.last_access = now;
                    e.val.clone()
                })
            })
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

        let Some(budget) = self.budget else {
            for (i, (key, _)) in pairs.iter().enumerate() {
                m.shard(i).live(key, now, self);
            }
            self.log(|j| j.mset(&pairs));
            for (i, (key, val)) in pairs.into_iter().enumerate() {
                let shard = m.shard(i);
                shard.insert(key, val, None, now);
            }
            return Ok(());
        };

        let mut by_shard: HashMap<usize, Vec<(Bytes, Bytes)>> = HashMap::new();
        for (i, (key, val)) in pairs.iter().enumerate() {
            let entries = by_shard.entry(m.idx[i]).or_default();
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
                    .map_or(0, |e| Shard::entry_size(key, &e.val));
                target_used = target_used
                    .checked_sub(old_size)
                    .and_then(|used| used.checked_add(Shard::entry_size(key, val)))
                    .ok_or(StoreError::Oom)?;
            }
            let victims = shard
                .eviction_plan(target_used, &protected, budget, self.eviction)
                .ok_or(StoreError::Oom)?;
            plans.insert(*shard_id, victims);
        }

        for (i, (key, _)) in pairs.iter().enumerate() {
            m.shard(i).live(key, now, self);
        }
        let victims: Vec<Bytes> = plans
            .values()
            .flat_map(|shard_victims| shard_victims.iter().cloned())
            .collect();
        if !victims.is_empty() {
            self.log(|j| j.del(&victims));
        }
        self.log(|j| j.mset(&pairs));

        let mut evicted = 0;
        for (shard_id, shard) in &mut m.guards {
            if let Some(victims) = plans.get(shard_id) {
                for victim in victims {
                    shard.remove(victim);
                }
                evicted += victims.len();
            }
            if let Some(entries) = by_shard.get(shard_id) {
                for (key, val) in entries {
                    shard.insert(key.clone(), val.clone(), None, now);
                }
            }
        }
        if evicted > 0 {
            self.evicted.fetch_add(evicted as u64, Relaxed);
        }
        Ok(())
    }

    /// `EXPIRE`/`PEXPIRE` with an absolute deadline; a deadline at or before
    /// `now` deletes the key. Returns whether the key existed.
    pub fn expire_at(&self, key: &[u8], at: Instant, now: Instant) -> bool {
        let mut s = self.lock(key);
        if s.live(key, now, self).is_none() {
            return false;
        }
        if at <= now {
            s.remove(key);
            self.expired.fetch_add(1, Relaxed);
            self.log(|j| j.del(&[key]));
            return true;
        }
        self.log(|j| j.expire_at(key, at));
        s.map.get_mut(key).expect("live").exp = Some(at);
        s.push_deadline(at, Bytes::copy_from_slice(key));
        true
    }

    /// `PERSIST`: returns whether a TTL was removed.
    pub fn persist(&self, key: &[u8], now: Instant) -> bool {
        let mut s = self.lock(key);
        match s.live(key, now, self) {
            Some(e) if e.exp.is_some() => {
                e.exp = None;
                self.log(|j| j.persist(key));
                true
            }
            _ => false,
        }
    }

    pub fn ttl(&self, key: &[u8], now: Instant) -> Ttl {
        match self.lock(key).live(key, now, self) {
            None => Ttl::Missing,
            Some(Entry { exp: None, .. }) => Ttl::Persistent,
            Some(Entry { exp: Some(at), .. }) => Ttl::Expires(*at - now),
        }
    }

    /// `FLUSHALL`. Holds every shard lock so the journal sees one cut: no
    /// concurrent write lands on both sides of it.
    pub fn flush(&self) {
        let mut all: Vec<_> = self.shards.iter().map(|s| s.0.lock()).collect();
        self.log(|j| j.flush());
        for s in all.iter_mut() {
            s.clear();
        }
    }

    /// Active expiry: removes up to `budget` due keys per shard. Each shard is
    /// locked separately so a sweep never stalls the whole keyspace.
    pub fn sweep(&self, now: Instant, budget: usize) -> usize {
        if self.replica.load(Relaxed) {
            return 0;
        }
        let mut removed = 0;
        for s in self.shards.iter() {
            let mut s = s.0.lock();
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
                    removed += 1;
                }
            }
        }
        self.expired.fetch_add(removed as u64, Relaxed);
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
                s.insert(key, val, exp, Instant::now());
            }
            Effect::MSet(pairs) => self.apply_mset(pairs),
            Effect::Del(keys) => {
                let mut m = self.lock_many(&keys);
                self.log(|j| j.del(&keys));
                for (i, k) in keys.iter().enumerate() {
                    m.shard(i).remove(k);
                }
            }
            Effect::ExpireAt(key, ms) => {
                let at = clock().instant(ms);
                let mut s = self.lock(&key);
                if let Some(e) = s.map.get_mut(&key) {
                    self.log(|j| j.expire_at(&key, at));
                    e.exp = Some(at);
                    s.push_deadline(at, key);
                }
            }
            Effect::Persist(key) => {
                let mut s = self.lock(&key);
                if let Some(e) = s.map.get_mut(&key) {
                    e.exp = None;
                    self.log(|j| j.persist(&key));
                }
            }
            Effect::Flush => self.flush(),
        }
    }

    fn apply_mset(&self, pairs: Vec<(Bytes, Bytes)>) {
        let now = Instant::now();
        let keys: Vec<&[u8]> = pairs.iter().map(|(key, _)| &key[..]).collect();
        let mut m = self.lock_many(&keys);
        drop(keys);
        self.log(|j| j.mset(&pairs));
        for (i, (key, val)) in pairs.into_iter().enumerate() {
            m.shard(i).insert(key, val, None, now);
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
        use std::hash::{Hash, Hasher};
        let (mut n, mut x) = (0, 0u64);
        for i in 0..self.shards.len() {
            for entry in self.dump_shard(i) {
                // `DefaultHasher::new()` uses fixed keys: stable across processes.
                let mut h = std::collections::hash_map::DefaultHasher::new();
                entry.hash(&mut h);
                x ^= h.finish();
                n += 1;
            }
        }
        (n, x)
    }

    /// Copies one shard for a snapshot: `(key, value, deadline in Unix ms)`.
    /// Values are reference-counted, so the lock is held for a pointer copy
    /// per key, and only for this shard.
    pub fn dump_shard(&self, i: usize) -> Vec<(Bytes, Bytes, Option<u64>)> {
        let s = self.shards[i].0.lock();
        s.map
            .iter()
            .map(|(k, e)| {
                (
                    k.clone(),
                    e.val.clone(),
                    e.exp.map(|at| clock().unix_ms(at)),
                )
            })
            .collect()
    }

    /// Inserts a snapshot entry without journalling it.
    pub fn load(&self, key: Bytes, val: Bytes, exp: Option<u64>) {
        let exp = exp.map(|ms| clock().instant(ms));
        self.lock(&key).insert(key, val, exp, Instant::now());
    }

    #[cfg(test)]
    fn deadlines(&self) -> usize {
        self.shards.iter().map(|s| s.0.lock().deadlines.len()).sum()
    }

    #[cfg(test)]
    fn check_invariants(&self) {
        for shard in &self.shards {
            let shard = shard.0.lock();
            assert_eq!(shard.keys.len(), shard.map.len());
            let used: usize = shard
                .map
                .iter()
                .map(|(key, entry)| Shard::entry_size(key, &entry.val))
                .sum();
            assert_eq!(shard.used, used);
            for (key, entry) in &shard.map {
                assert_eq!(shard.keys[entry.slot as usize], *key);
            }
        }
    }

    #[cfg(test)]
    fn check_budget(&self) {
        if let Some(budget) = self.budget {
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

struct Multi<'a> {
    idx: Vec<usize>,
    guards: Vec<(usize, MutexGuard<'a, Shard>)>,
}

impl Multi<'_> {
    /// The locked shard holding the `i`-th key.
    fn shard(&mut self, i: usize) -> &mut Shard {
        let want = self.idx[i];
        let at = self
            .guards
            .binary_search_by_key(&want, |(i, _)| *i)
            .expect("locked");
        &mut self.guards[at].1
    }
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
    const S: Duration = Duration::from_secs(1);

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
        let budget = 1000 * Shard::entry_size(b"k0000", b"v");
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
        let mut shard = Shard::new(6);
        for i in 0..10 {
            shard.insert(b(&format!("k{i:02}")), b("v"), None, now);
        }
        let protected: Vec<Bytes> = (0..9).map(|i| b(&format!("k{i:02}"))).collect();
        let budget = shard.used;
        let victims = shard
            .eviction_plan(budget + 1, &protected, budget, Eviction::AllKeysLru)
            .unwrap();
        assert_eq!(victims, vec![b("k09")]);
    }

    #[test]
    fn allkeys_lru_allows_a_large_write_that_needs_nine_evictions() {
        let small_size = Shard::entry_size(b"k000", b"v");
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
        assert_eq!(Shard::entry_size(&large_key, &large_value), 9 * small_size);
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
        let budget = Shard::entry_size(b"k", b"v");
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
        let budget = Shard::entry_size(b"k", b"v");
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
        let budget = Shard::entry_size(b"k0000", b"v");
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
    fn eviction_del_precedes_write_and_oom_appends_nothing() {
        let journal = Arc::new(Journal::new());
        journal.enable_aof();
        let budget = Shard::entry_size(b"k1", b"v");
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
}
