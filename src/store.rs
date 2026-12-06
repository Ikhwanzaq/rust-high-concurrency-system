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
}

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
}

impl Entry {
    fn dead(&self, now: Instant) -> bool {
        self.exp.is_some_and(|e| e <= now)
    }
}

#[derive(Default)]
struct Shard {
    map: HashMap<Bytes, Entry>,
    deadlines: BinaryHeap<Reverse<(Instant, Bytes)>>,
}

/// Pads each shard to its own cache lines so neighbouring locks do not
/// false-share.
#[repr(align(128))]
#[derive(Default)]
struct Padded(Mutex<Shard>);

pub struct Store {
    shards: Box<[Padded]>,
    mask: usize,
    hasher: RandomState,
    expired: AtomicU64,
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
            self.map.remove(key);
            st.expired.fetch_add(1, Relaxed);
            st.log(|j| j.del(&[key]));
            return None;
        }
        self.map.get_mut(key)
    }

    fn insert(&mut self, key: Bytes, val: Bytes, exp: Option<Instant>) {
        if let Some(at) = exp {
            self.push_deadline(at, key.clone());
        }
        self.map.insert(key, Entry { val, exp });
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
        let n = shards.max(1).next_power_of_two();
        Store {
            shards: (0..n).map(|_| Padded::default()).collect(),
            mask: n - 1,
            hasher: RandomState::new(),
            expired: AtomicU64::new(0),
            journal: None,
            replica: AtomicBool::new(false),
        }
    }

    /// A store that appends every change to `journal`.
    pub fn with_journal(shards: usize, journal: Arc<Journal>) -> Store {
        Store {
            journal: Some(journal),
            ..Store::new(shards)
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
        self.lock(key).live(key, now, self).map(|e| e.val.clone())
    }

    /// `SET`. Returns whether the value was written and the previous value.
    pub fn set(
        &self,
        key: Bytes,
        val: Bytes,
        opts: SetOpts,
        now: Instant,
    ) -> (bool, Option<Bytes>) {
        let mut s = self.lock(&key);
        let old = s.live(&key, now, self).map(|e| (e.val.clone(), e.exp));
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
            self.log(|j| j.set(&key, &val, exp));
            s.insert(key, val, exp);
        }
        (ok, old.map(|(v, _)| v))
    }

    /// `INCRBY`. Keeps any existing TTL, like Redis.
    pub fn incr_by(&self, key: &[u8], delta: i64, now: Instant) -> Result<i64, StoreError> {
        let mut s = self.lock(key);
        let (cur, exp) = match s.live(key, now, self) {
            Some(e) => (parse_i64(&e.val).ok_or(StoreError::NotInteger)?, e.exp),
            None => (0, None),
        };
        let next = cur.checked_add(delta).ok_or(StoreError::Overflow)?;
        let val = Bytes::copy_from_slice(itoa::Buffer::new().format(next).as_bytes());
        self.log(|j| j.set(key, &val, exp));
        match s.map.get_mut(key) {
            Some(e) => e.val = val,
            None => s.insert(Bytes::copy_from_slice(key), val, exp),
        }
        Ok(next)
    }

    /// `DEL`: removes all keys atomically, returning how many existed.
    pub fn del<K: AsRef<[u8]>>(&self, keys: &[K], now: Instant) -> i64 {
        let mut m = self.lock_many(keys);
        let mut gone = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            let s = m.shard(i);
            if s.live(k.as_ref(), now, self).is_some() {
                s.map.remove(k.as_ref());
                gone.push(k.as_ref());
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
                m.shard(i)
                    .live(keys[i].as_ref(), now, self)
                    .map(|e| e.val.clone())
            })
            .collect()
    }

    /// `MSET`: all pairs become visible at once. Clears TTLs, like Redis.
    pub fn mset(&self, pairs: Vec<(Bytes, Bytes)>) {
        let keys: Vec<&[u8]> = pairs.iter().map(|(k, _)| &k[..]).collect();
        let mut m = self.lock_many(&keys);
        self.log(|j| j.mset(&pairs));
        for (i, (k, v)) in pairs.into_iter().enumerate() {
            m.shard(i).insert(k, v, None);
        }
    }

    /// `EXPIRE`/`PEXPIRE` with an absolute deadline; a deadline at or before
    /// `now` deletes the key. Returns whether the key existed.
    pub fn expire_at(&self, key: &[u8], at: Instant, now: Instant) -> bool {
        let mut s = self.lock(key);
        if s.live(key, now, self).is_none() {
            return false;
        }
        if at <= now {
            s.map.remove(key);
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
            **s = Shard::default();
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
                    s.map.remove(&key);
                    self.log(|j| j.del(&[&key]));
                    removed += 1;
                }
            }
        }
        self.expired.fetch_add(removed as u64, Relaxed);
        removed
    }

    /// Applies a journal record (AOF replay, replication). Unlike the command
    /// methods this never consults the clock: a key whose deadline has passed
    /// is still a key until a `DEL` record or local expiry removes it, so a
    /// replay reaches the same state whenever it runs.
    pub fn apply(&self, e: Effect) {
        match e {
            Effect::Set { key, val, exp } => {
                let exp = exp.map(|ms| clock().instant(ms));
                let mut s = self.lock(&key);
                self.log(|j| j.set(&key, &val, exp));
                s.insert(key, val, exp);
            }
            Effect::MSet(pairs) => self.mset(pairs),
            Effect::Del(keys) => {
                let mut m = self.lock_many(&keys);
                self.log(|j| j.del(&keys));
                for (i, k) in keys.iter().enumerate() {
                    m.shard(i).map.remove(k);
                }
            }
            Effect::ExpireAt(key, ms) => {
                let at = clock().instant(ms);
                let mut s = self.lock(&key);
                if let Some(e) = s.map.get_mut(&key) {
                    e.exp = Some(at);
                    self.log(|j| j.expire_at(&key, at));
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
        self.lock(&key).insert(key, val, exp);
    }

    #[cfg(test)]
    fn deadlines(&self) -> usize {
        self.shards.iter().map(|s| s.0.lock().deadlines.len()).sum()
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
        assert_eq!(st.set(b("k"), b("1"), xx, t), (false, None));
        assert_eq!(st.set(b("k"), b("1"), nx, t), (true, None));
        assert_eq!(st.set(b("k"), b("2"), nx, t), (false, Some(b("1"))));
        assert_eq!(st.set(b("k"), b("3"), xx, t), (true, Some(b("1"))));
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
        st.set(b("k"), b("v"), ttl, t);
        st.set_replica(true);
        let late = t + 2 * S;
        assert_eq!(st.get(b"k", late), None);
        assert_eq!(st.sweep(late, 100), 0);
        assert_eq!(st.digest().0, 1, "still stored");
        // The leader, whose clock decides, kept the key.
        st.apply(Effect::Persist(b("k")));
        assert_eq!(st.get(b"k", late), Some(b("v")));

        st.set(b("k"), b("v"), ttl, t);
        let before = st.digest();
        assert_eq!(st.get(b"k", late), None);
        assert_eq!(st.digest(), before);
        st.apply(Effect::Del(vec![b("k")]));
        assert_eq!(st.digest(), (0, 0));

        // A leader again: expiry is local.
        st.set(b("k"), b("v"), ttl, t);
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
        );
        assert_eq!(st.ttl(b"k", t + S), Ttl::Expires(9 * S));
        let keep = SetOpts {
            keep_ttl: true,
            ..Default::default()
        };
        st.set(b("k"), b("v2"), keep, t);
        assert_eq!(st.ttl(b"k", t), Ttl::Expires(10 * S));
        assert!(st.persist(b"k", t));
        assert!(!st.persist(b"k", t));
        assert_eq!(st.ttl(b"k", t + 100 * S), Ttl::Persistent);
        assert!(st.expire_at(b"k", t + 5 * S, t));
        assert_eq!(st.get(b"k", t + 5 * S), None);
        assert_eq!(st.ttl(b"k", t), Ttl::Missing);
        assert_eq!(st.expired_total(), 1);
        st.set(b("x"), b("v"), SetOpts::default(), t);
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
        st.set(b("a"), b("1"), ex(1), t);
        st.set(b("b"), b("1"), ex(1), t);
        st.set(b("b"), b("2"), ex(100), t); // stale 1s deadline remains in heap
        st.set(b("c"), b("1"), ex(1), t);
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
            );
        }
        assert!(st.deadlines() <= 1026, "{}", st.deadlines());
    }

    #[test]
    fn incr_semantics() {
        let st = Store::new(4);
        let t = Instant::now();
        assert_eq!(st.incr_by(b"n", 5, t), Ok(5));
        assert_eq!(st.incr_by(b"n", -7, t), Ok(-2));
        st.set(b("n"), b(&i64::MAX.to_string()), SetOpts::default(), t);
        assert_eq!(st.incr_by(b"n", 1, t), Err(StoreError::Overflow));
        for bad in ["x", "", " 1", "+1", "01", "-0", "1.5"] {
            st.set(b("s"), b(bad), SetOpts::default(), t);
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
        );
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
        st.mset(pairs);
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
                        st.mset(keys.iter().map(|k| (k.clone(), v.clone())).collect());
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
}
