use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::{mpsc, watch};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Options {
    pub bcast: bool,
    pub optin: bool,
    pub optout: bool,
    pub noloop: bool,
    pub prefixes: Vec<Bytes>,
}

#[derive(Debug)]
pub struct PushFrame {
    pub keys: Vec<Bytes>,
    pub all: bool,
}

struct Client {
    options: Options,
    sender: mpsc::Sender<PushFrame>,
    disconnect: watch::Sender<bool>,
    tracked_keys: HashSet<(usize, Bytes)>,
}

pub struct TrackingHub {
    active: Arc<AtomicUsize>,
    clients: Mutex<HashMap<u64, Client>>,
    shards: Vec<Mutex<HashMap<Bytes, HashSet<u64>>>>,
    max_keys: usize,
    configured_max_keys: usize,
    disconnects: AtomicU64,
}

thread_local! {
    static ORIGIN_CLIENT: Cell<Option<u64>> = const { Cell::new(None) };
}

pub struct OriginGuard(Option<u64>);

impl Drop for OriginGuard {
    fn drop(&mut self) {
        ORIGIN_CLIENT.with(|origin| origin.set(self.0));
    }
}

pub fn set_origin(client_id: u64) -> OriginGuard {
    let previous = ORIGIN_CLIENT.with(|origin| {
        let previous = origin.get();
        origin.set(Some(client_id));
        previous
    });
    OriginGuard(previous)
}

impl TrackingHub {
    pub fn new(shards: usize, max_keys: usize) -> TrackingHub {
        TrackingHub {
            active: Arc::new(AtomicUsize::new(0)),
            clients: Mutex::new(HashMap::new()),
            shards: (0..shards).map(|_| Mutex::new(HashMap::new())).collect(),
            max_keys: if max_keys == 0 { usize::MAX } else { max_keys },
            configured_max_keys: max_keys,
            disconnects: AtomicU64::new(0),
        }
    }

    pub fn active_counter(&self) -> Arc<AtomicUsize> {
        self.active.clone()
    }

    pub fn active_clients(&self) -> usize {
        self.active.load(Relaxed)
    }

    pub fn disconnects_total(&self) -> u64 {
        self.disconnects.load(Relaxed)
    }

    pub fn table_limit(&self) -> usize {
        self.configured_max_keys
    }

    pub fn table_entries(&self) -> usize {
        self.shards.iter().map(|shard| shard.lock().len()).sum()
    }

    pub fn table_memory_bytes(&self) -> usize {
        let table_bytes = self
            .shards
            .iter()
            .map(|shard| {
                let shard = shard.lock();
                shard
                    .iter()
                    .map(|(key, clients)| {
                        std::mem::size_of::<(Bytes, HashSet<u64>)>()
                            + key.len()
                            + clients.len() * std::mem::size_of::<u64>()
                    })
                    .sum::<usize>()
            })
            .sum::<usize>();
        let client_bytes = self
            .clients
            .lock()
            .values()
            .map(|client| client.tracked_keys.len() * std::mem::size_of::<(usize, Bytes)>())
            .sum::<usize>();
        table_bytes + client_bytes
    }

    pub fn register(
        &self,
        id: u64,
        options: Options,
        sender: mpsc::Sender<PushFrame>,
        disconnect: watch::Sender<bool>,
    ) {
        let mut clients = self.clients.lock();
        let tracked_keys = clients
            .remove(&id)
            .map_or_else(HashSet::new, |client| client.tracked_keys);
        clients.insert(
            id,
            Client {
                options,
                sender,
                disconnect,
                tracked_keys,
            },
        );
        self.active.fetch_add(1, Relaxed);
    }

    pub fn unregister(&self, id: u64) {
        let client = self.clients.lock().remove(&id);
        let Some(client) = client else {
            return;
        };
        self.active.fetch_sub(1, Relaxed);
        for (shard, key) in client.tracked_keys {
            let mut keys = self.shards[shard].lock();
            if let Some(clients) = keys.get_mut(&key) {
                clients.remove(&id);
                if clients.is_empty() {
                    keys.remove(&key);
                }
            }
        }
    }

    pub fn track_read(&self, id: u64, shard: usize, key: &[u8]) {
        if self.active.load(Relaxed) == 0 {
            return;
        }
        let key = Bytes::copy_from_slice(key);
        let mut notifications: HashMap<u64, Vec<Bytes>> = HashMap::new();
        {
            let mut clients = self.clients.lock();
            let Some(client) = clients.get(&id) else {
                return;
            };
            if client.options.bcast {
                return;
            }
            let mut keys = self.shards[shard].lock();
            if !keys.contains_key(&key) {
                let per_shard_limit = self.max_keys / self.shards.len()
                    + usize::from(shard < self.max_keys % self.shards.len());
                if per_shard_limit == 0 {
                    notifications.entry(id).or_default().push(key);
                    drop(keys);
                    drop(clients);
                    self.enqueue(notifications, false);
                    return;
                }
                if keys.len() >= per_shard_limit {
                    if let Some(evicted) = keys.keys().next().cloned() {
                        if let Some(ids) = keys.remove(&evicted) {
                            for client_id in ids {
                                if let Some(client) = clients.get_mut(&client_id) {
                                    client.tracked_keys.remove(&(shard, evicted.clone()));
                                    notifications
                                        .entry(client_id)
                                        .or_default()
                                        .push(evicted.clone());
                                }
                            }
                        }
                    }
                }
                keys.entry(key.clone()).or_default();
            }
            keys.get_mut(&key)
                .expect("inserted tracking key")
                .insert(id);
            clients
                .get_mut(&id)
                .expect("registered client")
                .tracked_keys
                .insert((shard, key));
        }
        self.enqueue(notifications, false);
    }

    pub fn invalidate(&self, shard: usize, keys: &[Bytes]) {
        self.invalidate_many(vec![(shard, keys.to_vec())]);
    }

    pub fn invalidate_many(&self, changes: Vec<(usize, Vec<Bytes>)>) {
        if self.active.load(Relaxed) == 0 {
            return;
        }
        let mut notifications: HashMap<u64, Vec<Bytes>> = HashMap::new();
        let mut removed = Vec::new();
        let mut changed_keys = Vec::new();
        let mut seen = HashSet::new();
        for (shard, keys) in changes {
            let mut table = self.shards[shard].lock();
            for key in keys {
                if !seen.insert(key.clone()) {
                    continue;
                }
                changed_keys.push(key.clone());
                if let Some(clients) = table.remove(&key) {
                    removed.extend(clients.into_iter().map(|id| (shard, id, key.clone())));
                }
            }
        }
        let origin = ORIGIN_CLIENT.with(Cell::get);
        {
            let mut clients = self.clients.lock();
            for (shard, id, key) in removed {
                if let Some(client) = clients.get_mut(&id) {
                    client.tracked_keys.remove(&(shard, key.clone()));
                    if !(client.options.noloop && origin == Some(id)) {
                        notifications.entry(id).or_default().push(key);
                    }
                }
            }
            for (id, client) in clients.iter() {
                if client.options.bcast && !(client.options.noloop && origin == Some(*id)) {
                    let selected = changed_keys
                        .iter()
                        .filter(|key| {
                            client.options.prefixes.is_empty()
                                || client
                                    .options
                                    .prefixes
                                    .iter()
                                    .any(|prefix| key.starts_with(prefix))
                        })
                        .cloned()
                        .collect::<Vec<_>>();
                    if !selected.is_empty() {
                        notifications.entry(*id).or_default().extend(selected);
                    }
                }
            }
        }
        self.enqueue(notifications, false);
    }

    pub fn invalidate_all(&self) {
        if self.active.load(Relaxed) == 0 {
            return;
        }
        for shard in &self.shards {
            shard.lock().clear();
        }
        let mut notifications = HashMap::new();
        let origin = ORIGIN_CLIENT.with(Cell::get);
        {
            let mut clients = self.clients.lock();
            for (id, client) in clients.iter_mut() {
                client.tracked_keys.clear();
                if !(client.options.noloop && origin == Some(*id)) {
                    notifications.insert(*id, Vec::new());
                }
            }
        }
        self.enqueue(notifications, true);
    }

    fn enqueue(&self, notifications: HashMap<u64, Vec<Bytes>>, all: bool) {
        let mut disconnected = Vec::new();
        {
            let clients = self.clients.lock();
            for (id, keys) in notifications {
                let Some(client) = clients.get(&id) else {
                    continue;
                };
                if client.sender.try_send(PushFrame { keys, all }).is_err() {
                    let _ = client.disconnect.send(true);
                    disconnected.push(id);
                    self.disconnects.fetch_add(1, Relaxed);
                }
            }
        }
        for id in disconnected {
            self.unregister(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Options, TrackingHub};
    use bytes::Bytes;
    use tokio::sync::{mpsc, watch};

    #[test]
    fn table_limit_evicts_keys_and_full_queue_disconnects_client() {
        let hub = TrackingHub::new(1, 1);
        let (push_tx, mut push_rx) = mpsc::channel(1);
        let (disconnect_tx, disconnect_rx) = watch::channel(false);
        hub.register(7, Options::default(), push_tx, disconnect_tx);

        hub.track_read(7, 0, b"a");
        hub.track_read(7, 0, b"b");
        assert_eq!(hub.table_entries(), 1);
        let eviction = push_rx.try_recv().unwrap();
        assert_eq!(eviction.keys, vec![Bytes::from_static(b"a")]);

        hub.invalidate(0, &[Bytes::from_static(b"b")]);
        hub.track_read(7, 0, b"c");
        hub.invalidate(0, &[Bytes::from_static(b"c")]);
        assert!(*disconnect_rx.borrow());
        assert_eq!(hub.disconnects_total(), 1);
    }
}
