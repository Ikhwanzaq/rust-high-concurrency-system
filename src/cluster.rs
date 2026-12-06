use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::hash::{BuildHasher, RandomState};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

pub const SLOT_COUNT: usize = 16_384;

const fn crc16_table() -> [u16; 256] {
    let mut table = [0; 256];
    let mut index = 0;
    while index < table.len() {
        let mut crc = (index as u16) << 8;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
            bit += 1;
        }
        table[index] = crc;
        index += 1;
    }
    table
}

const CRC16_TABLE: [u16; 256] = crc16_table();

pub fn key_slot(key: &[u8]) -> u16 {
    let mut crc = 0u16;
    for byte in hash_tag(key) {
        let index = ((crc >> 8) as u8 ^ *byte) as usize;
        crc = (crc << 8) ^ CRC16_TABLE[index];
    }
    crc & (SLOT_COUNT as u16 - 1)
}

fn hash_tag(key: &[u8]) -> &[u8] {
    let Some(open) = key.iter().position(|byte| *byte == b'{') else {
        return key;
    };
    let rest = &key[open + 1..];
    let Some(close) = rest.iter().position(|byte| *byte == b'}') else {
        return key;
    };
    if close == 0 {
        key
    } else {
        &rest[..close]
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ClusterNode {
    pub id: String,
    pub host: String,
    pub port: u16,
}

#[derive(Default)]
pub struct ClusterViewCache {
    generation: u64,
    view: Option<Arc<ClusterView>>,
}

pub struct ClusterView {
    my_index: usize,
    nodes: Vec<ClusterNode>,
    node_indices: HashMap<String, usize>,
    owners: Vec<Option<usize>>,
    migrating: HashMap<u16, usize>,
    importing: HashMap<u16, usize>,
}

impl ClusterView {
    fn from_state(state: &PersistentState) -> Self {
        let nodes = state.nodes.clone();
        let node_indices = nodes
            .iter()
            .enumerate()
            .map(|(index, node)| (node.id.clone(), index))
            .collect::<HashMap<_, _>>();
        let owners = state
            .owners
            .iter()
            .map(|owner| owner.as_ref().and_then(|id| node_indices.get(id).copied()))
            .collect();
        let migrating = state
            .migrating
            .iter()
            .filter_map(|(&slot, id)| node_indices.get(id).map(|&index| (slot, index)))
            .collect();
        let importing = state
            .importing
            .iter()
            .filter_map(|(&slot, id)| node_indices.get(id).map(|&index| (slot, index)))
            .collect();
        let my_index = node_indices[&state.my_id];
        Self {
            my_index,
            nodes,
            node_indices,
            owners,
            migrating,
            importing,
        }
    }

    pub fn my_id(&self) -> &str {
        &self.nodes[self.my_index].id
    }

    pub fn owner(&self, slot: u16) -> Option<&ClusterNode> {
        self.owners[slot as usize].map(|index| &self.nodes[index])
    }

    pub fn node(&self, id: &str) -> Option<&ClusterNode> {
        self.node_indices.get(id).map(|&index| &self.nodes[index])
    }

    pub fn importing(&self, slot: u16) -> bool {
        self.importing.contains_key(&slot)
    }

    pub fn migrating_to(&self, slot: u16) -> Option<&ClusterNode> {
        self.migrating.get(&slot).map(|&index| &self.nodes[index])
    }
}

impl ClusterNode {
    pub fn addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SlotRange {
    pub start: u16,
    pub end: u16,
    pub node_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ConfigPayload {
    pub nodes: Vec<ClusterNode>,
    pub slots: Vec<SlotRange>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct PersistentState {
    my_id: String,
    config_epoch: u64,
    nodes: Vec<ClusterNode>,
    owners: Vec<Option<String>>,
    #[serde(default)]
    migrating: HashMap<u16, String>,
    #[serde(default)]
    importing: HashMap<u16, String>,
}

pub struct ClusterState {
    path: PathBuf,
    state: RwLock<PersistentState>,
    view: RwLock<Arc<ClusterView>>,
    generation: AtomicU64,
    revision: watch::Sender<u64>,
}

impl ClusterState {
    pub fn open(dir: &Path, host: String, port: u16) -> io::Result<Arc<Self>> {
        fs::create_dir_all(dir)?;
        let path = dir.join("nodes.json");
        let state = if path.exists() {
            let state: PersistentState =
                serde_json::from_slice(&fs::read(&path)?).map_err(io::Error::other)?;
            validate_state(&state).map_err(io::Error::other)?;
            state
        } else {
            let my_id = generate_id();
            let state = PersistentState {
                my_id: my_id.clone(),
                config_epoch: 0,
                nodes: vec![ClusterNode {
                    id: my_id,
                    host,
                    port,
                }],
                owners: vec![None; SLOT_COUNT],
                migrating: HashMap::new(),
                importing: HashMap::new(),
            };
            persist(&path, &state)?;
            state
        };
        let revision = watch::channel(0).0;
        let view = Arc::new(ClusterView::from_state(&state));
        Ok(Arc::new(Self {
            path,
            state: RwLock::new(state),
            view: RwLock::new(view),
            generation: AtomicU64::new(0),
            revision,
        }))
    }

    pub fn view_for<'a>(&self, cache: &'a mut ClusterViewCache) -> &'a ClusterView {
        let generation = self.generation.load(Ordering::Acquire);
        if cache.generation != generation || cache.view.is_none() {
            cache.view = Some(self.view.read().clone());
            cache.generation = generation;
        }
        cache
            .view
            .as_deref()
            .expect("cluster view cache initialized")
    }

    pub fn my_id(&self) -> String {
        self.state.read().my_id.clone()
    }

    pub fn epoch(&self) -> u64 {
        self.state.read().config_epoch
    }

    pub fn nodes(&self) -> Vec<ClusterNode> {
        self.state.read().nodes.clone()
    }

    pub fn node(&self, id: &str) -> Option<ClusterNode> {
        self.state.read().nodes.iter().find(|n| n.id == id).cloned()
    }

    pub fn owner_id(&self, slot: u16) -> Option<String> {
        self.state.read().owners[slot as usize].clone()
    }

    pub fn owner(&self, slot: u16) -> Option<ClusterNode> {
        let state = self.state.read();
        let id = state.owners[slot as usize].as_ref()?;
        state.nodes.iter().find(|node| &node.id == id).cloned()
    }

    pub fn migrating_to(&self, slot: u16) -> Option<String> {
        self.state.read().migrating.get(&slot).cloned()
    }

    pub fn importing_from(&self, slot: u16) -> Option<String> {
        self.state.read().importing.get(&slot).cloned()
    }

    pub fn all_slots_assigned(&self) -> bool {
        self.state.read().owners.iter().all(Option::is_some)
    }

    pub fn assigned_count(&self) -> usize {
        self.state
            .read()
            .owners
            .iter()
            .filter(|owner| owner.is_some())
            .count()
    }

    pub fn cluster_size(&self) -> usize {
        self.state
            .read()
            .owners
            .iter()
            .flatten()
            .collect::<HashSet<_>>()
            .len()
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.revision.subscribe()
    }

    pub fn set_config(&self, epoch: u64, json: &[u8]) -> Result<(), String> {
        let payload: ConfigPayload =
            serde_json::from_slice(json).map_err(|_| "ERR invalid cluster config".to_string())?;
        self.update(|next| {
            if epoch <= next.config_epoch {
                return Err("ERR stale config epoch".into());
            }
            if payload.nodes.is_empty() {
                return Err("ERR cluster config has no nodes".into());
            }
            let mut ids = HashMap::new();
            for (index, node) in payload.nodes.iter().enumerate() {
                if !valid_id(&node.id) || node.host.is_empty() || node.port == 0 {
                    return Err("ERR invalid cluster node".into());
                }
                if ids.insert(node.id.as_str(), index).is_some() {
                    return Err("ERR duplicate cluster node".into());
                }
            }
            if !ids.contains_key(next.my_id.as_str()) {
                return Err("ERR cluster config omits this node".into());
            }
            let mut owners = vec![None; SLOT_COUNT];
            for range in &payload.slots {
                if range.start > range.end || usize::from(range.end) >= SLOT_COUNT {
                    return Err("ERR invalid slot range".into());
                }
                if !ids.contains_key(range.node_id.as_str()) {
                    return Err("ERR slot owner is not in node list".into());
                }
                for owner in owners
                    .iter_mut()
                    .take(usize::from(range.end) + 1)
                    .skip(usize::from(range.start))
                {
                    if owner.replace(range.node_id.clone()).is_some() {
                        return Err("ERR duplicate slot assignment".into());
                    }
                }
            }
            next.nodes = payload.nodes;
            next.owners = owners;
            next.config_epoch = epoch;
            next.migrating.clear();
            next.importing.clear();
            Ok(())
        })
    }

    pub fn set_slot(&self, slot: u16, action: &str, node_id: Option<&str>) -> Result<(), String> {
        self.set_slots(&[slot], action, node_id)
    }

    pub fn set_slots(
        &self,
        slots: &[u16],
        action: &str,
        node_id: Option<&str>,
    ) -> Result<(), String> {
        if slots.is_empty() {
            return Err("ERR no slots specified".into());
        }
        let mut unique = HashSet::with_capacity(slots.len());
        for &slot in slots {
            if usize::from(slot) >= SLOT_COUNT {
                return Err("ERR invalid or out of range slot".into());
            }
            if !unique.insert(slot) {
                return Err("ERR duplicate slot".into());
            }
        }
        self.update(|next| {
            for &slot in slots {
                match action {
                    "MIGRATING" => {
                        let id = node_id.ok_or("ERR missing migration target")?;
                        if !next.nodes.iter().any(|node| node.id == id) {
                            return Err("ERR I don't know about the target node".into());
                        }
                        next.migrating.insert(slot, id.to_string());
                    }
                    "IMPORTING" => {
                        let id = node_id.ok_or("ERR missing import source")?;
                        if !next.nodes.iter().any(|node| node.id == id) {
                            return Err("ERR I don't know about the source node".into());
                        }
                        next.importing.insert(slot, id.to_string());
                    }
                    "NODE" => {
                        let id = node_id.ok_or("ERR missing slot owner")?;
                        if !next.nodes.iter().any(|node| node.id == id) {
                            return Err("ERR I don't know about the node".into());
                        }
                        next.owners[slot as usize] = Some(id.to_string());
                        next.config_epoch = next.config_epoch.saturating_add(1);
                        next.migrating.remove(&slot);
                        next.importing.remove(&slot);
                    }
                    "STABLE" => {
                        next.migrating.remove(&slot);
                        next.importing.remove(&slot);
                    }
                    _ => return Err("ERR syntax error".into()),
                }
            }
            Ok(())
        })
    }

    pub fn nodes_text(&self) -> String {
        let state = self.state.read();
        let mut out = String::new();
        for node in &state.nodes {
            let flags = if node.id == state.my_id {
                "myself,master"
            } else {
                "master"
            };
            out.push_str(&format!(
                "{} {}:{}@{} {} - 0 0 {} connected",
                node.id,
                node.host,
                node.port,
                node.port.saturating_add(10_000),
                flags,
                state.config_epoch,
            ));
            let mut slot = 0usize;
            while slot < SLOT_COUNT {
                if state.owners[slot].as_deref() != Some(node.id.as_str()) {
                    slot += 1;
                    continue;
                }
                let start = slot;
                while slot + 1 < SLOT_COUNT
                    && state.owners[slot + 1].as_deref() == Some(node.id.as_str())
                {
                    slot += 1;
                }
                if start == slot {
                    out.push_str(&format!(" {start}"));
                } else {
                    out.push_str(&format!(" {start}-{slot}"));
                }
                slot += 1;
            }
            for (slot, target) in &state.migrating {
                if state.owners[*slot as usize].as_deref() == Some(node.id.as_str()) {
                    out.push_str(&format!(" [{slot}->-{target}]"));
                }
            }
            for (slot, source) in &state.importing {
                if node.id == state.my_id {
                    out.push_str(&format!(" [{slot}-<-{source}]"));
                }
            }
            out.push('\n');
        }
        out
    }

    pub fn slot_ranges(&self) -> Vec<(u16, u16, ClusterNode)> {
        let state = self.state.read();
        let mut ranges = Vec::new();
        let mut slot = 0usize;
        while slot < SLOT_COUNT {
            let Some(owner_id) = state.owners[slot].as_ref() else {
                slot += 1;
                continue;
            };
            let start = slot;
            while slot + 1 < SLOT_COUNT && state.owners[slot + 1].as_ref() == Some(owner_id) {
                slot += 1;
            }
            if let Some(node) = state.nodes.iter().find(|node| &node.id == owner_id) {
                ranges.push((start as u16, slot as u16, node.clone()));
            }
            slot += 1;
        }
        ranges
    }

    fn update(
        &self,
        update: impl FnOnce(&mut PersistentState) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut state = self.state.write();
        let mut next = state.clone();
        update(&mut next)?;
        validate_state(&next).map_err(|_| "ERR invalid cluster state".to_string())?;
        persist(&self.path, &next)
            .map_err(|_| "ERR could not persist cluster config".to_string())?;
        let view = Arc::new(ClusterView::from_state(&next));
        *state = next;
        *self.view.write() = view;
        self.generation.fetch_add(1, Ordering::Release);
        self.revision
            .send_modify(|revision| *revision = revision.wrapping_add(1));
        Ok(())
    }
}

fn validate_state(state: &PersistentState) -> Result<(), &'static str> {
    if !valid_id(&state.my_id) || state.owners.len() != SLOT_COUNT {
        return Err("invalid cluster state");
    }
    if !state.nodes.iter().any(|node| node.id == state.my_id) {
        return Err("local node is missing from cluster state");
    }
    if state
        .nodes
        .iter()
        .any(|node| !valid_id(&node.id) || node.port == 0)
    {
        return Err("invalid cluster node");
    }
    if state
        .owners
        .iter()
        .flatten()
        .any(|id| !state.nodes.iter().any(|n| &n.id == id))
    {
        return Err("unknown slot owner");
    }
    Ok(())
}

fn persist(path: &Path, state: &PersistentState) -> io::Result<()> {
    let tmp = path.with_extension("json.tmp");
    let bytes = serde_json::to_vec(state).map_err(io::Error::other)?;
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&tmp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp, path)?;
    File::open(path.parent().unwrap_or_else(|| Path::new(".")))?.sync_all()
}

fn valid_id(id: &str) -> bool {
    id.len() == 40 && id.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn generate_id() -> String {
    let random = RandomState::new();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    format!(
        "{:016x}{:016x}{:08x}",
        random.hash_one(now),
        random.hash_one(std::process::id()),
        random.hash_one(now as u64) as u32
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc16_matches_redis_hash_tag_examples() {
        assert_eq!(key_slot(b"{user1000}.following"), 3443);
        assert_eq!(key_slot(b"foo{bar}zap"), 5061);
        assert_eq!(key_slot(b"{bar}"), 5061);
        assert_eq!(key_slot(b"foo{}{bar}"), 8363);
        assert_eq!(key_slot(b"{}"), 15257);
    }

    #[test]
    fn empty_or_unclosed_hash_tags_use_the_whole_key() {
        assert_eq!(hash_tag(b"foo{}{bar}"), b"foo{}{bar}");
        assert_eq!(hash_tag(b"foo{bar"), b"foo{bar");
        assert_eq!(hash_tag(b"foo{bar}baz"), b"bar");
    }

    #[test]
    fn config_epoch_and_identity_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let cluster = ClusterState::open(dir.path(), "127.0.0.1".into(), 6379).unwrap();
        let id = cluster.my_id();
        let payload = ConfigPayload {
            nodes: vec![ClusterNode {
                id: id.clone(),
                host: "127.0.0.1".into(),
                port: 6379,
            }],
            slots: vec![SlotRange {
                start: 0,
                end: (SLOT_COUNT - 1) as u16,
                node_id: id.clone(),
            }],
        };
        cluster
            .set_config(1, &serde_json::to_vec(&payload).unwrap())
            .unwrap();
        assert_eq!(
            cluster.set_config(1, &serde_json::to_vec(&payload).unwrap()),
            Err("ERR stale config epoch".into())
        );
        cluster.set_slot(3443, "MIGRATING", Some(&id)).unwrap();
        assert_eq!(cluster.migrating_to(3443).as_deref(), Some(id.as_str()));
        drop(cluster);
        let restored = ClusterState::open(dir.path(), "127.0.0.1".into(), 6379).unwrap();
        assert_eq!(restored.my_id(), id);
        assert_eq!(restored.epoch(), 1);
        assert!(restored.all_slots_assigned());
        assert_eq!(restored.migrating_to(3443).as_deref(), Some(id.as_str()));
        restored.set_slot(3443, "NODE", Some(&id)).unwrap();
        assert_eq!(restored.epoch(), 2);
        assert_eq!(restored.migrating_to(3443), None);
    }

    #[test]
    fn batched_slot_updates_persist_and_advance_each_node_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let cluster = ClusterState::open(dir.path(), "127.0.0.1".into(), 6379).unwrap();
        let id = cluster.my_id();
        let target_id = "a".repeat(40);
        let payload = ConfigPayload {
            nodes: vec![
                ClusterNode {
                    id: id.clone(),
                    host: "127.0.0.1".into(),
                    port: 6379,
                },
                ClusterNode {
                    id: target_id.clone(),
                    host: "127.0.0.1".into(),
                    port: 6380,
                },
            ],
            slots: vec![SlotRange {
                start: 0,
                end: (SLOT_COUNT - 1) as u16,
                node_id: id,
            }],
        };
        cluster
            .set_config(1, &serde_json::to_vec(&payload).unwrap())
            .unwrap();

        cluster
            .set_slots(&[3443, 3444], "MIGRATING", Some(&target_id))
            .unwrap();
        assert_eq!(
            cluster.migrating_to(3443).as_deref(),
            Some(target_id.as_str())
        );
        assert_eq!(
            cluster.migrating_to(3444).as_deref(),
            Some(target_id.as_str())
        );
        assert_eq!(
            cluster.set_slots(&[3443, 3443], "NODE", Some(&target_id)),
            Err("ERR duplicate slot".into())
        );

        cluster
            .set_slots(&[3443, 3444], "NODE", Some(&target_id))
            .unwrap();
        assert_eq!(cluster.epoch(), 3);
        assert_eq!(cluster.owner_id(3443).as_deref(), Some(target_id.as_str()));
        assert_eq!(cluster.owner_id(3444).as_deref(), Some(target_id.as_str()));
        assert_eq!(cluster.migrating_to(3443), None);
        assert_eq!(cluster.migrating_to(3444), None);
    }
}
