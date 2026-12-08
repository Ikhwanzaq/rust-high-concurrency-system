//! Durability: append-only file (AOF), snapshots, and recovery.
//!
//! The data directory holds *generations*:
//!
//! ```text
//! snapshot.<g>.kvs      every key at some point after appendonly.<g>.aof began
//! appendonly.<g>.aof    journal records, in order
//! ```
//!
//! **Recovery** loads the newest snapshot `g` (none: start empty) and replays
//! every `appendonly.<n>.aof` with `n >= g` in ascending order. Generation `g`
//! is filtered by the snapshot's per-shard byte watermarks; later generations
//! replay unfiltered.
//!
//! **Rewrite** (`BGREWRITEAOF`, `BGSAVE`, or automatic) keeps the AOF bounded:
//!
//! 1. the writer thread fsyncs `appendonly.<g>.aof` and switches to
//!    `appendonly.<g+1>.aof` at a record boundary;
//! 2. the store is copied shard by shard into `snapshot.<g+1>.kvs.tmp`, which
//!    is fsynced and renamed into place;
//! 3. files of generations `< g+1` are deleted.
//!
//! A crash between any two steps leaves a directory the recovery rule reads
//! correctly: before the rename it uses snapshot `g` and replays both AOFs,
//! after it uses snapshot `g+1` and one AOF.
//!
//! **AOF writer.** One thread takes whatever the journal buffered, writes it
//! with one `write`, and fsyncs according to [`Fsync`] (`everysec` fsyncs on a
//! second thread, so a slow fsync does not hold up the next `write`). Under
//! `always` a
//! connection holds its replies until the fsync that covers its batch, so one
//! fsync commits every batch that arrived while the previous one ran (group
//! commit). Under the other policies it holds them until the `write`, so an
//! acknowledged write survives a crash of the process under every policy and
//! the policy only decides what a crash of the machine can lose. Either way
//! the journal buffer holds at most the batches that are waiting for it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use tokio::sync::{watch, Notify};
use tracing::{error, info, warn};

use crate::journal::{clock, Effect, Journal};
use crate::resp::{self, Limits};
use crate::store::{Store, Value};
use crate::stream::{Consumer, Group, Pending, Stream, StreamId};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum Fsync {
    /// fsync before replying; an acknowledged write survives power loss.
    Always,
    /// fsync once per second; up to about a second of writes can be lost.
    #[default]
    Everysec,
    /// Leave flushing to the kernel.
    No,
}

impl Fsync {
    pub fn as_str(self) -> &'static str {
        match self {
            Fsync::Always => "always",
            Fsync::Everysec => "everysec",
            Fsync::No => "no",
        }
    }
}

#[derive(Debug, Clone)]
pub struct PersistConfig {
    pub dir: PathBuf,
    /// Write the AOF. Without it only snapshots are taken.
    pub appendonly: bool,
    pub fsync: Fsync,
    /// Rewrite once the AOF is at least this large and at least as large as
    /// the snapshot it extends.
    pub rewrite_min_size: u64,
    /// Snapshot period when `appendonly` is off.
    pub snapshot_interval: Option<Duration>,
}

impl PersistConfig {
    pub fn new(dir: impl Into<PathBuf>) -> PersistConfig {
        PersistConfig {
            dir: dir.into(),
            appendonly: true,
            fsync: Fsync::default(),
            rewrite_min_size: 64 << 20,
            snapshot_interval: None,
        }
    }
}

/// Gauges and counters exported through [`crate::metrics::Metrics`].
#[derive(Default)]
pub struct PersistStats {
    pub enabled: AtomicU64,
    pub aof_size: AtomicU64,
    pub aof_fsyncs: AtomicU64,
    pub aof_write_errors: AtomicU64,
    pub snapshot_size: AtomicU64,
    pub rewrites: AtomicU64,
    pub rewrite_failures: AtomicU64,
    pub last_save_unix: AtomicU64,
    pub loaded_keys: AtomicU64,
    pub replayed_records: AtomicU64,
    pub truncated_bytes: AtomicU64,
}

fn snapshot_path(dir: &Path, gen: u64) -> PathBuf {
    dir.join(format!("snapshot.{gen}.kvs"))
}

fn aof_path(dir: &Path, gen: u64) -> PathBuf {
    dir.join(format!("appendonly.{gen}.aof"))
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

fn bad(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

/// Generations present in `dir`, ascending: `(snapshots, aofs)`. Removes
/// temporary files left by an interrupted rewrite.
fn scan(dir: &Path) -> io::Result<(Vec<u64>, Vec<u64>)> {
    let (mut snaps, mut aofs) = (Vec::new(), Vec::new());
    for e in fs::read_dir(dir)? {
        let e = e?;
        let name = e.file_name();
        let Some(name) = name.to_str() else { continue };
        if name.ends_with(".tmp") {
            fs::remove_file(e.path())?;
            continue;
        }
        let gen = |prefix: &str, suffix: &str| {
            name.strip_prefix(prefix)?
                .strip_suffix(suffix)?
                .parse::<u64>()
                .ok()
        };
        if let Some(g) = gen("snapshot.", ".kvs") {
            snaps.push(g);
        } else if let Some(g) = gen("appendonly.", ".aof") {
            aofs.push(g);
        }
    }
    snaps.sort_unstable();
    aofs.sort_unstable();
    Ok((snaps, aofs))
}

const MAGIC_V1: &[u8; 8] = b"KVDSNAP1";
const MAGIC_V2: &[u8; 8] = b"KVDSNAP2";
const MAGIC_V3: &[u8; 8] = b"KVDSNAP3";
const MAGIC_V4: &[u8; 8] = b"KVDSNAP4";
const MAGIC_V5: &[u8; 8] = b"KVDSNAP5";
const MAGIC: &[u8; 8] = b"KVDSNAP6";
const END: u32 = u32::MAX;

struct SnapshotOut {
    w: BufWriter<File>,
    bytes: u64,
}

impl SnapshotOut {
    fn put(&mut self, b: &[u8]) -> io::Result<()> {
        self.bytes += b.len() as u64;
        self.w.write_all(b)
    }
}

/// Snapshot layout: magic, then per key `klen:u32 vlen/count:u32
/// deadline_ms:u64 tag:u8 key payload` (little endian, deadline 0 = none).
/// Tag 0 has a string payload; tags 1 and 2 have `count` length-prefixed pairs
/// or elements. Type 3 stores sorted-set members with a length-prefixed member
/// and little-endian score bits.
/// The footer is `u32::MAX count:u64 crc32:u32`.
fn write_snapshot(path: &Path, store: &Store, journal: &Journal) -> io::Result<(u64, u64)> {
    write_snapshot_with_hook(path, store, journal, |_| {})
}

fn put_stream(out: &mut SnapshotOut, stream: &Stream) -> io::Result<()> {
    let put_count = |out: &mut SnapshotOut, count: usize| -> io::Result<()> {
        let count = u32::try_from(count)
            .map_err(|_| bad("stream collection too large for a snapshot".into()))?;
        out.put(&count.to_le_bytes())
    };
    let put_id = |out: &mut SnapshotOut, id: StreamId| -> io::Result<()> {
        out.put(&id.ms.to_le_bytes())?;
        out.put(&id.seq.to_le_bytes())
    };
    let put_bytes = |out: &mut SnapshotOut, bytes: &[u8]| -> io::Result<()> {
        let len = u32::try_from(bytes.len())
            .map_err(|_| bad("stream value too large for a snapshot".into()))?;
        out.put(&len.to_le_bytes())?;
        out.put(bytes)
    };

    put_id(out, stream.last_id)?;
    out.put(&stream.entries_added.to_le_bytes())?;
    put_id(out, stream.max_deleted_id)?;
    for (id, fields) in &stream.entries {
        put_id(out, *id)?;
        put_count(out, fields.len())?;
        for (field, value) in fields.iter() {
            put_bytes(out, field)?;
            put_bytes(out, value)?;
        }
    }
    put_count(out, stream.groups.len())?;
    for (name, group) in &stream.groups {
        put_bytes(out, name)?;
        put_id(out, group.last_delivered)?;
        match group.entries_read {
            Some(entries_read) => {
                out.put(&[1])?;
                out.put(&entries_read.to_le_bytes())?;
            }
            None => out.put(&[0])?,
        }
        put_count(out, group.pel.len())?;
        for (id, pending) in &group.pel {
            put_id(out, *id)?;
            put_bytes(out, &pending.consumer)?;
            out.put(&pending.delivery_ms.to_le_bytes())?;
            out.put(&pending.count.to_le_bytes())?;
        }
        put_count(out, group.consumers.len())?;
        for (consumer_name, consumer) in &group.consumers {
            put_bytes(out, consumer_name)?;
            out.put(&consumer.seen_ms.to_le_bytes())?;
            out.put(&consumer.active_ms.to_le_bytes())?;
            put_count(out, consumer.pel.len())?;
            for id in &consumer.pel {
                put_id(out, *id)?;
            }
        }
    }
    Ok(())
}

fn write_snapshot_with_hook(
    path: &Path,
    store: &Store,
    journal: &Journal,
    mut before_shard: impl FnMut(usize),
) -> io::Result<(u64, u64)> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(path)?;
    let mut out = SnapshotOut {
        w: BufWriter::with_capacity(1 << 20, file),
        bytes: 0,
    };
    out.put(MAGIC)?;
    let shard_count = u32::try_from(store.shard_count())
        .map_err(|_| bad("too many shards for a snapshot".into()))?;
    out.put(&shard_count.to_le_bytes())?;
    let marks_offset = out.bytes;
    let zero = 0u64.to_le_bytes();
    for _ in 0..shard_count {
        out.put(&zero)?;
    }
    let mut marks = Vec::with_capacity(shard_count as usize);
    let mut count = 0u64;
    for i in 0..store.shard_count() {
        before_shard(i);
        let (entries, mark) = store.dump_shard_with_marker(i, || journal.position());
        marks.push(mark);
        for (k, value, exp) in entries {
            let len = |b: &[u8]| {
                u32::try_from(b.len())
                    .ok()
                    .filter(|&n| n != END)
                    .ok_or_else(|| bad("key or value too large for a snapshot".into()))
            };
            let mut head = [0u8; 17];
            head[..4].copy_from_slice(&len(&k)?.to_le_bytes());
            head[8..16].copy_from_slice(&exp.unwrap_or(0).to_le_bytes());
            match &value {
                Value::Str(val) => {
                    head[4..8].copy_from_slice(&len(val)?.to_le_bytes());
                    head[16] = 0;
                }
                Value::Hash(fields) => {
                    let count = u32::try_from(fields.len())
                        .map_err(|_| bad("too many hash fields for a snapshot".into()))?;
                    head[4..8].copy_from_slice(&count.to_le_bytes());
                    head[16] = 1;
                }
                Value::Set(members) => {
                    let count = u32::try_from(members.len())
                        .map_err(|_| bad("too many set members for a snapshot".into()))?;
                    head[4..8].copy_from_slice(&count.to_le_bytes());
                    head[16] = 5;
                }
                Value::List(elements) => {
                    let count = u32::try_from(elements.len())
                        .map_err(|_| bad("too many list elements for a snapshot".into()))?;
                    head[4..8].copy_from_slice(&count.to_le_bytes());
                    head[16] = 2;
                }
                Value::ZSet(zset) => {
                    let count = u32::try_from(zset.len())
                        .map_err(|_| bad("too many sorted-set members for a snapshot".into()))?;
                    head[4..8].copy_from_slice(&count.to_le_bytes());
                    head[16] = 3;
                }
                Value::Stream(stream) => {
                    let count = u32::try_from(stream.entries.len())
                        .map_err(|_| bad("too many stream entries for a snapshot".into()))?;
                    head[4..8].copy_from_slice(&count.to_le_bytes());
                    head[16] = 4;
                }
            }
            out.put(&head)?;
            out.put(&k)?;
            match value {
                Value::Str(val) => out.put(&val)?,
                Value::Hash(fields) => {
                    for (field, val) in fields {
                        out.put(&len(&field)?.to_le_bytes())?;
                        out.put(&len(&val)?.to_le_bytes())?;
                        out.put(&field)?;
                        out.put(&val)?;
                    }
                }
                Value::Set(members) => {
                    let mut members = members.into_iter().collect::<Vec<_>>();
                    members.sort_unstable();
                    for member in members {
                        out.put(&len(&member)?.to_le_bytes())?;
                        out.put(&member)?;
                    }
                }
                Value::List(elements) => {
                    for element in elements {
                        out.put(&len(&element)?.to_le_bytes())?;
                        out.put(&element)?;
                    }
                }
                Value::ZSet(zset) => {
                    for (member, score) in zset.ordered() {
                        out.put(&len(&member)?.to_le_bytes())?;
                        out.put(&score.to_bits().to_le_bytes())?;
                        out.put(&member)?;
                    }
                }
                Value::Stream(stream) => {
                    put_stream(&mut out, &stream)?;
                }
            }
            count += 1;
        }
    }
    out.put(&END.to_le_bytes())?;
    out.put(&count.to_le_bytes())?;
    let mut f = out.w.into_inner().map_err(|e| e.into_error())?;
    f.seek(SeekFrom::Start(marks_offset))?;
    for mark in marks {
        f.write_all(&mark.to_le_bytes())?;
    }
    f.seek(SeekFrom::Start(0))?;
    let mut crc = crc32fast::Hasher::new();
    let mut remaining = out.bytes;
    let mut chunk = [0u8; 64 << 10];
    while remaining > 0 {
        let n = usize::try_from(remaining.min(chunk.len() as u64)).expect("bounded chunk");
        f.read_exact(&mut chunk[..n])?;
        crc.update(&chunk[..n]);
        remaining -= n as u64;
    }
    f.seek(SeekFrom::Start(out.bytes))?;
    f.write_all(&crc.finalize().to_le_bytes())?;
    f.sync_all()?;
    Ok((count, out.bytes + 4))
}

#[derive(Debug)]
struct SnapshotInfo {
    keys: u64,
    shard_count: usize,
    marks: Vec<u64>,
}

fn load_snapshot(path: &Path, store: &Store) -> io::Result<SnapshotInfo> {
    let corrupt = |what: &str| bad(format!("{}: {what}", path.display()));
    let mut r = BufReader::with_capacity(1 << 20, File::open(path)?);
    let mut crc = crc32fast::Hasher::new();
    let mut take = |r: &mut BufReader<File>, n: usize| -> io::Result<Vec<u8>> {
        let mut b = vec![0u8; n];
        r.read_exact(&mut b)
            .map_err(|_| corrupt("truncated snapshot"))?;
        crc.update(&b);
        Ok(b)
    };
    let magic = take(&mut r, 8)?;
    let v1 = magic == MAGIC_V1;
    let v2 = magic == MAGIC_V2;
    let v3 = magic == MAGIC_V3;
    let v6 = magic == MAGIC;
    let v5 = magic == MAGIC_V5 || v6;
    let v4 = magic == MAGIC_V4 || v5;
    if !v1 && !v2 && !v3 && !v4 {
        return Err(corrupt("not a kvd snapshot"));
    }
    let limit = r.get_ref().metadata()?.len();
    let (shard_count, marks) = if v3 || v4 {
        let n = u32::from_le_bytes(take(&mut r, 4)?.try_into().expect("4 bytes")) as usize;
        if n == 0 || !n.is_power_of_two() || n as u64 > limit / 8 {
            return Err(corrupt("invalid snapshot shard count"));
        }
        let mut marks = Vec::with_capacity(n);
        for _ in 0..n {
            marks.push(u64::from_le_bytes(
                take(&mut r, 8)?.try_into().expect("8 bytes"),
            ));
        }
        (n, marks)
    } else {
        let n = store.shard_count();
        (n, vec![0; n])
    };
    let mut count = 0u64;
    loop {
        let klen = u32::from_le_bytes(take(&mut r, 4)?.try_into().expect("4 bytes"));
        if klen == END {
            break;
        }
        let rest = take(&mut r, if v1 { 12 } else { 13 })?;
        let vlen = u32::from_le_bytes(rest[..4].try_into().expect("4 bytes"));
        let exp = u64::from_le_bytes(rest[4..12].try_into().expect("8 bytes"));
        let tag = if v1 { 0 } else { rest[12] };
        if u64::from(klen) + u64::from(vlen) > limit {
            return Err(corrupt("entry longer than the file"));
        }
        let key = take(&mut r, klen as usize)?;
        let value = match tag {
            0 => Value::Str(take(&mut r, vlen as usize)?.into()),
            1 => {
                if u64::from(vlen) > limit / 8 {
                    return Err(corrupt("hash field count exceeds the file size"));
                }
                let mut fields = HashMap::with_capacity(vlen as usize);
                for _ in 0..vlen {
                    let lengths = take(&mut r, 8)?;
                    let flen =
                        u32::from_le_bytes(lengths[..4].try_into().expect("4 bytes")) as usize;
                    let value_len =
                        u32::from_le_bytes(lengths[4..].try_into().expect("4 bytes")) as usize;
                    if (flen + value_len) as u64 > limit {
                        return Err(corrupt("hash field longer than the file"));
                    }
                    let field = take(&mut r, flen)?.into();
                    let val = take(&mut r, value_len)?.into();
                    fields.insert(field, val);
                }
                Value::Hash(fields)
            }
            5 if v6 => {
                if vlen == 0 || u64::from(vlen) > limit / 4 {
                    return Err(corrupt("invalid set member count"));
                }
                let mut members = HashSet::with_capacity(vlen as usize);
                for _ in 0..vlen {
                    let len =
                        u32::from_le_bytes(take(&mut r, 4)?.try_into().expect("4 bytes")) as usize;
                    if len as u64 > limit {
                        return Err(corrupt("set member longer than the file"));
                    }
                    let member = take(&mut r, len)?.into();
                    if !members.insert(member) {
                        return Err(corrupt("duplicate set member"));
                    }
                }
                Value::Set(members)
            }
            2 if v3 || v4 => {
                if u64::from(vlen) > limit / 4 {
                    return Err(corrupt("list element count exceeds the file size"));
                }
                let mut elements = VecDeque::with_capacity(vlen as usize);
                for _ in 0..vlen {
                    let len =
                        u32::from_le_bytes(take(&mut r, 4)?.try_into().expect("4 bytes")) as usize;
                    if len as u64 > limit {
                        return Err(corrupt("list element longer than the file"));
                    }
                    elements.push_back(take(&mut r, len)?.into());
                }
                Value::List(elements)
            }
            3 if v4 => {
                if u64::from(vlen) > limit / 12 {
                    return Err(corrupt("sorted-set member count exceeds the file size"));
                }
                let mut zset = crate::zset::ZSet::new();
                for _ in 0..vlen {
                    let lengths = take(&mut r, 12)?;
                    let member_len =
                        u32::from_le_bytes(lengths[..4].try_into().expect("4 bytes")) as usize;
                    let score = f64::from_bits(u64::from_le_bytes(
                        lengths[4..].try_into().expect("8 bytes"),
                    ));
                    if score.is_nan() || member_len as u64 > limit {
                        return Err(corrupt("invalid sorted-set member"));
                    }
                    let member = take(&mut r, member_len)?.into();
                    zset.insert(score, member);
                }
                Value::ZSet(zset)
            }
            4 if v5 => {
                macro_rules! read_id {
                    ($reader:expr) => {{
                        let bytes = take($reader, 16)?;
                        StreamId {
                            ms: u64::from_le_bytes(bytes[..8].try_into().expect("8 bytes")),
                            seq: u64::from_le_bytes(bytes[8..].try_into().expect("8 bytes")),
                        }
                    }};
                }
                macro_rules! read_count {
                    ($reader:expr) => {{
                        let count =
                            u32::from_le_bytes(take($reader, 4)?.try_into().expect("4 bytes"));
                        if u64::from(count) > limit / 4 {
                            return Err(corrupt("stream collection count exceeds the file size"));
                        }
                        count as usize
                    }};
                }
                macro_rules! read_bytes {
                    ($reader:expr) => {{
                        let len = u32::from_le_bytes(take($reader, 4)?.try_into().expect("4 bytes"))
                            as usize;
                        if len as u64 > limit {
                            return Err(corrupt("stream value longer than the file"));
                        }
                        Bytes::from(take($reader, len)?)
                    }};
                }
                let last_id = read_id!(&mut r);
                let entries_added =
                    u64::from_le_bytes(take(&mut r, 8)?.try_into().expect("8 bytes"));
                let max_deleted_id = read_id!(&mut r);
                let mut stream = Stream {
                    last_id,
                    entries_added,
                    max_deleted_id,
                    ..Stream::default()
                };
                for _ in 0..vlen {
                    let id = read_id!(&mut r);
                    let fields_len = read_count!(&mut r);
                    let mut fields = Vec::with_capacity(fields_len);
                    for _ in 0..fields_len {
                        fields.push((read_bytes!(&mut r), read_bytes!(&mut r)));
                    }
                    if stream
                        .entries
                        .insert(id, fields.into_boxed_slice())
                        .is_some()
                    {
                        return Err(corrupt("duplicate stream entry id"));
                    }
                }
                let groups_len = read_count!(&mut r);
                for _ in 0..groups_len {
                    let name = read_bytes!(&mut r);
                    let last_delivered = read_id!(&mut r);
                    let entries_read = match take(&mut r, 1)?[0] {
                        0 => None,
                        1 => Some(u64::from_le_bytes(
                            take(&mut r, 8)?.try_into().expect("8 bytes"),
                        )),
                        _ => return Err(corrupt("invalid stream group metadata")),
                    };
                    let pel_len = read_count!(&mut r);
                    let mut pel = std::collections::BTreeMap::new();
                    for _ in 0..pel_len {
                        let id = read_id!(&mut r);
                        let consumer = read_bytes!(&mut r);
                        let delivery_ms =
                            u64::from_le_bytes(take(&mut r, 8)?.try_into().expect("8 bytes"));
                        let delivery_count =
                            u64::from_le_bytes(take(&mut r, 8)?.try_into().expect("8 bytes"));
                        if pel
                            .insert(
                                id,
                                Pending {
                                    consumer,
                                    delivery_ms,
                                    count: delivery_count,
                                },
                            )
                            .is_some()
                        {
                            return Err(corrupt("duplicate stream pending id"));
                        }
                    }
                    let consumers_len = read_count!(&mut r);
                    let mut consumers = std::collections::BTreeMap::new();
                    for _ in 0..consumers_len {
                        let consumer_name = read_bytes!(&mut r);
                        let seen_ms =
                            u64::from_le_bytes(take(&mut r, 8)?.try_into().expect("8 bytes"));
                        let active_ms =
                            u64::from_le_bytes(take(&mut r, 8)?.try_into().expect("8 bytes"));
                        let consumer_pel_len = read_count!(&mut r);
                        let mut consumer_pel = std::collections::BTreeSet::new();
                        for _ in 0..consumer_pel_len {
                            if !consumer_pel.insert(read_id!(&mut r)) {
                                return Err(corrupt("duplicate consumer pending id"));
                            }
                        }
                        if consumers
                            .insert(
                                consumer_name,
                                Consumer {
                                    seen_ms,
                                    active_ms,
                                    pel: consumer_pel,
                                },
                            )
                            .is_some()
                        {
                            return Err(corrupt("duplicate stream consumer"));
                        }
                    }
                    if stream
                        .groups
                        .insert(
                            name,
                            Group {
                                last_delivered,
                                entries_read,
                                pel,
                                consumers,
                            },
                        )
                        .is_some()
                    {
                        return Err(corrupt("duplicate stream group"));
                    }
                }
                if !stream.pel_is_partitioned()
                    || stream.entries.keys().any(|id| *id > stream.last_id)
                    || stream.entries_added < stream.entries.len() as u64
                {
                    return Err(corrupt("invalid stream state"));
                }
                Value::Stream(Box::new(stream))
            }
            _ => return Err(corrupt("unknown snapshot value type")),
        };
        store.load_value(key.into(), value, (exp != 0).then_some(exp));
        count += 1;
    }
    let want = u64::from_le_bytes(take(&mut r, 8)?.try_into().expect("8 bytes"));
    let sum = crc.finalize();
    let mut tail = Vec::new();
    r.read_to_end(&mut tail)?;
    if tail != sum.to_le_bytes() || want != count {
        return Err(corrupt("checksum mismatch"));
    }
    Ok(SnapshotInfo {
        keys: count,
        shard_count,
        marks,
    })
}

/// Replays one AOF. An incomplete record at the end of the newest file is what
/// a crash mid-`write` leaves behind: it is cut off (`last`). Anything else
/// that does not decode is corruption and fails the start.
fn replay_aof(
    path: &Path,
    store: &Store,
    last: bool,
    filter: Option<&SnapshotInfo>,
) -> io::Result<(u64, u64)> {
    let mut f = OpenOptions::new().read(true).write(true).open(path)?;
    let lim = Limits {
        max_bulk: usize::MAX >> 1,
        max_args: usize::MAX >> 1,
        max_inline: 0,
    };
    let mut buf = BytesMut::new();
    let mut chunk = vec![0u8; 1 << 20];
    let (mut good, mut records) = (0u64, 0u64);
    let corrupt = |at: u64, what: String| bad(format!("{} at byte {at}: {what}", path.display()));
    loop {
        let n = f.read(&mut chunk)?;
        buf.extend_from_slice(&chunk[..n]);
        loop {
            let before = buf.len();
            match resp::parse_command(&mut buf, &lim) {
                Ok(Some(args)) => {
                    if !args.is_empty() {
                        let e = Effect::parse(&args)
                            .ok_or_else(|| corrupt(good, "not a journal record".into()))?;
                        let e = if let Some(meta) = filter {
                            store.filter_effect_by_watermark(e, good, meta.shard_count, &meta.marks)
                        } else {
                            Some(e)
                        };
                        if let Some(e) = e {
                            store.apply(e);
                        }
                        records += 1;
                    }
                    good += (before - buf.len()) as u64;
                }
                Ok(None) => break,
                Err(e) => return Err(corrupt(good, e.to_string())),
            }
        }
        if n == 0 {
            break;
        }
    }
    let torn = buf.len() as u64;
    if torn > 0 {
        if !last {
            return Err(corrupt(good, "incomplete record in a closed AOF".into()));
        }
        warn!(path = %path.display(), bytes = torn, "AOF ends in an incomplete record, truncating");
        f.set_len(good)?;
        f.sync_all()?;
    }
    Ok((records, torn))
}

/// Loads `dir` into `store`. Returns the generation to continue with.
fn recover(dir: &Path, store: &Store, stats: &PersistStats) -> io::Result<u64> {
    let (snaps, aofs) = scan(dir)?;
    let base = snaps.last().copied();
    let snapshot = if let Some(g) = base {
        let snapshot = load_snapshot(&snapshot_path(dir, g), store)?;
        stats.loaded_keys.store(snapshot.keys, Relaxed);
        stats
            .snapshot_size
            .store(fs::metadata(snapshot_path(dir, g))?.len(), Relaxed);
        Some(snapshot)
    } else {
        None
    };
    let from = base.unwrap_or(0);
    let replay: Vec<u64> = aofs.iter().copied().filter(|&g| g >= from).collect();
    for (i, &g) in replay.iter().enumerate() {
        let filter = if Some(g) == base {
            snapshot.as_ref()
        } else {
            None
        };
        let (records, torn) = replay_aof(&aof_path(dir, g), store, i + 1 == replay.len(), filter)?;
        stats.replayed_records.fetch_add(records, Relaxed);
        stats.truncated_bytes.fetch_add(torn, Relaxed);
    }
    for &g in snaps.iter().filter(|&&g| g < from) {
        fs::remove_file(snapshot_path(dir, g))?;
    }
    for &g in aofs.iter().filter(|&&g| g < from) {
        fs::remove_file(aof_path(dir, g))?;
    }
    Ok(replay.last().copied().or(base).unwrap_or(1))
}

enum Ctl {
    /// Switch to this file; replies with the journal offset of the cut.
    Rotate(PathBuf, mpsc::Sender<io::Result<u64>>),
    Stop,
}

struct Marks {
    written: watch::Sender<u64>,
    durable: watch::Sender<u64>,
}

struct Writer {
    journal: Arc<Journal>,
    stats: Arc<PersistStats>,
    marks: Arc<Marks>,
    dir: PathBuf,
    file: Arc<File>,
    fsync: Fsync,
    dirty: bool,
    /// `everysec` only: the file and "written since the last fsync" flag
    /// shared with the fsync thread, and the handle that keeps it alive.
    bg: Option<(Arc<BgSync>, mpsc::Sender<()>)>,
}

struct BgSync {
    file: Mutex<Arc<File>>,
    dirty: AtomicBool,
}

/// A failed fsync cannot be retried: the kernel may have dropped the dirty
/// pages and would report success next time. Stop instead of acknowledging
/// writes that may not be on disk; recovery then reads what really is.
fn sync_or_abort(file: &File, stats: &PersistStats) {
    if let Err(e) = file.sync_data() {
        error!(error = %e, "AOF fsync failed, aborting");
        std::process::abort();
    }
    stats.aof_fsyncs.fetch_add(1, Relaxed);
}

/// The `everysec` fsync thread. Ends when the writer drops its sender.
fn bg_sync(bg: Arc<BgSync>, stats: Arc<PersistStats>, alive: mpsc::Receiver<()>) {
    while alive.recv_timeout(Duration::from_secs(1)) == Err(mpsc::RecvTimeoutError::Timeout) {
        if bg.dirty.swap(false, Relaxed) {
            let file = bg.file.lock().clone();
            sync_or_abort(&file, &stats);
        }
    }
}

impl Writer {
    /// Writes everything the journal has buffered. A failed `write` (disk
    /// full) is retried from where it stopped: nothing is skipped or written
    /// twice, and connections back up behind the lag limit meanwhile.
    fn write_batch(&mut self, buf: BytesMut, upto: u64) -> u64 {
        let mut done = 0;
        while done < buf.len() {
            match (&*self.file).write(&buf[done..]) {
                Ok(n) if n > 0 => done += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                r => {
                    self.stats.aof_write_errors.fetch_add(1, Relaxed);
                    error!(result = ?r, "AOF write failed, retrying");
                    thread::sleep(Duration::from_secs(1));
                }
            }
        }
        if !buf.is_empty() {
            self.dirty = true;
            if let Some((bg, _)) = &self.bg {
                bg.dirty.store(true, Relaxed);
            }
            self.stats.aof_size.fetch_add(buf.len() as u64, Relaxed);
        }
        self.marks.written.send_replace(upto);
        upto
    }

    fn drain(&mut self, wait: Duration) -> u64 {
        let (buf, upto) = self.journal.take_aof(wait);
        self.write_batch(buf, upto)
    }

    fn rotate(&mut self) -> u64 {
        let (buf, upto) = self.journal.rotate_aof();
        self.write_batch(buf, upto)
    }

    fn sync(&mut self, upto: u64) {
        if self.dirty {
            sync_or_abort(&self.file, &self.stats);
            self.dirty = false;
        }
        self.marks.durable.send_replace(upto);
    }

    fn run(mut self, ctl: mpsc::Receiver<Ctl>) {
        loop {
            let upto = self.drain(Duration::from_secs(1));
            if self.fsync == Fsync::Always {
                self.sync(upto);
            }
            match ctl.try_recv() {
                Err(mpsc::TryRecvError::Empty) => {}
                Ok(Ctl::Rotate(path, reply)) => {
                    let cut = self.rotate();
                    self.sync(cut);
                    let opened = OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&path)
                        .and_then(|f| sync_dir(&self.dir).map(|()| f));
                    let _ = reply.send(opened.map(|f| {
                        self.file = Arc::new(f);
                        if let Some((bg, _)) = &self.bg {
                            *bg.file.lock() = self.file.clone();
                        }
                        self.stats.aof_size.store(0, Relaxed);
                        cut
                    }));
                }
                Ok(Ctl::Stop) | Err(mpsc::TryRecvError::Disconnected) => {
                    let upto = self.drain(Duration::ZERO);
                    self.sync(upto);
                    return;
                }
            }
        }
    }
}

/// A connection's view of how far the AOF has got.
pub struct Commit {
    rx: watch::Receiver<u64>,
}

impl Commit {
    /// Resolves once the journal up to `mark` is committed: fsynced under
    /// `always`, otherwise handed to the kernel.
    pub async fn wait(&mut self, mark: u64) {
        if *self.rx.borrow() < mark {
            let _ = self.rx.wait_for(|&v| v >= mark).await;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    Rotated,
    TmpWritten,
    Renamed,
    Done,
}

pub struct Persistence {
    cfg: PersistConfig,
    journal: Arc<Journal>,
    pub stats: Arc<PersistStats>,
    marks: Arc<Marks>,
    /// Current generation; held for the whole of a rewrite.
    gen: Mutex<u64>,
    ctl: Mutex<Option<mpsc::Sender<Ctl>>>,
    writer: Mutex<Option<thread::JoinHandle<()>>>,
    wanted: Notify,
    last_save: Mutex<Instant>,
}

impl Persistence {
    /// Recovers `store` from `cfg.dir` and starts the AOF writer. `store` must
    /// journal into `journal` and must not be serving yet.
    pub fn open(
        cfg: PersistConfig,
        store: &Store,
        journal: Arc<Journal>,
        stats: Arc<PersistStats>,
    ) -> io::Result<Persistence> {
        fs::create_dir_all(&cfg.dir)?;
        let t = Instant::now();
        let gen = recover(&cfg.dir, store, &stats)?;
        info!(
            dir = %cfg.dir.display(),
            keys = store.len(),
            snapshot_keys = stats.loaded_keys.load(Relaxed),
            aof_records = stats.replayed_records.load(Relaxed),
            truncated_bytes = stats.truncated_bytes.load(Relaxed),
            elapsed = ?t.elapsed(),
            "recovered"
        );
        stats.enabled.store(1, Relaxed);
        let (written, _) = watch::channel(0);
        let (durable, _) = watch::channel(0);
        let marks = Arc::new(Marks { written, durable });
        let (mut ctl, mut writer) = (None, None);
        if cfg.appendonly {
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(aof_path(&cfg.dir, gen))?;
            sync_dir(&cfg.dir)?;
            let position = file.metadata()?.len();
            stats.aof_size.store(position, Relaxed);
            journal.set_aof_position(position);
            journal.enable_aof();
            let file = Arc::new(file);
            let bg = match cfg.fsync {
                Fsync::Everysec => {
                    let bg = Arc::new(BgSync {
                        file: Mutex::new(file.clone()),
                        dirty: AtomicBool::new(false),
                    });
                    let (alive, rx) = mpsc::channel();
                    let (bg2, stats) = (bg.clone(), stats.clone());
                    thread::Builder::new()
                        .name("kvd-aof-fsync".into())
                        .spawn(move || bg_sync(bg2, stats, rx))?;
                    Some((bg, alive))
                }
                _ => None,
            };
            let w = Writer {
                journal: journal.clone(),
                stats: stats.clone(),
                marks: marks.clone(),
                dir: cfg.dir.clone(),
                file,
                fsync: cfg.fsync,
                dirty: false,
                bg,
            };
            let (tx, rx) = mpsc::channel();
            ctl = Some(tx);
            writer = Some(
                thread::Builder::new()
                    .name("kvd-aof".into())
                    .spawn(move || w.run(rx))?,
            );
        }
        Ok(Persistence {
            cfg,
            journal,
            stats,
            marks,
            gen: Mutex::new(gen),
            ctl: Mutex::new(ctl),
            writer: Mutex::new(writer),
            wanted: Notify::new(),
            last_save: Mutex::new(Instant::now()),
        })
    }

    pub fn config(&self) -> &PersistConfig {
        &self.cfg
    }

    pub fn commit(&self) -> Commit {
        let mark = match self.cfg.fsync {
            Fsync::Always => &self.marks.durable,
            _ => &self.marks.written,
        };
        Commit {
            rx: mark.subscribe(),
        }
    }

    /// Asks the background task for a rewrite (`BGSAVE`, `BGREWRITEAOF`).
    pub fn request_rewrite(&self) {
        self.wanted.notify_one();
    }

    pub async fn rewrite_requested(&self) {
        self.wanted.notified().await;
    }

    /// Whether the periodic check should start a rewrite now.
    pub fn rewrite_due(&self) -> bool {
        if self.cfg.appendonly {
            let aof = self.stats.aof_size.load(Relaxed);
            aof >= self.cfg.rewrite_min_size && aof >= self.stats.snapshot_size.load(Relaxed)
        } else {
            self.cfg
                .snapshot_interval
                .is_some_and(|d| self.last_save.lock().elapsed() >= d)
        }
    }

    /// Snapshots `store` into a new generation and drops the older ones.
    /// Blocking; writes continue while it runs.
    pub fn rewrite(&self, store: &Store) -> io::Result<()> {
        let r = self.rewrite_until(store, Step::Done);
        if let Err(e) = &r {
            self.stats.rewrite_failures.fetch_add(1, Relaxed);
            error!(error = %e, "rewrite failed");
        }
        r
    }

    fn rewrite_until(&self, store: &Store, stop: Step) -> io::Result<()> {
        let dir = &self.cfg.dir;
        let mut gen = self.gen.lock();
        let (t, next) = (Instant::now(), *gen + 1);
        if let Some(ctl) = &*self.ctl.lock() {
            let (tx, rx) = mpsc::channel();
            ctl.send(Ctl::Rotate(aof_path(dir, next), tx))
                .map_err(io::Error::other)?;
            self.journal.interrupt();
            rx.recv().map_err(io::Error::other)??;
        }
        // From here the writer is on `next`, whether or not the snapshot
        // succeeds; recovery replays every AOF since the last good snapshot.
        *gen = next;
        if stop == Step::Rotated {
            return Ok(());
        }
        let tmp = dir.join(format!("snapshot.{next}.kvs.tmp"));
        let (keys, bytes) = write_snapshot(&tmp, store, &self.journal)?;
        if stop == Step::TmpWritten {
            return Ok(());
        }
        fs::rename(&tmp, snapshot_path(dir, next))?;
        sync_dir(dir)?;
        if stop == Step::Renamed {
            return Ok(());
        }
        let (snaps, aofs) = scan(dir)?;
        for g in snaps.into_iter().filter(|&g| g < next) {
            fs::remove_file(snapshot_path(dir, g))?;
        }
        for g in aofs.into_iter().filter(|&g| g < next) {
            fs::remove_file(aof_path(dir, g))?;
        }
        self.stats.snapshot_size.store(bytes, Relaxed);
        self.stats.rewrites.fetch_add(1, Relaxed);
        self.stats
            .last_save_unix
            .store(clock().now_unix_ms() / 1000, Relaxed);
        *self.last_save.lock() = Instant::now();
        info!(generation = next, keys, bytes, elapsed = ?t.elapsed(), "snapshot written");
        Ok(())
    }

    /// Final flush. With the AOF this writes and fsyncs what is buffered;
    /// without it, it takes a last snapshot. Call after the last write.
    pub fn shutdown(&self, store: &Store) -> io::Result<()> {
        let r = if self.cfg.appendonly {
            Ok(())
        } else {
            self.rewrite(store)
        };
        if let Some(ctl) = self.ctl.lock().take() {
            let _ = ctl.send(Ctl::Stop);
            self.journal.interrupt();
        }
        if let Some(h) = self.writer.lock().take() {
            h.join()
                .map_err(|_| io::Error::other("AOF writer panicked"))?;
        }
        r
    }
}

impl Drop for Persistence {
    fn drop(&mut self) {
        if let Some(ctl) = self.ctl.lock().take() {
            let _ = ctl.send(Ctl::Stop);
            self.journal.interrupt();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    type State = BTreeMap<Bytes, (Value, Option<u64>)>;

    fn state(store: &Store) -> State {
        (0..store.shard_count())
            .flat_map(|i| store.dump_shard(i))
            .map(|(k, v, e)| (k, (v, e)))
            .collect()
    }

    #[test]
    fn v1_snapshot_loads_entries_as_strings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.kvs");
        let mut bytes = MAGIC_V1.to_vec();
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.extend_from_slice(b"k");
        bytes.extend_from_slice(b"val");
        bytes.extend_from_slice(&END.to_le_bytes());
        bytes.extend_from_slice(&1u64.to_le_bytes());
        let crc = crc32fast::hash(&bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
        fs::write(&path, bytes).unwrap();

        let store = Store::new(2);
        let info = load_snapshot(&path, &store).unwrap();
        assert_eq!(info.keys, 1);
        assert_eq!(info.shard_count, store.shard_count());
        assert_eq!(info.marks, vec![0; store.shard_count()]);
        assert_eq!(store.get(b"k", Instant::now()), Some(Bytes::from("val")));
        assert_eq!(
            store.key_type(b"k", Instant::now()),
            Some(crate::store::ValueType::String)
        );
    }

    #[test]
    fn v4_snapshot_loads_entries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-v4.kvs");
        let mut bytes = MAGIC_V4.to_vec();
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.push(0);
        bytes.extend_from_slice(b"kval");
        bytes.extend_from_slice(&END.to_le_bytes());
        bytes.extend_from_slice(&1u64.to_le_bytes());
        let crc = crc32fast::hash(&bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
        fs::write(&path, bytes).unwrap();

        let store = Store::new(1);
        let info = load_snapshot(&path, &store).unwrap();
        assert_eq!(info.keys, 1);
        assert_eq!(store.get(b"k", Instant::now()), Some(Bytes::from("val")));
    }

    #[test]
    fn v5_snapshot_still_loads_pre_set_values() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-v5.kvs");
        let mut bytes = MAGIC_V5.to_vec();
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.push(0);
        bytes.extend_from_slice(b"kval");
        bytes.extend_from_slice(&END.to_le_bytes());
        bytes.extend_from_slice(&1u64.to_le_bytes());
        let crc = crc32fast::hash(&bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
        fs::write(&path, bytes).unwrap();

        let store = Store::new(1);
        let info = load_snapshot(&path, &store).unwrap();
        assert_eq!(info.keys, 1);
        assert_eq!(info.marks, vec![0]);
        assert_eq!(store.get(b"k", Instant::now()), Some(Bytes::from("val")));
    }

    #[test]
    fn v6_snapshot_round_trips_stream_consumer_state() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stream.kvs");
        let source = Store::new(2);
        let key = Bytes::from("stream");
        let now = Instant::now();
        let id = StreamId { ms: 1, seq: 0 };
        let mut txn = source.txn(std::slice::from_ref(&key), false);
        txn.stream_add(
            key.clone(),
            crate::stream::StreamIdSpec::Explicit(id),
            vec![(Bytes::from("field"), Bytes::from("value"))].into_boxed_slice(),
            1,
            now,
        )
        .unwrap();
        txn.stream_create_group(
            key.clone(),
            Bytes::from("workers"),
            StreamId::ZERO,
            Some(0),
            false,
            now,
        )
        .unwrap();
        txn.stream_deliver(
            &key,
            b"workers",
            Bytes::from("consumer"),
            &[id],
            1234,
            id,
            Some(1),
            now,
        )
        .unwrap();
        drop(txn);
        write_snapshot(&path, &source, &Journal::new()).unwrap();
        assert_eq!(&fs::read(&path).unwrap()[..8], MAGIC);

        let restored = Store::new(2);
        load_snapshot(&path, &restored).unwrap();
        assert_eq!(state(&restored), state(&source));
    }

    #[test]
    fn v6_snapshot_round_trips_collections_and_rejects_unknown_types() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snapshot.kvs");
        let source = Store::new(2);
        let now = Instant::now();
        source
            .hset(
                Bytes::from("hash"),
                vec![
                    (Bytes::from("a"), Bytes::from("1")),
                    (Bytes::from("b"), Bytes::from("2")),
                ],
                now,
            )
            .unwrap();
        source.expire_at(b"hash", now + Duration::from_secs(60), now);
        source
            .sadd(
                Bytes::from("set"),
                &[Bytes::from("one"), Bytes::from("two")],
                now,
            )
            .unwrap();
        source.expire_at(b"set", now + Duration::from_secs(60), now);
        source
            .list_push(
                Bytes::from("list"),
                vec![Bytes::from("left"), Bytes::from("right")],
                crate::store::ListSide::Right,
                false,
                now,
            )
            .unwrap();
        source.expire_at(b"list", now + Duration::from_secs(60), now);
        source
            .zadd(
                Bytes::from("zset"),
                &[(1.5, Bytes::from("one")), (2.5, Bytes::from("two"))],
                crate::zset::ZAddOptions::default(),
                now,
            )
            .unwrap();
        source.expire_at(b"zset", now + Duration::from_secs(60), now);
        write_snapshot(&path, &source, &Journal::new()).unwrap();
        assert_eq!(&fs::read(&path).unwrap()[..8], MAGIC);

        let restored = Store::new(2);
        let info = load_snapshot(&path, &restored).unwrap();
        assert_eq!(info.keys, 4);
        assert_eq!(info.shard_count, source.shard_count());
        assert_eq!(info.marks.len(), source.shard_count());
        assert_eq!(restored.digest(), source.digest());
        assert_eq!(restored.hlen(b"hash", Instant::now()), Ok(2));
        assert_eq!(restored.scard(b"set", Instant::now()), Ok(2));
        assert!(restored.sismember(b"set", b"two", Instant::now()).unwrap());
        assert_eq!(
            restored.list_range(b"list", 0, -1, Instant::now()).unwrap(),
            vec![Bytes::from("left"), Bytes::from("right")]
        );
        assert_eq!(restored.zcard(b"zset", Instant::now()), Ok(2));
        assert_eq!(
            restored.zscore(b"zset", b"two", Instant::now()),
            Ok(Some(2.5))
        );

        let mut corrupt = fs::read(&path).unwrap();
        corrupt[8 + 4 + source.shard_count() * 8 + 16] = 6;
        let crc_at = corrupt.len() - 4;
        let crc = crc32fast::hash(&corrupt[..crc_at]);
        corrupt[crc_at..].copy_from_slice(&crc.to_le_bytes());
        let bad = dir.path().join("unknown-type.kvs");
        fs::write(&bad, corrupt).unwrap();
        assert!(load_snapshot(&bad, &Store::new(2))
            .unwrap_err()
            .to_string()
            .contains("unknown snapshot value type"));
    }

    #[test]
    fn v3_snapshot_still_loads_lists_and_marks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-v3.kvs");
        let mut bytes = MAGIC_V3.to_vec();
        bytes.extend_from_slice(&2u32.to_le_bytes());
        bytes.extend_from_slice(&7u64.to_le_bytes());
        bytes.extend_from_slice(&11u64.to_le_bytes());
        bytes.extend_from_slice(&4u32.to_le_bytes());
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.push(2);
        bytes.extend_from_slice(b"list");
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(b"x");
        bytes.extend_from_slice(&END.to_le_bytes());
        bytes.extend_from_slice(&1u64.to_le_bytes());
        let crc = crc32fast::hash(&bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
        fs::write(&path, bytes).unwrap();

        let store = Store::new(2);
        let info = load_snapshot(&path, &store).unwrap();
        assert_eq!(info.keys, 1);
        assert_eq!(info.shard_count, 2);
        assert_eq!(info.marks, vec![7, 11]);
        assert_eq!(
            store.list_range(b"list", 0, -1, Instant::now()).unwrap(),
            vec![Bytes::from("x")]
        );
    }

    #[test]
    fn v2_snapshot_still_loads_hashes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-v2.kvs");
        let mut bytes = MAGIC_V2.to_vec();
        bytes.extend_from_slice(&4u32.to_le_bytes());
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.push(1);
        bytes.extend_from_slice(b"hash");
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(b"f");
        bytes.extend_from_slice(b"v");
        bytes.extend_from_slice(&END.to_le_bytes());
        bytes.extend_from_slice(&1u64.to_le_bytes());
        let crc = crc32fast::hash(&bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
        fs::write(&path, bytes).unwrap();

        let store = Store::new(2);
        let info = load_snapshot(&path, &store).unwrap();
        assert_eq!(info.keys, 1);
        assert_eq!(info.shard_count, store.shard_count());
        assert_eq!(info.marks, vec![0; store.shard_count()]);
        assert_eq!(
            store.hget(b"hash", b"f", Instant::now()),
            Ok(Some(Bytes::from("v")))
        );
    }

    struct Node {
        store: Arc<Store>,
        p: Persistence,
    }

    fn open_with(dir: &Path, f: impl FnOnce(&mut PersistConfig)) -> io::Result<Node> {
        let mut cfg = PersistConfig::new(dir);
        cfg.fsync = Fsync::Always;
        f(&mut cfg);
        let journal = Arc::new(Journal::new());
        let store = Arc::new(Store::with_journal(8, journal.clone()));
        let p = Persistence::open(cfg, &store, journal, Arc::default())?;
        Ok(Node { store, p })
    }

    fn open(dir: &Path) -> Node {
        open_with(dir, |_| {}).unwrap()
    }

    #[test]
    fn journal_position_resets_at_the_aof_generation_boundary() {
        let journal = Journal::new();
        journal.enable_aof();
        journal.set(b"before", b"rotation", None);
        let old_position = journal.position();
        let (old, _) = journal.rotate_aof();
        assert_eq!(old_position, old.len() as u64);
        assert_eq!(journal.position(), 0);

        journal.set(b"after", b"rotation", None);
        let new_position = journal.position();
        let (new, _) = journal.take_aof(Duration::ZERO);
        assert_eq!(new_position, new.len() as u64);
        assert_eq!(journal.position(), new_position);
    }

    impl Node {
        fn set(&self, k: &str, v: &str) {
            self.store.apply(Effect::Set {
                key: Bytes::copy_from_slice(k.as_bytes()),
                val: Bytes::copy_from_slice(v.as_bytes()),
                exp: None,
            });
        }

        /// Stops the node the way a crash after the last fsync would.
        fn close(self) -> State {
            self.p.shutdown(&self.store).unwrap();
            state(&self.store)
        }
    }

    fn files(dir: &Path) -> Vec<String> {
        let mut v: Vec<String> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        v.sort();
        v
    }

    #[test]
    fn aof_replay_restores_every_kind_of_record() {
        let dir = tempfile::tempdir().unwrap();
        let n = open(dir.path());
        let far = clock().now_unix_ms() + 3_600_000;
        n.set("a", "1");
        n.set("b", "2");
        n.set("gone", "x");
        n.store.apply(Effect::MSet(vec![
            ("m1".into(), "x".into()),
            ("m2".into(), "y".into()),
        ]));
        n.store.apply(Effect::Del(vec!["gone".into(), "m2".into()]));
        n.store.apply(Effect::ExpireAt("a".into(), far));
        n.store.apply(Effect::Set {
            key: "t".into(),
            val: "v".into(),
            exp: Some(far),
        });
        n.store.apply(Effect::ExpireAt("b".into(), far));
        n.store.apply(Effect::Persist("b".into()));
        let want = n.close();
        assert_eq!(want.len(), 4);
        assert_eq!(
            want[&Bytes::from("a")],
            (Value::Str(Bytes::from("1")), Some(far))
        );
        assert_eq!(want[&Bytes::from("b")].1, None);

        let n = open(dir.path());
        assert_eq!(state(&n.store), want);
        assert_eq!(n.p.stats.replayed_records.load(Relaxed), 9);
        n.store.apply(Effect::Flush);
        n.set("after", "flush");
        n.close();
        let n = open(dir.path());
        assert_eq!(state(&n.store).len(), 1);
    }

    #[test]
    fn rewrite_replaces_the_log_with_a_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let n = open(dir.path());
        for i in 0..1000 {
            n.set("counter", &i.to_string());
            n.set(&format!("k{}", i % 10), "v");
        }
        n.p.rewrite(&n.store).unwrap();
        assert_eq!(files(dir.path()), ["appendonly.2.aof", "snapshot.2.kvs"]);
        assert_eq!(fs::metadata(aof_path(dir.path(), 2)).unwrap().len(), 0);
        assert!(n.p.stats.snapshot_size.load(Relaxed) < 400);
        n.set("tail", "1");
        let want = n.close();
        let n = open(dir.path());
        assert_eq!(state(&n.store), want);
        assert_eq!(n.p.stats.loaded_keys.load(Relaxed), 11);
        assert_eq!(n.p.stats.replayed_records.load(Relaxed), 1);
    }

    /// A rewrite interrupted after any step, with writes before and during
    /// it, recovers to exactly the acknowledged state.
    #[test]
    fn crash_at_every_rewrite_step_loses_nothing() {
        for stop in [Step::Rotated, Step::TmpWritten, Step::Renamed, Step::Done] {
            let dir = tempfile::tempdir().unwrap();
            let n = open(dir.path());
            n.set("a", "old");
            n.set("b", "old");
            n.p.rewrite(&n.store).unwrap();
            n.set("a", "new");
            n.store.apply(Effect::Del(vec!["b".into()]));
            n.p.rewrite_until(&n.store, stop).unwrap();
            n.set("c", "after");
            let want = n.close();
            assert_eq!(want.len(), 2, "{stop:?}");

            let n = open(dir.path());
            assert_eq!(state(&n.store), want, "{stop:?}");
            assert!(!files(dir.path()).iter().any(|f| f.ends_with(".tmp")));
            // The interrupted generation is usable: a later rewrite succeeds.
            n.p.rewrite(&n.store).unwrap();
            n.close();
            assert_eq!(state(&open(dir.path()).store), want, "{stop:?}");
        }
    }

    #[test]
    fn torn_tail_is_truncated_but_corruption_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let n = open(dir.path());
        n.set("a", "1");
        n.set("b", "2");
        let want = n.close();
        let aof = aof_path(dir.path(), 1);
        let clean = fs::read(&aof).unwrap();

        // Every possible cut inside a third record.
        let mut third = BytesMut::new();
        resp::encode_command(&mut third, &["SET", "c", "3333"]);
        for cut in 1..third.len() {
            let mut torn = clean.clone();
            torn.extend_from_slice(&third[..cut]);
            fs::write(&aof, &torn).unwrap();
            let n = open(dir.path());
            assert_eq!(state(&n.store), want, "cut {cut}");
            assert_eq!(n.p.stats.truncated_bytes.load(Relaxed), cut as u64);
            n.set("d", "4");
            let with_d = n.close();
            assert_eq!(state(&open(dir.path()).store), with_d, "cut {cut}");
            fs::write(&aof, &clean).unwrap();
        }

        // Garbage in the middle is not a torn tail.
        let mut bad = clean.clone();
        bad[0] = b'?';
        fs::write(&aof, &bad).unwrap();
        assert!(open_with(dir.path(), |_| {}).is_err());
        // A complete command that is not a journal record.
        let mut alien = BytesMut::from(&clean[..]);
        resp::encode_command(&mut alien, &["INCR", "a"]);
        fs::write(&aof, &alien).unwrap();
        assert!(open_with(dir.path(), |_| {}).is_err());
        // The files were left alone for inspection.
        assert_eq!(fs::read(&aof).unwrap(), &alien[..]);
    }

    #[test]
    fn damaged_snapshot_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let n = open(dir.path());
        for i in 0..100 {
            n.set(&format!("key{i}"), "value");
        }
        n.p.rewrite(&n.store).unwrap();
        let want = n.close();
        let snap = snapshot_path(dir.path(), 2);
        let good = fs::read(&snap).unwrap();
        assert_eq!(state(&open(dir.path()).store), want);

        for i in (0..good.len()).step_by(7) {
            let mut b = good.clone();
            b[i] ^= 0x40;
            fs::write(&snap, &b).unwrap();
            assert!(open_with(dir.path(), |_| {}).is_err(), "bit flip at {i}");
        }
        for len in [0, 7, 8, 30, good.len() - 1] {
            fs::write(&snap, &good[..len]).unwrap();
            assert!(open_with(dir.path(), |_| {}).is_err(), "cut at {len}");
        }
        let mut long = good.clone();
        long.push(0);
        fs::write(&snap, &long).unwrap();
        assert!(open_with(dir.path(), |_| {}).is_err());
    }

    #[test]
    fn snapshot_only_mode_saves_on_shutdown_and_keeps_deadlines() {
        let dir = tempfile::tempdir().unwrap();
        let snap_only = |c: &mut PersistConfig| c.appendonly = false;
        let n = open_with(dir.path(), snap_only).unwrap();
        let far = clock().now_unix_ms() + 60_000;
        n.set("a", "1");
        n.store.apply(Effect::Set {
            key: "t".into(),
            val: "v".into(),
            exp: Some(far),
        });
        n.p.shutdown(&n.store).unwrap();
        assert_eq!(files(dir.path()), ["snapshot.2.kvs"]);
        let n = open_with(dir.path(), snap_only).unwrap();
        assert_eq!(state(&n.store)[&Bytes::from("t")].1, Some(far));
        assert_eq!(state(&n.store).len(), 2);
        // Switching the AOF on later continues from the snapshot.
        drop(n);
        let n = open(dir.path());
        n.set("b", "2");
        n.close();
        assert_eq!(state(&open(dir.path()).store).len(), 3);
    }

    #[test]
    fn always_commits_only_after_fsync() {
        let dir = tempfile::tempdir().unwrap();
        let n = open(dir.path());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let mut c = n.p.commit();
        for i in 0..20 {
            n.set("k", &i.to_string());
            let mark = crate::journal::take_mark().unwrap();
            n.p.journal.kick();
            rt.block_on(async {
                tokio::time::timeout(Duration::from_secs(10), c.wait(mark))
                    .await
                    .expect("commit never arrived")
            });
            // Committed means: already in the file, without any shutdown.
            let on_disk = fs::metadata(aof_path(dir.path(), 1)).unwrap().len();
            assert_eq!(on_disk, mark);
        }
        assert!(n.p.stats.aof_fsyncs.load(Relaxed) >= 20);
    }

    #[derive(Debug, Clone)]
    enum Op {
        Apply(Effect),
        /// Copy the next shard into the snapshot being taken.
        Dump,
    }

    fn op() -> impl Strategy<Value = Op> {
        let key = || (0u8..12).prop_map(|k| Bytes::from(format!("k{k}")));
        let val = || (0u16..1000).prop_map(|v| Bytes::from(v.to_string()));
        let exp = || prop::option::of(1u64..5).prop_map(|e| e.map(|e| e * 1_000_000_000_000));
        prop_oneof![
            6 => (key(), val(), exp()).prop_map(|(key, val, exp)| Op::Apply(Effect::Set { key, val, exp })),
            2 => prop::collection::vec((key(), val()), 1..4).prop_map(|p| Op::Apply(Effect::MSet(p))),
            3 => prop::collection::vec(key(), 1..4).prop_map(|k| Op::Apply(Effect::Del(k))),
            2 => (key(), 1u64..5).prop_map(|(k, e)| Op::Apply(Effect::ExpireAt(k, e * 1_000_000_000_000))),
            2 => key().prop_map(|k| Op::Apply(Effect::Persist(k))),
            1 => Just(Op::Apply(Effect::Flush)),
            4 => Just(Op::Dump),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(400))]

        /// Per-shard marks make a snapshot copied during writes replay to the
        /// live state. Writes land before, between and after the shard copies
        /// in every order proptest finds.
        #[test]
        fn fuzzy_snapshot_plus_journal_suffix_equals_live_state(
            before in prop::collection::vec(op(), 0..30),
            during in prop::collection::vec(op(), 0..60),
        ) {
            let journal = Arc::new(Journal::new());
            journal.enable_aof();
            let live = Store::with_journal(4, journal.clone());
            for o in before {
                if let Op::Apply(e) = o { live.apply(e) }
            }
            // Start a generation for the concurrent snapshot suffix.
            let _ = journal.rotate_aof();
            let restored = Store::new(4);
            let mut next = 0;
            let mut marks = vec![0; 4];
            let mut dump = |next: &mut usize| {
                let (entries, mark) =
                    live.dump_shard_with_marker(*next, || journal.position());
                for (k, v, e) in entries {
                    restored.load_value(k, v, e);
                }
                marks[*next] = mark;
                *next += 1;
            };
            for o in during {
                match o {
                    Op::Apply(e) => live.apply(e),
                    Op::Dump if next < 4 => dump(&mut next),
                    Op::Dump => {}
                }
            }
            while next < 4 {
                dump(&mut next);
            }
            drop(dump);
            let (mut suffix, _) = journal.take_aof(Duration::ZERO);
            let lim = Limits::default();
            let mut offset = 0;
            loop {
                let before = suffix.len();
                let Some(args) = resp::parse_command(&mut suffix, &lim).unwrap() else {
                    break;
                };
                let effect = Effect::parse(&args).unwrap();
                if let Some(effect) =
                    restored.filter_effect_by_watermark(effect, offset, 4, &marks)
                {
                    restored.apply(effect);
                }
                offset += (before - suffix.len()) as u64;
            }
            prop_assert_eq!(state(&restored), state(&live));
        }

        /// Commands (not records) through the real store methods, with the
        /// clock moving so keys expire lazily, by sweep and by `EXPIRE` in the
        /// past: replaying what the store journalled rebuilds the same state,
        /// dead-but-unreclaimed keys included.
        #[test]
        fn journal_of_real_commands_replays_to_the_same_state(
            cmds in prop::collection::vec((0u8..10, 0u8..8, 0u8..8, 0u16..500, 0u64..400), 1..120),
        ) {
            use crate::store::{Cond, SetOpts};
            let journal = Arc::new(Journal::new());
            journal.enable_aof();
            let live = Store::with_journal(4, journal.clone());
            let key = |k: u8| Bytes::from(format!("k{k}"));
            let mut now = Instant::now();
            for (kind, a, b, v, ms) in cmds {
                now += Duration::from_millis(ms / 4);
                let at = now + Duration::from_millis(ms);
                let val = Bytes::from(v.to_string());
                match kind {
                    0 => { live.set(key(a), val, SetOpts::default(), now).unwrap(); }
                    1 => {
                        let cond = [Cond::Always, Cond::Nx, Cond::Xx][b as usize % 3];
                        let opts = SetOpts { expires_at: (b < 4).then_some(at), keep_ttl: b >= 6, cond };
                        live.set(key(a), val, opts, now).unwrap();
                    }
                    2 => { let _ = live.incr_by(&key(a), i64::from(v) - 250, now); }
                    3 => { live.del(&[key(a), key(b)], now); }
                    4 => {
                        let _ = live.mset(vec![(key(a), val.clone()), (key(b), val)], now);
                    }
                    5 => { live.expire_at(&key(a), if b == 0 { now } else { at }, now); }
                    6 => { live.persist(&key(a), now); }
                    7 => { live.get(&key(a), now); live.exists(&[key(a), key(b)], now); }
                    8 => { live.sweep(now, b as usize); }
                    _ => if b == 0 { live.flush() },
                }
            }
            let restored = Store::new(4);
            let (mut log, _) = journal.take_aof(Duration::ZERO);
            let lim = Limits::default();
            while let Some(args) = resp::parse_command(&mut log, &lim).unwrap() {
                restored.apply(Effect::parse(&args).unwrap());
            }
            prop_assert_eq!(state(&restored), state(&live));
        }
    }

    #[test]
    fn watermarks_make_rotation_races_recover_exactly() {
        #[derive(Clone, Copy, Debug)]
        enum Race {
            Pop,
            Push,
            SameKeyMove,
            CrossKeyMove,
            CrossShardTxn,
            FlushAll,
        }

        let key_for = |shard: usize, prefix: &str| {
            (0..10_000)
                .map(|n| Bytes::from(format!("{prefix}{n}")))
                .find(|key| Store::shard_for_count(key, 4) == shard)
                .expect("find key in shard")
        };

        for race in [
            Race::Pop,
            Race::Push,
            Race::SameKeyMove,
            Race::CrossKeyMove,
            Race::CrossShardTxn,
            Race::FlushAll,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let journal = Arc::new(Journal::new());
            journal.enable_aof();
            let live = Store::with_journal(4, journal.clone());
            let src = key_for(0, "src");
            let dst = key_for(1, "dst");

            match race {
                Race::FlushAll => {
                    for shard in 0..4 {
                        live.apply(Effect::Set {
                            key: key_for(shard, "flush"),
                            val: Bytes::from_static(b"value"),
                            exp: None,
                        });
                    }
                }
                Race::CrossShardTxn => {
                    live.apply(Effect::Set {
                        key: src.clone(),
                        val: Bytes::from_static(b"old-src"),
                        exp: None,
                    });
                    live.apply(Effect::Set {
                        key: dst.clone(),
                        val: Bytes::from_static(b"old-dst"),
                        exp: None,
                    });
                }
                _ => {
                    live.apply(Effect::ListPush {
                        key: src.clone(),
                        values: vec![
                            Bytes::from_static(b"a"),
                            Bytes::from_static(b"b"),
                            Bytes::from_static(b"c"),
                        ],
                        left: false,
                    });
                    if matches!(race, Race::CrossKeyMove) {
                        live.apply(Effect::ListPush {
                            key: dst.clone(),
                            values: vec![Bytes::from_static(b"d")],
                            left: false,
                        });
                    }
                }
            }

            let _ = journal.rotate_aof();
            let tmp = dir.path().join("snapshot.2.kvs.tmp");
            let mut fired = false;
            write_snapshot_with_hook(&tmp, &live, &journal, |shard| {
                if shard != 1 || fired {
                    return;
                }
                fired = true;
                match race {
                    Race::Pop => {
                        live.apply(Effect::ListPop {
                            key: src.clone(),
                            count: 1,
                            left: true,
                        });
                    }
                    Race::Push => {
                        live.apply(Effect::ListPush {
                            key: src.clone(),
                            values: vec![Bytes::from_static(b"after-cut")],
                            left: false,
                        });
                    }
                    Race::SameKeyMove => {
                        live.list_move(
                            src.clone(),
                            src.clone(),
                            crate::store::ListSide::Left,
                            crate::store::ListSide::Right,
                            Instant::now(),
                        )
                        .unwrap();
                    }
                    Race::CrossKeyMove => {
                        live.list_move(
                            src.clone(),
                            dst.clone(),
                            crate::store::ListSide::Left,
                            crate::store::ListSide::Right,
                            Instant::now(),
                        )
                        .unwrap();
                    }
                    Race::CrossShardTxn => {
                        live.apply(Effect::Txn(vec![
                            Effect::Set {
                                key: src.clone(),
                                val: Bytes::from_static(b"new-src"),
                                exp: None,
                            },
                            Effect::Set {
                                key: dst.clone(),
                                val: Bytes::from_static(b"new-dst"),
                                exp: None,
                            },
                        ]));
                    }
                    Race::FlushAll => live.flush(),
                }
            })
            .unwrap();
            assert!(fired, "{race:?} hook did not run");
            fs::rename(&tmp, snapshot_path(dir.path(), 2)).unwrap();
            let (suffix, _) = journal.take_aof(Duration::ZERO);
            fs::write(aof_path(dir.path(), 2), suffix).unwrap();

            let restored = Store::new(4);
            recover(dir.path(), &restored, &PersistStats::default()).unwrap();
            assert_eq!(state(&restored), state(&live), "{race:?}");
            assert_eq!(restored.digest(), live.digest(), "{race:?}");
        }
    }
}
