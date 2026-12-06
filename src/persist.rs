//! Crash-safe snapshot encoding.

use std::fmt;
use std::fs::{self, File};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use crc32fast::Hasher;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::store::Store;
const MAGIC: &[u8; 4] = b"KVD\0";
const VERSION: u32 = 1;
const RECORD: u8 = 1;
const TRAILER: u8 = 0xff;
const MAX_FIELD_SIZE: usize = 512 << 20;

pub struct Persistence {
    dir: Option<PathBuf>,
    in_progress: AtomicBool,
    last_save_time: AtomicU64,
    last_status_error: AtomicBool,
    last_save_keys: AtomicU64,
    last_pause_us: AtomicU64,
    last_duration_us: AtomicU64,
    last_bytes: AtomicU64,
    failures: AtomicU64,
    finished: watch::Sender<()>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeginError {
    Disabled,
    InProgress,
}

#[derive(Debug)]
pub enum PersistError {
    BadMagic,
    UnsupportedVersion(u32),
    Truncated,
    Checksum,
    CountMismatch,
    Corrupt,
    Io(io::Error),
}

impl fmt::Display for PersistError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PersistError::BadMagic => f.write_str("invalid snapshot magic"),
            PersistError::UnsupportedVersion(v) => write!(f, "unsupported snapshot version {v}"),
            PersistError::Truncated => f.write_str("truncated snapshot"),
            PersistError::Checksum => f.write_str("snapshot checksum mismatch"),
            PersistError::CountMismatch => f.write_str("snapshot record count mismatch"),
            PersistError::Corrupt => f.write_str("corrupt snapshot"),
            PersistError::Io(e) => write!(f, "snapshot I/O error: {e}"),
        }
    }
}

impl std::error::Error for PersistError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            PersistError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for PersistError {
    fn from(value: io::Error) -> Self {
        PersistError::Io(value)
    }
}

impl Persistence {
    pub fn disabled() -> Self {
        Self::new(None, 0, 0, 0)
    }

    pub fn open(
        dir: impl Into<PathBuf>,
        store: &Store,
        ignore_corrupt: bool,
    ) -> Result<Self, PersistError> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        let temp = dir.join("dump.kvd.tmp");
        match fs::remove_file(&temp) {
            Ok(()) => sync_dir(&dir)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }

        let dump = dir.join("dump.kvd");
        let mut last_save_time = 0;
        let mut last_save_keys = 0;
        let mut last_bytes = 0;
        match File::open(&dump) {
            Ok(file) => {
                let metadata = file.metadata()?;
                match decode(&mut io::BufReader::new(file)) {
                    Ok(entries) => {
                        last_save_time = metadata.modified().map(unix_seconds).unwrap_or_default();
                        last_save_keys = entries.len() as u64;
                        last_bytes = metadata.len();
                        let wall_now = SystemTime::now();
                        let instant_now = Instant::now();
                        let mut expired = 0u64;
                        let mut live = Vec::with_capacity(entries.len());
                        for (key, value, expiry) in entries {
                            let expiry = match expiry {
                                Some(at) if at <= wall_now => {
                                    expired += 1;
                                    continue;
                                }
                                Some(at) => {
                                    let remaining = at
                                        .duration_since(wall_now)
                                        .map_err(|_| PersistError::Corrupt)?;
                                    Some(
                                        instant_now
                                            .checked_add(remaining)
                                            .ok_or(PersistError::Corrupt)?,
                                    )
                                }
                                None => None,
                            };
                            live.push((key, value, expiry));
                        }
                        store.load_entries(live);
                        store.record_expired(expired);
                    }
                    Err(error) if ignore_corrupt => {
                        tracing::warn!(path = %dump.display(), error = %error, "ignoring corrupt snapshot");
                        rename_corrupt(&dir, &dump)?;
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        Ok(Self::new(
            Some(dir),
            last_save_time,
            last_save_keys,
            last_bytes,
        ))
    }

    fn new(
        dir: Option<PathBuf>,
        last_save_time: u64,
        last_save_keys: u64,
        last_bytes: u64,
    ) -> Self {
        let (finished, _) = watch::channel(());
        Self {
            dir,
            in_progress: AtomicBool::new(false),
            last_save_time: AtomicU64::new(last_save_time),
            last_status_error: AtomicBool::new(false),
            last_save_keys: AtomicU64::new(last_save_keys),
            last_pause_us: AtomicU64::new(0),
            last_duration_us: AtomicU64::new(0),
            last_bytes: AtomicU64::new(last_bytes),
            failures: AtomicU64::new(0),
            finished,
        }
    }

    pub fn enabled(&self) -> bool {
        self.dir.is_some()
    }

    pub fn in_progress(&self) -> bool {
        self.in_progress.load(Ordering::Acquire)
    }

    pub fn last_save_time(&self) -> u64 {
        self.last_save_time.load(Ordering::Relaxed)
    }

    pub fn last_status(&self) -> &'static str {
        if self.last_status_error.load(Ordering::Relaxed) {
            "err"
        } else {
            "ok"
        }
    }

    pub fn last_save_keys(&self) -> u64 {
        self.last_save_keys.load(Ordering::Relaxed)
    }

    pub fn last_pause_us(&self) -> u64 {
        self.last_pause_us.load(Ordering::Relaxed)
    }

    pub fn last_duration_seconds(&self) -> f64 {
        self.last_duration_us.load(Ordering::Relaxed) as f64 / 1_000_000.0
    }

    pub fn last_pause_seconds(&self) -> f64 {
        self.last_pause_us.load(Ordering::Relaxed) as f64 / 1_000_000.0
    }

    pub fn last_bytes(&self) -> u64 {
        self.last_bytes.load(Ordering::Relaxed)
    }

    pub fn failures_total(&self) -> u64 {
        self.failures.load(Ordering::Relaxed)
    }

    pub fn begin(
        self: &Arc<Self>,
        store: Arc<Store>,
    ) -> Result<JoinHandle<Result<(), PersistError>>, BeginError> {
        let dir = self.dir.clone().ok_or(BeginError::Disabled)?;
        self.in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| BeginError::InProgress)?;
        let persistence = self.clone();
        Ok(tokio::task::spawn_blocking(move || {
            let _guard = SaveGuard(persistence.clone());
            let started = Instant::now();
            let snapshot = store.snapshot_for_save();
            let key_count = snapshot.chunks.iter().map(Vec::len).sum::<usize>();
            let captured_dirty = snapshot.captured_dirty;
            let pause = snapshot.pause;
            let wall_now = SystemTime::now();
            let instant_now = Instant::now();
            let entries = (|| {
                let mut entries = Vec::with_capacity(key_count);
                for (key, value, expiry) in snapshot.chunks.into_iter().flatten() {
                    let expiry = expiry
                        .map(|at| {
                            wall_now
                                .checked_add(at.saturating_duration_since(instant_now))
                                .ok_or(PersistError::Corrupt)
                        })
                        .transpose()?;
                    entries.push((key, value, expiry));
                }
                Ok::<_, PersistError>(entries)
            })();
            let result = entries.and_then(|entries| write_dump(&dir, &entries));
            let duration = elapsed_us(started.elapsed());
            persistence
                .last_duration_us
                .store(duration, Ordering::Relaxed);
            persistence
                .last_pause_us
                .store(elapsed_us(pause), Ordering::Relaxed);
            match result {
                Ok(bytes) => {
                    store.saved_changes(captured_dirty);
                    persistence
                        .last_save_time
                        .store(unix_seconds(SystemTime::now()), Ordering::Relaxed);
                    persistence
                        .last_save_keys
                        .store(key_count as u64, Ordering::Relaxed);
                    persistence.last_bytes.store(bytes, Ordering::Relaxed);
                    persistence
                        .last_status_error
                        .store(false, Ordering::Relaxed);
                    Ok(())
                }
                Err(error) => {
                    persistence.last_status_error.store(true, Ordering::Relaxed);
                    persistence.failures.fetch_add(1, Ordering::Relaxed);
                    Err(error)
                }
            }
        }))
    }

    pub async fn wait_until_idle(&self) {
        let mut finished = self.finished.subscribe();
        while self.in_progress() {
            if finished.changed().await.is_err() {
                break;
            }
        }
    }

    pub async fn save_final(self: &Arc<Self>, store: Arc<Store>) -> Result<(), PersistError> {
        if !self.enabled() {
            return Ok(());
        }
        loop {
            self.wait_until_idle().await;
            if let Ok(handle) = self.begin(store.clone()) {
                return match handle.await {
                    Ok(result) => result,
                    Err(error) => {
                        self.record_failure();
                        Err(PersistError::Io(io::Error::other(error)))
                    }
                };
            }
        }
    }

    pub fn record_failure(&self) {
        self.last_status_error.store(true, Ordering::Relaxed);
        self.failures.fetch_add(1, Ordering::Relaxed);
    }
}

struct SaveGuard(Arc<Persistence>);

impl Drop for SaveGuard {
    fn drop(&mut self) {
        self.0.in_progress.store(false, Ordering::Release);
        self.0.finished.send_replace(());
    }
}

/// Writes a versioned snapshot and CRC32 checksum to `w`.
pub fn encode<W: Write>(
    entries: &[(Bytes, Bytes, Option<SystemTime>)],
    mut w: W,
) -> Result<(), PersistError> {
    let created_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64;
    let mut hasher = Hasher::new();
    let mut header = [0u8; 16];
    header[..4].copy_from_slice(MAGIC);
    header[4..8].copy_from_slice(&VERSION.to_be_bytes());
    header[8..].copy_from_slice(&created_ms.to_be_bytes());
    write_hashed(&mut w, &mut hasher, &header)?;

    for (key, value, expires_at) in entries {
        if key.len() > MAX_FIELD_SIZE || value.len() > MAX_FIELD_SIZE {
            return Err(PersistError::Corrupt);
        }
        let key_len = u32::try_from(key.len()).map_err(|_| PersistError::Corrupt)?;
        let value_len = u32::try_from(value.len()).map_err(|_| PersistError::Corrupt)?;
        write_hashed(&mut w, &mut hasher, &[RECORD])?;
        write_hashed(&mut w, &mut hasher, &key_len.to_be_bytes())?;
        write_hashed(&mut w, &mut hasher, key)?;
        write_hashed(&mut w, &mut hasher, &value_len.to_be_bytes())?;
        write_hashed(&mut w, &mut hasher, value)?;
        let expires_ms = match expires_at {
            None => -1,
            Some(at) => unix_millis(*at)?,
        };
        write_hashed(&mut w, &mut hasher, &expires_ms.to_be_bytes())?;
    }

    let count = u64::try_from(entries.len()).map_err(|_| PersistError::Corrupt)?;
    write_hashed(&mut w, &mut hasher, &[TRAILER])?;
    write_hashed(&mut w, &mut hasher, &count.to_be_bytes())?;
    w.write_all(&hasher.finalize().to_be_bytes())?;
    Ok(())
}

/// Decodes a snapshot, validating its complete record stream and trailer.
pub fn decode<R: Read>(mut r: R) -> Result<Vec<(Bytes, Bytes, Option<SystemTime>)>, PersistError> {
    let mut hasher = Hasher::new();
    let mut header = [0u8; 16];
    read_hashed(&mut r, &mut hasher, &mut header)?;
    if &header[..4] != MAGIC {
        return Err(PersistError::BadMagic);
    }
    let version = u32::from_be_bytes(header[4..8].try_into().expect("fixed header"));
    if version != VERSION {
        return Err(PersistError::UnsupportedVersion(version));
    }

    let mut entries = Vec::new();
    loop {
        let mut tag = [0u8; 1];
        read_hashed(&mut r, &mut hasher, &mut tag)?;
        match tag[0] {
            RECORD => {
                let key_len = read_len(&mut r, &mut hasher)?;
                let mut key = vec![0; key_len];
                read_hashed(&mut r, &mut hasher, &mut key)?;
                let value_len = read_len(&mut r, &mut hasher)?;
                let mut value = vec![0; value_len];
                read_hashed(&mut r, &mut hasher, &mut value)?;
                let mut expiry = [0u8; 8];
                read_hashed(&mut r, &mut hasher, &mut expiry)?;
                let expires_at = match i64::from_be_bytes(expiry) {
                    -1 => None,
                    ms if ms < 0 => return Err(PersistError::Corrupt),
                    ms => Some(
                        UNIX_EPOCH
                            .checked_add(Duration::from_millis(ms as u64))
                            .ok_or(PersistError::Corrupt)?,
                    ),
                };
                entries.push((Bytes::from(key), Bytes::from(value), expires_at));
            }
            TRAILER => break,
            _ => return Err(PersistError::Corrupt),
        }
    }

    let mut count = [0u8; 8];
    read_hashed(&mut r, &mut hasher, &mut count)?;
    let expected_count = u64::from_be_bytes(count);
    let mut checksum = [0u8; 4];
    read_exact(&mut r, &mut checksum)?;
    if u32::from_be_bytes(checksum) != hasher.finalize() {
        return Err(PersistError::Checksum);
    }
    if expected_count != entries.len() as u64 {
        return Err(PersistError::CountMismatch);
    }

    let mut trailing = [0u8; 1];
    match r.read(&mut trailing) {
        Ok(0) => {}
        Ok(_) => return Err(PersistError::Corrupt),
        Err(e) => return Err(PersistError::Io(e)),
    }
    Ok(entries)
}

fn unix_millis(time: SystemTime) -> Result<i64, PersistError> {
    let millis = time
        .duration_since(UNIX_EPOCH)
        .map_err(|_| PersistError::Corrupt)?
        .as_millis();
    i64::try_from(millis).map_err(|_| PersistError::Corrupt)
}

fn read_len<R: Read>(r: &mut R, hasher: &mut Hasher) -> Result<usize, PersistError> {
    let mut bytes = [0u8; 4];
    read_hashed(r, hasher, &mut bytes)?;
    let len = u32::from_be_bytes(bytes) as usize;
    if len > MAX_FIELD_SIZE {
        return Err(PersistError::Corrupt);
    }
    Ok(len)
}

fn write_hashed<W: Write>(w: &mut W, hasher: &mut Hasher, bytes: &[u8]) -> io::Result<()> {
    w.write_all(bytes)?;
    hasher.update(bytes);
    Ok(())
}

fn read_hashed<R: Read>(
    r: &mut R,
    hasher: &mut Hasher,
    bytes: &mut [u8],
) -> Result<(), PersistError> {
    read_exact(r, bytes)?;
    hasher.update(bytes);
    Ok(())
}

fn read_exact<R: Read>(r: &mut R, bytes: &mut [u8]) -> Result<(), PersistError> {
    r.read_exact(bytes).map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            PersistError::Truncated
        } else {
            PersistError::Io(e)
        }
    })
}

fn write_dump(
    dir: &Path,
    entries: &[(Bytes, Bytes, Option<SystemTime>)],
) -> Result<u64, PersistError> {
    let temp = dir.join("dump.kvd.tmp");
    let dump = dir.join("dump.kvd");
    let mut file = File::create(&temp)?;
    {
        let mut writer = BufWriter::new(&mut file);
        encode(entries, &mut writer)?;
        writer.flush()?;
    }
    file.sync_all()?;
    let bytes = file.metadata()?.len();
    drop(file);
    fs::rename(temp, dump)?;
    sync_dir(dir)?;
    Ok(bytes)
}

fn rename_corrupt(dir: &Path, dump: &Path) -> Result<(), PersistError> {
    let base = unix_millis(SystemTime::now()).unwrap_or_default().max(0) as u64;
    for suffix in 0..u64::MAX {
        let stamp = base.checked_add(suffix).ok_or(PersistError::Corrupt)?;
        let target = dir.join(format!("dump.kvd.corrupt-{stamp}"));
        match fs::symlink_metadata(&target) {
            Ok(_) => continue,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                fs::rename(dump, target)?;
                return sync_dir(dir).map_err(PersistError::Io);
            }
            Err(e) => return Err(e.into()),
        }
    }
    Err(PersistError::Corrupt)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

fn unix_seconds(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn elapsed_us(duration: Duration) -> u64 {
    duration.as_micros().min(u64::MAX as u128) as u64
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use proptest::prelude::*;

    use super::*;
    use crate::store::{Eviction, Ttl};

    #[test]
    fn roundtrip_preserves_empty_binary_and_expiring_entries() {
        let entries = vec![
            (Bytes::new(), Bytes::new(), None),
            (
                Bytes::from_static(b"\0\xffkey"),
                Bytes::from_static(b"\xff\0value"),
                Some(UNIX_EPOCH + Duration::from_millis(123_456)),
            ),
        ];
        let mut dump = Vec::new();
        encode(&entries, &mut dump).unwrap();
        assert_eq!(decode(Cursor::new(dump)).unwrap(), entries);
    }

    proptest! {
        #[test]
        fn random_snapshots_roundtrip(
            records in prop::collection::vec(
                (
                    prop::collection::vec(any::<u8>(), 0..32),
                    prop::collection::vec(any::<u8>(), 0..96),
                    prop::option::of(0u64..1_000_000_000),
                ),
                0..32,
            )
        ) {
            let entries: Vec<_> = records.into_iter().map(|(key, value, expiry)| {
                (
                    Bytes::from(key),
                    Bytes::from(value),
                    expiry.map(|ms| UNIX_EPOCH + Duration::from_millis(ms)),
                )
            }).collect();
            let mut dump = Vec::new();
            encode(&entries, &mut dump).unwrap();
            prop_assert_eq!(decode(Cursor::new(dump)).unwrap(), entries);
        }
    }

    #[test]
    fn every_single_byte_flip_and_truncation_is_rejected() {
        let entries = vec![
            (Bytes::from_static(b"a"), Bytes::from_static(b"one"), None),
            (
                Bytes::from_static(b"b"),
                Bytes::from_static(b"two"),
                Some(UNIX_EPOCH + Duration::from_secs(10)),
            ),
        ];
        let mut dump = Vec::new();
        encode(&entries, &mut dump).unwrap();
        for index in 0..dump.len() {
            let mut flipped = dump.clone();
            flipped[index] ^= 1;
            assert!(
                decode(Cursor::new(flipped)).is_err(),
                "byte flip at offset {index} was accepted"
            );
        }
        for length in 0..dump.len() {
            assert!(
                decode(Cursor::new(&dump[..length])).is_err(),
                "truncation at length {length} was accepted"
            );
        }
    }

    #[test]
    fn oversized_record_length_is_corrupt() {
        let mut dump = Vec::from(&b"KVD\0"[..]);
        dump.extend_from_slice(&VERSION.to_be_bytes());
        dump.extend_from_slice(&0u64.to_be_bytes());
        dump.push(RECORD);
        dump.extend_from_slice(&((MAX_FIELD_SIZE as u32) + 1).to_be_bytes());
        assert!(matches!(
            decode(Cursor::new(dump)),
            Err(PersistError::Corrupt)
        ));
    }

    #[test]
    fn expired_keys_are_dropped_and_counted_on_load() {
        let dir = std::env::temp_dir().join(format!(
            "rhcs-persist-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let wall_now = SystemTime::now();
        let entries = vec![
            (
                Bytes::from_static(b"expired"),
                Bytes::from_static(b"old"),
                Some(wall_now - Duration::from_secs(1)),
            ),
            (
                Bytes::from_static(b"live"),
                Bytes::from_static(b"new"),
                Some(wall_now + Duration::from_secs(60)),
            ),
        ];
        let mut file = File::create(dir.join("dump.kvd")).unwrap();
        encode(&entries, &mut file).unwrap();
        file.sync_all().unwrap();

        let store = Store::with_limits(1, 1, Eviction::NoEviction);
        let persistence = Persistence::open(&dir, &store, false).unwrap();
        assert_eq!(store.len(), 1);
        assert_eq!(store.expired_total(), 1);
        assert_eq!(
            store.get(b"live", Instant::now()),
            Some(Bytes::from_static(b"new"))
        );
        match store.ttl(b"live", Instant::now()) {
            Ttl::Expires(ttl) => assert!(ttl > Duration::from_secs(50)),
            ttl => panic!("unexpected TTL {ttl:?}"),
        }
        assert!(store.used_memory() > store.maxmemory());
        assert!(persistence.last_save_time() > 0);
        fs::remove_dir_all(dir).unwrap();
    }
}
