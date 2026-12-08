use std::collections::{HashMap, VecDeque};
use std::fs;
use std::sync::atomic::{
    AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering::Relaxed,
};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use parking_lot::Mutex;
use sha1::{Digest, Sha1};
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PauseMode {
    #[default]
    None,
    Write,
    All,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PauseState {
    pub mode: PauseMode,
    pub until: Option<tokio::time::Instant>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum UnblockReason {
    #[default]
    None,
    Timeout,
    Error,
}

#[derive(Clone, Debug, Default)]
pub struct ClientSnapshot {
    pub name: Option<String>,
    pub cmd: String,
    pub last_command_at: Option<Instant>,
    pub flags: String,
    pub role_flag: Option<char>,
    pub db: usize,
    pub sub: usize,
    pub psub: usize,
    pub ssub: usize,
    pub multi: usize,
    pub watch: usize,
    pub blocked: bool,
    pub tracking: bool,
    pub no_evict: bool,
    pub readonly: bool,
    pub user: String,
    pub redir: i64,
    pub resp: u8,
    pub lib_name: Option<String>,
    pub lib_ver: Option<String>,
}

pub struct ClientStateUpdate {
    pub multi_count: Option<usize>,
    pub watch_count: usize,
    pub sub: usize,
    pub psub: usize,
    pub ssub: usize,
    pub tracking: bool,
    pub no_evict: bool,
    pub readonly: bool,
    pub resp3: bool,
}

pub struct CommandRecord<'a> {
    pub id: Option<usize>,
    pub usec: u64,
    pub failed: bool,
    pub rejected: bool,
    pub error_prefixes: &'a [String],
    pub args: &'a [Bytes],
    pub entry: Option<&'a ClientEntry>,
}

pub struct ClientEntry {
    pub id: u64,
    pub addr: String,
    pub laddr: String,
    pub fd: i64,
    pub connected_at: Instant,
    pub kill: watch::Sender<bool>,
    pub unblock: watch::Sender<UnblockReason>,
    metadata: Mutex<ClientMetadata>,
    flags: AtomicU32,
    role_flag: AtomicU8,
    db: AtomicUsize,
    sub: AtomicUsize,
    psub: AtomicUsize,
    ssub: AtomicUsize,
    multi: AtomicUsize,
    watch: AtomicUsize,
    last_command_id: AtomicUsize,
    last_command_elapsed_ns: AtomicU64,
    last_command_other: Mutex<String>,
    blocked: AtomicBool,
}

#[derive(Default)]
struct ClientMetadata {
    name: Option<String>,
    user: String,
    lib_name: Option<String>,
    lib_ver: Option<String>,
}

impl ClientEntry {
    pub fn new(id: u64, addr: String, laddr: String, fd: i64) -> Arc<ClientEntry> {
        let (kill, _) = watch::channel(false);
        let (unblock, _) = watch::channel(UnblockReason::None);
        Arc::new(ClientEntry {
            id,
            addr,
            laddr,
            fd,
            connected_at: Instant::now(),
            kill,
            unblock,
            metadata: Mutex::new(ClientMetadata {
                user: "default".to_owned(),
                ..ClientMetadata::default()
            }),
            flags: AtomicU32::new(0),
            role_flag: AtomicU8::new(0),
            db: AtomicUsize::new(0),
            sub: AtomicUsize::new(0),
            psub: AtomicUsize::new(0),
            ssub: AtomicUsize::new(0),
            multi: AtomicUsize::new(usize::MAX),
            watch: AtomicUsize::new(0),
            last_command_id: AtomicUsize::new(usize::MAX),
            last_command_elapsed_ns: AtomicU64::new(0),
            last_command_other: Mutex::new("NULL".to_owned()),
            blocked: AtomicBool::new(false),
        })
    }

    pub fn snapshot(&self) -> ClientSnapshot {
        let metadata = self.metadata.lock();
        let flags = self.flags.load(Relaxed);
        let role_flag = self.role_flag.load(Relaxed);
        let sub = self.sub.load(Relaxed);
        let psub = self.psub.load(Relaxed);
        let ssub = self.ssub.load(Relaxed);
        let mut flag_text = String::new();
        if role_flag != 0 {
            flag_text.push(char::from(role_flag));
        } else if sub > 0 || psub > 0 || ssub > 0 {
            flag_text.push('P');
        } else {
            flag_text.push('N');
        }
        for (mask, flag) in [
            (CLIENT_MULTI, 'x'),
            (CLIENT_BLOCKED, 'b'),
            (CLIENT_TRACKING, 't'),
            (CLIENT_READONLY, 'r'),
            (CLIENT_NO_EVICT, 'e'),
        ] {
            if flags & mask != 0 {
                flag_text.push(flag);
            }
        }
        let cmd_id = self.last_command_id.load(Relaxed);
        let cmd = if let Some(name) = crate::acl::COMMANDS.get(cmd_id) {
            (*name).to_owned()
        } else {
            self.last_command_other.lock().clone()
        };
        let elapsed = self.last_command_elapsed_ns.load(Relaxed);
        ClientSnapshot {
            name: metadata.name.clone(),
            cmd,
            last_command_at: (elapsed != 0)
                .then(|| self.connected_at + Duration::from_nanos(elapsed)),
            flags: flag_text,
            role_flag: (role_flag != 0).then(|| char::from(role_flag)),
            db: self.db.load(Relaxed),
            sub,
            psub,
            ssub,
            multi: self.multi.load(Relaxed),
            watch: self.watch.load(Relaxed),
            blocked: flags & CLIENT_BLOCKED != 0,
            tracking: flags & CLIENT_TRACKING != 0,
            no_evict: flags & CLIENT_NO_EVICT != 0,
            readonly: flags & CLIENT_READONLY != 0,
            user: metadata.user.clone(),
            redir: -1,
            resp: if flags & CLIENT_RESP3 == 0 { 2 } else { 3 },
            lib_name: metadata.lib_name.clone(),
            lib_ver: metadata.lib_ver.clone(),
        }
    }

    pub fn set_name(&self, name: Option<String>) {
        self.metadata.lock().name = name;
    }

    pub fn set_user(&self, user: String) {
        self.metadata.lock().user = user;
    }

    pub fn set_library(&self, name: Option<String>, version: Option<String>) {
        let mut metadata = self.metadata.lock();
        if let Some(name) = name {
            metadata.lib_name = Some(name);
        }
        if let Some(version) = version {
            metadata.lib_ver = Some(version);
        }
    }

    pub fn set_role_flag(&self, flag: Option<char>) {
        self.role_flag
            .store(flag.map_or(0, |flag| flag as u8), Relaxed);
    }

    pub fn sync_state(&self, state: ClientStateUpdate) {
        let mut flags = 0;
        flags |= u32::from(state.multi_count.is_some()) * CLIENT_MULTI;
        flags |= u32::from(self.blocked.load(Relaxed)) * CLIENT_BLOCKED;
        flags |= u32::from(state.tracking) * CLIENT_TRACKING;
        flags |= u32::from(state.readonly) * CLIENT_READONLY;
        flags |= u32::from(state.no_evict) * CLIENT_NO_EVICT;
        flags |= u32::from(state.resp3) * CLIENT_RESP3;
        self.flags.store(flags, Relaxed);
        self.multi
            .store(state.multi_count.unwrap_or(usize::MAX), Relaxed);
        self.watch.store(state.watch_count, Relaxed);
        self.sub.store(state.sub, Relaxed);
        self.psub.store(state.psub, Relaxed);
        self.ssub.store(state.ssub, Relaxed);
    }

    pub fn mark_command(&self, id: Option<usize>, name: &[u8], started: Instant) {
        let elapsed = started
            .saturating_duration_since(self.connected_at)
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        self.last_command_elapsed_ns.store(elapsed, Relaxed);
        if let Some(id) = id {
            self.last_command_id.store(id, Relaxed);
        } else {
            self.last_command_id.store(usize::MAX, Relaxed);
            let mut other = self.last_command_other.lock();
            other.clear();
            other.extend(
                name.iter()
                    .map(|byte| char::from(byte.to_ascii_lowercase())),
            );
        }
    }

    pub fn set_blocked(&self, blocked: bool) {
        self.blocked.store(blocked, Relaxed);
        if blocked {
            self.flags.fetch_or(CLIENT_BLOCKED, Relaxed);
        } else {
            self.flags.fetch_and(!CLIENT_BLOCKED, Relaxed);
        }
        if !blocked {
            self.unblock.send_replace(UnblockReason::None);
        }
    }

    pub fn kill(&self) {
        self.kill.send_replace(true);
    }

    pub fn unblock(&self, reason: UnblockReason) -> bool {
        if !self.blocked.load(Relaxed) {
            return false;
        }
        self.unblock.send_replace(reason);
        true
    }
}

const CLIENT_MULTI: u32 = 1 << 0;
const CLIENT_BLOCKED: u32 = 1 << 1;
const CLIENT_TRACKING: u32 = 1 << 2;
const CLIENT_READONLY: u32 = 1 << 3;
const CLIENT_NO_EVICT: u32 = 1 << 4;
const CLIENT_RESP3: u32 = 1 << 5;

#[derive(Default)]
struct CommandCounters {
    calls: AtomicU64,
    usec: AtomicU64,
    rejected: AtomicU64,
    failed: AtomicU64,
}

#[derive(Clone, Debug)]
pub struct SlowLogEntry {
    pub id: u64,
    pub timestamp: u64,
    pub usec: u64,
    pub argv: Vec<String>,
    pub addr: String,
    pub name: String,
}

pub struct Introspection {
    clients: Mutex<HashMap<u64, Arc<ClientEntry>>>,
    commands: Box<[CommandCounters]>,
    errors: Mutex<HashMap<String, u64>>,
    slowlog: Mutex<VecDeque<SlowLogEntry>>,
    next_slowlog_id: AtomicU64,
    slowlog_threshold_usec: AtomicI64,
    slowlog_max_len: AtomicUsize,
    pub max_clients: AtomicUsize,
    timeout_millis: AtomicU64,
    pub port: AtomicUsize,
    pub cluster_enabled: AtomicBool,
    bind: Mutex<String>,
    pause: watch::Sender<PauseState>,
    started_at: Instant,
    run_id: String,
}

impl Default for Introspection {
    fn default() -> Self {
        let mut hasher = Sha1::new();
        hasher.update(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
                .to_le_bytes(),
        );
        hasher.update(std::process::id().to_le_bytes());
        let run_id = format!("{:x}", hasher.finalize());
        let (pause, _) = watch::channel(PauseState::default());
        Introspection {
            clients: Mutex::new(HashMap::new()),
            commands: (0..crate::acl::COMMANDS.len())
                .map(|_| CommandCounters::default())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            errors: Mutex::new(HashMap::new()),
            slowlog: Mutex::new(VecDeque::new()),
            next_slowlog_id: AtomicU64::new(0),
            slowlog_threshold_usec: AtomicI64::new(10_000),
            slowlog_max_len: AtomicUsize::new(128),
            max_clients: AtomicUsize::new(10_000),
            timeout_millis: AtomicU64::new(u64::MAX),
            port: AtomicUsize::new(0),
            cluster_enabled: AtomicBool::new(false),
            bind: Mutex::new("127.0.0.1".to_owned()),
            pause,
            started_at: Instant::now(),
            run_id,
        }
    }
}

impl Introspection {
    pub fn configure(
        &self,
        port: u16,
        bind: String,
        cluster_enabled: bool,
        max_clients: usize,
        idle_timeout: Option<Duration>,
    ) {
        self.port.store(port as usize, Relaxed);
        *self.bind.lock() = bind;
        self.cluster_enabled.store(cluster_enabled, Relaxed);
        self.max_clients.store(max_clients, Relaxed);
        self.timeout_millis.store(
            idle_timeout.map_or(u64::MAX, |timeout| {
                timeout.as_millis().min(u64::MAX as u128) as u64
            }),
            Relaxed,
        );
    }

    pub fn register_client(
        &self,
        id: u64,
        addr: String,
        laddr: String,
        fd: i64,
    ) -> Arc<ClientEntry> {
        let entry = ClientEntry::new(id, addr, laddr, fd);
        self.clients.lock().insert(id, entry.clone());
        entry
    }

    pub fn unregister_client(&self, id: u64) {
        self.clients.lock().remove(&id);
    }

    pub fn client(&self, id: u64) -> Option<Arc<ClientEntry>> {
        self.clients.lock().get(&id).cloned()
    }

    pub fn clients(&self) -> Vec<Arc<ClientEntry>> {
        self.clients.lock().values().cloned().collect()
    }

    pub fn connected_clients(&self) -> usize {
        self.clients.lock().len()
    }

    pub fn command_id(name: &[u8]) -> Option<usize> {
        static IDS: std::sync::OnceLock<HashMap<String, usize>> = std::sync::OnceLock::new();
        let ids = IDS.get_or_init(|| {
            crate::acl::COMMANDS
                .iter()
                .enumerate()
                .map(|(id, name)| (name.to_ascii_uppercase(), id))
                .collect()
        });
        if name.len() > 32 {
            return None;
        }
        let mut normalized = [0u8; 32];
        normalized[..name.len()].copy_from_slice(name);
        normalized[..name.len()].make_ascii_uppercase();
        let text = std::str::from_utf8(&normalized[..name.len()]).ok()?;
        ids.get(text).copied()
    }

    pub fn record_command(&self, record: CommandRecord<'_>) {
        let CommandRecord {
            id,
            usec,
            failed,
            rejected,
            error_prefixes,
            args,
            entry,
        } = record;
        if let Some(counter) = id.and_then(|id| self.commands.get(id)) {
            counter.calls.fetch_add(1, Relaxed);
            counter.usec.fetch_add(usec, Relaxed);
            if failed {
                counter.failed.fetch_add(1, Relaxed);
            }
            if rejected {
                counter.rejected.fetch_add(1, Relaxed);
            }
        }
        if !error_prefixes.is_empty() {
            let mut errors = self.errors.lock();
            for prefix in error_prefixes {
                *errors.entry(prefix.clone()).or_default() += 1;
            }
        }
        let threshold = self.slowlog_threshold_usec.load(Relaxed);
        if threshold < 0 || usec < threshold as u64 {
            return;
        }
        let max_len = self.slowlog_max_len.load(Relaxed);
        if max_len == 0 {
            return;
        }
        let mut argv = args
            .iter()
            .take(32)
            .map(|arg| truncate_arg(&String::from_utf8_lossy(arg)))
            .collect::<Vec<_>>();
        if args.len() > 32 {
            argv.truncate(32);
        }
        let state = entry.map(ClientEntry::snapshot).unwrap_or_default();
        let entry = SlowLogEntry {
            id: self.next_slowlog_id.fetch_add(1, Relaxed),
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            usec,
            argv,
            addr: entry.map_or_else(|| "127.0.0.1:0".to_owned(), |entry| entry.addr.clone()),
            name: state.name.unwrap_or_default(),
        };
        let mut slowlog = self.slowlog.lock();
        slowlog.push_front(entry);
        slowlog.truncate(max_len);
    }

    pub fn command_stats(&self) -> Vec<(&'static str, u64, u64, u64, u64)> {
        crate::acl::COMMANDS
            .iter()
            .zip(self.commands.iter())
            .filter_map(|(name, counter)| {
                let calls = counter.calls.load(Relaxed);
                (calls != 0).then(|| {
                    (
                        *name,
                        calls,
                        counter.usec.load(Relaxed),
                        counter.rejected.load(Relaxed),
                        counter.failed.load(Relaxed),
                    )
                })
            })
            .collect()
    }

    pub fn error_stats(&self) -> Vec<(String, u64)> {
        let mut errors = self
            .errors
            .lock()
            .iter()
            .map(|(name, count)| (name.clone(), *count))
            .collect::<Vec<_>>();
        errors.sort_by(|left, right| left.0.cmp(&right.0));
        errors
    }

    pub fn slowlog_len(&self) -> usize {
        self.slowlog.lock().len()
    }

    pub fn slowlog_get(&self, count: usize) -> Vec<SlowLogEntry> {
        self.slowlog.lock().iter().take(count).cloned().collect()
    }

    pub fn slowlog_reset(&self) {
        self.slowlog.lock().clear();
    }

    pub fn reset_stats(&self) {
        for counter in self.commands.iter() {
            counter.calls.store(0, Relaxed);
            counter.usec.store(0, Relaxed);
            counter.rejected.store(0, Relaxed);
            counter.failed.store(0, Relaxed);
        }
        self.errors.lock().clear();
        self.slowlog_reset();
    }

    pub fn slowlog_threshold_usec(&self) -> i64 {
        self.slowlog_threshold_usec.load(Relaxed)
    }

    pub fn set_slowlog_threshold_usec(&self, value: i64) {
        self.slowlog_threshold_usec.store(value, Relaxed);
    }

    pub fn slowlog_max_len(&self) -> usize {
        self.slowlog_max_len.load(Relaxed)
    }

    pub fn set_slowlog_max_len(&self, value: usize) {
        self.slowlog_max_len.store(value, Relaxed);
        self.slowlog.lock().truncate(value);
    }

    pub fn timeout_millis(&self) -> Option<u64> {
        match self.timeout_millis.load(Relaxed) {
            u64::MAX => None,
            timeout => Some(timeout),
        }
    }

    pub fn set_timeout_millis(&self, timeout: Option<u64>) {
        self.timeout_millis
            .store(timeout.unwrap_or(u64::MAX), Relaxed);
    }

    pub fn set_max_clients(&self, max_clients: usize) {
        self.max_clients.store(max_clients, Relaxed);
    }

    pub fn bind(&self) -> String {
        self.bind.lock().clone()
    }

    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub fn uptime(&self) -> Duration {
        self.started_at.elapsed()
    }

    pub fn set_pause(&self, timeout: Duration, mode: PauseMode) {
        self.pause.send_replace(PauseState {
            mode,
            until: (!timeout.is_zero())
                .then(|| tokio::time::Instant::now().checked_add(timeout))
                .flatten(),
        });
    }

    pub fn unpause(&self) {
        self.pause.send_replace(PauseState::default());
    }

    pub fn pause_receiver(&self) -> watch::Receiver<PauseState> {
        self.pause.subscribe()
    }

    pub fn paused_for(&self, args: &[Bytes], state: PauseState) -> bool {
        if state
            .until
            .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
        {
            return false;
        }
        if args
            .first()
            .is_some_and(|name| name.eq_ignore_ascii_case(b"CLIENT"))
            && args.get(1).is_some_and(|sub| {
                sub.eq_ignore_ascii_case(b"PAUSE") || sub.eq_ignore_ascii_case(b"UNPAUSE")
            })
        {
            return false;
        }
        match state.mode {
            PauseMode::None => false,
            PauseMode::All => true,
            PauseMode::Write => args.first().is_some_and(|name| {
                crate::acl::is_write_command(name)
                    || name.eq_ignore_ascii_case(b"PUBLISH")
                    || name.eq_ignore_ascii_case(b"EVAL")
                    || name.eq_ignore_ascii_case(b"EVALSHA")
            }),
        }
    }

    pub fn paused_for_transaction(
        &self,
        args: &[Bytes],
        queued_commands: &[Vec<Bytes>],
        state: PauseState,
    ) -> bool {
        self.paused_for(args, state)
            || (state.mode == PauseMode::Write
                && args
                    .first()
                    .is_some_and(|name| name.eq_ignore_ascii_case(b"EXEC"))
                && queued_commands
                    .iter()
                    .any(|command| self.paused_for(command, state)))
    }

    pub async fn wait_unpaused(
        &self,
        args: &[Bytes],
        queued_commands: &[Vec<Bytes>],
        receiver: &mut watch::Receiver<PauseState>,
    ) {
        loop {
            let state = *receiver.borrow_and_update();
            if !self.paused_for_transaction(args, queued_commands, state) {
                return;
            }
            if let Some(deadline) = state.until {
                tokio::select! {
                    _ = receiver.changed() => {}
                    _ = tokio::time::sleep_until(deadline) => {}
                }
            } else if receiver.changed().await.is_err() {
                return;
            }
        }
    }

    pub fn active_pause(&self) -> PauseMode {
        let state = *self.pause.borrow();
        if state
            .until
            .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
        {
            PauseMode::None
        } else {
            state.mode
        }
    }

    pub fn stats_reset_metrics(&self, metrics: &crate::metrics::Metrics) {
        metrics.commands_total.store(0, Relaxed);
        metrics.command_errors_total.store(0, Relaxed);
        metrics.protocol_errors_total.store(0, Relaxed);
        metrics.connections_total.store(0, Relaxed);
        metrics.connections_rejected.store(0, Relaxed);
        metrics.bytes_read_total.store(0, Relaxed);
        metrics.bytes_written_total.store(0, Relaxed);
        metrics.batches_total.store(0, Relaxed);
    }
}

fn truncate_arg(value: &str) -> String {
    const MAX_BYTES: usize = 128;
    if value.len() <= MAX_BYTES {
        return value.to_owned();
    }
    let mut end = MAX_BYTES.saturating_sub(3);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &value[..end])
}

pub fn cpu_times_seconds() -> (f64, f64) {
    #[cfg(target_os = "linux")]
    {
        if let Ok(stat) = fs::read_to_string("/proc/self/stat") {
            if let Some(end) = stat.rfind(')') {
                let fields = stat[end + 2..].split_whitespace().collect::<Vec<_>>();
                if fields.len() > 12 {
                    let user = fields[11].parse::<u64>().unwrap_or(0);
                    let system = fields[12].parse::<u64>().unwrap_or(0);
                    let ticks = 100.0;
                    return (system as f64 / ticks, user as f64 / ticks);
                }
            }
        }
    }
    (0.0, 0.0)
}

pub fn human_bytes(bytes: usize) -> String {
    const UNITS: [&str; 6] = ["B", "K", "M", "G", "T", "P"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes}B")
    } else {
        format!("{value:.2}{}B", UNITS[unit])
    }
}
