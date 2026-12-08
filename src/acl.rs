use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use tokio::sync::watch;

const READ: u32 = 1 << 0;
const WRITE: u32 = 1 << 1;
const KEYSPACE: u32 = 1 << 2;
const STRING: u32 = 1 << 3;
const HASH: u32 = 1 << 4;
const LIST: u32 = 1 << 5;
const SORTEDSET: u32 = 1 << 6;
const STREAM: u32 = 1 << 7;
const TRANSACTION: u32 = 1 << 8;
const CONNECTION: u32 = 1 << 9;
const ADMIN: u32 = 1 << 10;
const DANGEROUS: u32 = 1 << 11;
const FAST: u32 = 1 << 12;
const SLOW: u32 = 1 << 13;
const BLOCKING: u32 = 1 << 14;
const PUBSUB: u32 = 1 << 15;
const SET: u32 = 1 << 16;
const BITMAP: u32 = 1 << 17;
const HYPERLOGLOG: u32 = 1 << 18;
const GEO: u32 = 1 << 19;
const SCRIPTING: u32 = 1 << 20;

pub const CATEGORIES: &[(&str, u32)] = &[
    ("keyspace", KEYSPACE),
    ("read", READ),
    ("write", WRITE),
    ("set", SET),
    ("sortedset", SORTEDSET),
    ("list", LIST),
    ("hash", HASH),
    ("string", STRING),
    ("bitmap", BITMAP),
    ("hyperloglog", HYPERLOGLOG),
    ("geo", GEO),
    ("stream", STREAM),
    ("pubsub", PUBSUB),
    ("admin", ADMIN),
    ("fast", FAST),
    ("slow", SLOW),
    ("blocking", BLOCKING),
    ("dangerous", DANGEROUS),
    ("connection", CONNECTION),
    ("transaction", TRANSACTION),
    ("scripting", SCRIPTING),
];

pub const COMMANDS: &[&str] = &[
    "acl",
    "asking",
    "auth",
    "append",
    "bgrewriteaof",
    "bgsave",
    "bitcount",
    "bitfield",
    "bitfield_ro",
    "bitop",
    "bitpos",
    "blmove",
    "blmpop",
    "blpop",
    "brpop",
    "bzmpop",
    "bzpopmax",
    "bzpopmin",
    "client",
    "client|caching",
    "client|getname",
    "client|getredir",
    "client|help",
    "client|id",
    "client|info",
    "client|kill",
    "client|list",
    "client|no-evict",
    "client|no-touch",
    "client|pause",
    "client|reply",
    "client|setinfo",
    "client|setname",
    "client|tracking",
    "client|trackinginfo",
    "client|unblock",
    "client|unpause",
    "cluster",
    "command",
    "config",
    "config|get",
    "config|help",
    "config|resetstat",
    "config|rewrite",
    "config|set",
    "dbsize",
    "decr",
    "debug",
    "decrby",
    "del",
    "discard",
    "dump",
    "echo",
    "eval",
    "eval_ro",
    "evalsha",
    "evalsha_ro",
    "exec",
    "exists",
    "expire",
    "expiretime",
    "flushall",
    "flushdb",
    "get",
    "getbit",
    "getdel",
    "getex",
    "getrange",
    "getset",
    "hello",
    "hdel",
    "hexists",
    "hget",
    "hgetall",
    "hkeys",
    "hlen",
    "hmget",
    "hset",
    "hsetnx",
    "hscan",
    "hstrlen",
    "hvals",
    "hincrby",
    "hincrbyfloat",
    "hrandfield",
    "incr",
    "incrby",
    "incrbyfloat",
    "info",
    "lastsave",
    "lcs",
    "lindex",
    "linsert",
    "llen",
    "lmove",
    "lmpop",
    "lpop",
    "lpos",
    "lpush",
    "lpushx",
    "lrange",
    "lrem",
    "lset",
    "ltrim",
    "mget",
    "migrate",
    "multi",
    "mset",
    "msetnx",
    "object",
    "pfadd",
    "pfcount",
    "pfdebug",
    "pfmerge",
    "persist",
    "pexpire",
    "pexpiretime",
    "ping",
    "psetex",
    "psubscribe",
    "psync",
    "publish",
    "pubsub",
    "punsubscribe",
    "pttl",
    "quit",
    "readonly",
    "readwrite",
    "rename",
    "renamenx",
    "replicaof",
    "restore",
    "reset",
    "role",
    "rpop",
    "rpush",
    "rpushx",
    "scan",
    "scard",
    "sadd",
    "save",
    "script",
    "select",
    "set",
    "setbit",
    "setex",
    "setnx",
    "setrange",
    "strlen",
    "substr",
    "sdiff",
    "sdiffstore",
    "sinter",
    "sintercard",
    "sinterstore",
    "sismember",
    "smembers",
    "smismember",
    "slowlog",
    "slowlog|get",
    "slowlog|help",
    "slowlog|len",
    "slowlog|reset",
    "smove",
    "spop",
    "srandmember",
    "srem",
    "sort",
    "sort_ro",
    "sunion",
    "sunionstore",
    "subscribe",
    "sscan",
    "zscan",
    "ttl",
    "type",
    "touch",
    "unlink",
    "unwatch",
    "unsubscribe",
    "wait",
    "watch",
    "xack",
    "xadd",
    "xautoclaim",
    "xclaim",
    "xdel",
    "xgroup",
    "xinfo",
    "xlen",
    "xpending",
    "xrange",
    "xread",
    "xreadgroup",
    "replconf",
    "slaveof",
    "xrevrange",
    "xtrim",
    "zadd",
    "zcard",
    "zcount",
    "zdiff",
    "zdiffstore",
    "zinter",
    "zintercard",
    "zinterstore",
    "zlexcount",
    "zincrby",
    "zmscore",
    "zmpop",
    "zpopmax",
    "zpopmin",
    "zrange",
    "zrangebylex",
    "zrangebyscore",
    "zrangestore",
    "zrandmember",
    "zrank",
    "zrem",
    "zremrangebylex",
    "zremrangebyrank",
    "zremrangebyscore",
    "zrevrange",
    "zrevrangebylex",
    "zrevrangebyscore",
    "zrevrank",
    "zscore",
    "zunion",
    "zunionstore",
    "zscan",
];

const OBJECT_SUBCOMMANDS: &[&str] = &[
    "object|encoding",
    "object|freq",
    "object|help",
    "object|idletime",
    "object|refcount",
];

#[derive(Clone, Debug)]
pub struct KeyPattern {
    pub pattern: Vec<u8>,
    pub access: u8,
}

const KEY_READ: u8 = 1;
const KEY_WRITE: u8 = 2;

#[derive(Clone, Debug)]
pub struct UserView {
    pub enabled: bool,
    pub nopass: bool,
    pub sanitize_payload: bool,
    pub passwords: Vec<[u8; 32]>,
    pub commands: Vec<u64>,
    pub all_commands: bool,
    command_rules: Vec<String>,
    pub all_keys: bool,
    pub all_channels: bool,
    pub keys: Vec<KeyPattern>,
    pub channels: Vec<Vec<u8>>,
}

pub struct UserDetails {
    pub flags: Vec<String>,
    pub passwords: Vec<String>,
    pub commands: String,
    pub keys: String,
    pub channels: String,
}

impl UserView {
    fn empty(enabled: bool) -> Self {
        Self {
            enabled,
            nopass: false,
            sanitize_payload: true,
            passwords: Vec::new(),
            commands: vec![0; COMMANDS.len().div_ceil(64)],
            all_commands: false,
            command_rules: vec!["-@all".into()],
            all_keys: false,
            all_channels: false,
            keys: Vec::new(),
            channels: Vec::new(),
        }
    }

    pub fn flags(&self) -> Vec<&'static str> {
        let mut flags = Vec::new();
        if self.enabled {
            flags.push("on");
        } else {
            flags.push("off");
        }
        if self.nopass {
            flags.push("nopass");
        }
        flags.push(if self.sanitize_payload {
            "sanitize-payload"
        } else {
            "skip-sanitize-payload"
        });
        flags
    }

    fn allows_command(&self, command: &str) -> bool {
        if self.all_commands {
            return true;
        }
        let Some(index) = COMMANDS.iter().position(|name| *name == command) else {
            return false;
        };
        self.commands[index / 64] & (1 << (index % 64)) != 0
    }

    fn allows_key(&self, key: &[u8], access: u8) -> bool {
        if self.all_keys {
            return true;
        }
        [KEY_READ, KEY_WRITE].into_iter().all(|mode| {
            access & mode == 0
                || self
                    .keys
                    .iter()
                    .any(|pattern| pattern.access & mode != 0 && glob_match(&pattern.pattern, key))
        })
    }

    fn matches_password(&self, password: &[u8]) -> bool {
        let candidate = sha256(password);
        self.passwords
            .iter()
            .any(|expected| ct_eq(expected, &candidate))
    }
}

#[derive(Clone, Debug)]
struct Snapshot {
    users: HashMap<String, Arc<UserView>>,
}

struct LogEntry {
    reason: &'static str,
    object: String,
    username: String,
    context: String,
    client_info: String,
    count: u64,
    at: std::time::Instant,
}

pub struct Acl {
    snapshot: RwLock<Arc<Snapshot>>,
    generation: AtomicU64,
    changed: watch::Sender<u64>,
    log: Mutex<Vec<LogEntry>>,
    aclfile: Option<PathBuf>,
}

#[derive(Debug, Clone, Default)]
pub struct AclConfig {
    pub requirepass: Option<String>,
    pub aclfile: Option<PathBuf>,
}

#[derive(Clone, Default)]
pub struct Connection {
    username: String,
    authenticated: bool,
    generation: u64,
    view: Option<Arc<UserView>>,
    client_info: String,
}

impl Acl {
    pub fn new(config: AclConfig) -> io::Result<Self> {
        let mut users = HashMap::new();
        let mut default = UserView::empty(true);
        default.nopass = true;
        default.sanitize_payload = true;
        default.all_commands = true;
        default.commands.fill(u64::MAX);
        default.command_rules = vec!["+@all".into()];
        default.all_keys = true;
        default.all_channels = true;
        default.keys.push(KeyPattern {
            pattern: b"*".to_vec(),
            access: KEY_READ | KEY_WRITE,
        });
        default.channels.push(b"*".to_vec());
        users.insert("default".to_string(), Arc::new(default));
        if let Some(path) = &config.aclfile {
            users = parse_acl_file(path)?;
        }
        if let Some(password) = &config.requirepass {
            let mut user = users
                .get("default")
                .map(|user| (**user).clone())
                .unwrap_or_else(|| {
                    let mut user = UserView::empty(true);
                    user.all_commands = true;
                    user.commands.fill(u64::MAX);
                    user.command_rules = vec!["+@all".into()];
                    user.all_keys = true;
                    user.all_channels = true;
                    user.keys.push(KeyPattern {
                        pattern: b"*".to_vec(),
                        access: KEY_READ | KEY_WRITE,
                    });
                    user.channels.push(b"*".to_vec());
                    user
                });
            user.nopass = false;
            user.passwords = vec![sha256(password.as_bytes())];
            users.insert("default".to_string(), Arc::new(user));
        }
        let (changed, _) = watch::channel(0);
        Ok(Self {
            snapshot: RwLock::new(Arc::new(Snapshot { users })),
            generation: AtomicU64::new(0),
            changed,
            log: Mutex::new(Vec::with_capacity(128)),
            aclfile: config.aclfile,
        })
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    pub fn connection(&self) -> Connection {
        let view = self.snapshot.read().users.get("default").cloned();
        let authenticated = view
            .as_ref()
            .is_some_and(|user| user.enabled && user.nopass);
        Connection {
            username: "default".into(),
            authenticated,
            generation: u64::MAX,
            view: None,
            client_info: String::new(),
        }
    }

    pub fn set_client_info(&self, connection: &mut Connection, client_info: String) {
        connection.client_info = client_info;
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn refresh(&self, connection: &mut Connection) -> Option<Arc<UserView>> {
        let generation = self.generation();
        if connection.generation != generation || connection.view.is_none() {
            connection.view = self
                .snapshot
                .read()
                .users
                .get(&connection.username)
                .cloned();
            connection.generation = generation;
        }
        connection.view.clone()
    }

    pub fn authenticate(
        &self,
        connection: &mut Connection,
        username: &str,
        password: &[u8],
    ) -> bool {
        let user = self.snapshot.read().users.get(username).cloned();
        let valid = user
            .as_ref()
            .is_some_and(|user| user.enabled && (user.nopass || user.matches_password(password)));
        if valid {
            connection.username = username.to_string();
            connection.authenticated = true;
            connection.generation = u64::MAX;
            connection.view = None;
        } else {
            self.log(
                "auth",
                "auth",
                username,
                "toplevel",
                &connection.client_info,
            );
        }
        valid
    }

    pub fn reset_connection(&self, connection: &mut Connection) {
        let client_info = std::mem::take(&mut connection.client_info);
        *connection = self.connection();
        connection.client_info = client_info;
    }

    pub fn authorize(
        &self,
        connection: &mut Connection,
        command: &str,
        keys: &[(&[u8], u8)],
        context: &'static str,
    ) -> Result<(), String> {
        let user = self.refresh(connection);
        if !connection.authenticated || user.as_ref().map_or(true, |user| !user.enabled) {
            if matches!(command, "auth" | "hello" | "quit" | "reset") {
                return Ok(());
            }
            self.log(
                "auth",
                command,
                &connection.username,
                context,
                &connection.client_info,
            );
            return Err("NOAUTH Authentication required.".into());
        }
        let Some(user) = user else {
            self.log(
                "auth",
                command,
                &connection.username,
                context,
                &connection.client_info,
            );
            return Err("NOAUTH Authentication required.".into());
        };
        if !user.allows_command(command) {
            self.log(
                "command",
                command,
                &connection.username,
                context,
                &connection.client_info,
            );
            return Err(format!(
                "NOPERM User {} has no permissions to run the '{}' command",
                connection.username, command
            ));
        }
        for (key, access) in keys {
            if !user.allows_key(key, *access) {
                self.log(
                    "key",
                    String::from_utf8_lossy(key).as_ref(),
                    &connection.username,
                    context,
                    &connection.client_info,
                );
                return Err("NOPERM No permissions to access a key".into());
            }
        }
        Ok(())
    }

    pub fn authorize_channels(
        &self,
        connection: &mut Connection,
        channels: &[&[u8]],
    ) -> Result<(), String> {
        let Some(user) = self.refresh(connection) else {
            return Err("NOAUTH Authentication required.".into());
        };
        if user.all_channels
            || channels.iter().all(|channel| {
                user.channels
                    .iter()
                    .any(|pattern| glob_match(pattern, channel))
            })
        {
            Ok(())
        } else {
            Err("NOPERM this user has no permissions to access one of the channels used as arguments"
                .into())
        }
    }

    fn log(
        &self,
        reason: &'static str,
        object: &str,
        username: &str,
        context: &str,
        client_info: &str,
    ) {
        let mut log = self.log.lock();
        let now = std::time::Instant::now();
        if let Some(entry) = log.iter_mut().find(|entry| {
            entry.reason == reason
                && entry.object == object
                && entry.username == username
                && now.duration_since(entry.at).as_secs() < 60
        }) {
            entry.count += 1;
            entry.at = now;
            entry.context = context.to_string();
            entry.client_info = client_info.to_string();
            return;
        }
        if log.len() == 128 {
            log.remove(0);
        }
        log.push(LogEntry {
            reason,
            object: object.to_string(),
            username: username.to_string(),
            context: context.to_string(),
            client_info: client_info.to_string(),
            count: 1,
            at: now,
        });
    }

    pub fn log_reset(&self) {
        self.log.lock().clear();
    }

    pub fn log_entries(&self) -> Vec<(String, String, String, String, String, u64, u64)> {
        self.log
            .lock()
            .iter()
            .map(|entry| {
                (
                    entry.reason.to_string(),
                    entry.object.clone(),
                    entry.username.clone(),
                    entry.context.clone(),
                    entry.client_info.clone(),
                    entry.count,
                    entry.at.elapsed().as_secs(),
                )
            })
            .collect()
    }

    pub fn set_user(&self, username: &str, rules: &[Vec<u8>]) -> Result<(), String> {
        let mut next = (**self.snapshot.read()).clone();
        let existing = next
            .users
            .get(username)
            .map(|user| (**user).clone())
            .unwrap_or_else(|| UserView::empty(false));
        let mut user = existing;
        for rule in rules {
            apply_rule(&mut user, rule)?;
        }
        next.users.insert(username.to_string(), Arc::new(user));
        self.publish(next);
        Ok(())
    }

    pub fn del_user(&self, username: &str) -> bool {
        if username == "default" {
            return false;
        }
        let mut next = (**self.snapshot.read()).clone();
        let removed = next.users.remove(username).is_some();
        if removed {
            self.publish(next);
        }
        removed
    }

    fn publish(&self, next: Snapshot) {
        *self.snapshot.write() = Arc::new(next);
        let generation = self.generation.fetch_add(1, Ordering::Release) + 1;
        self.changed.send_replace(generation);
    }

    pub fn users(&self) -> Vec<(String, Arc<UserView>)> {
        let mut users = self
            .snapshot
            .read()
            .users
            .iter()
            .map(|(name, user)| (name.clone(), user.clone()))
            .collect::<Vec<_>>();
        users.sort_by(|left, right| left.0.cmp(&right.0));
        users
    }

    pub fn user(&self, username: &str) -> Option<Arc<UserView>> {
        self.snapshot.read().users.get(username).cloned()
    }

    pub fn list_lines(&self) -> Vec<String> {
        self.users()
            .iter()
            .map(|(name, user)| user_line(name, user))
            .collect()
    }

    pub fn details(&self, username: &str) -> Option<UserDetails> {
        let user = self.user(username)?;
        let mut flags = vec![if user.enabled { "on" } else { "off" }.to_string()];
        if user.nopass {
            flags.push("nopass".into());
        }
        flags.push(
            if user.sanitize_payload {
                "sanitize-payload"
            } else {
                "skip-sanitize-payload"
            }
            .into(),
        );
        let passwords = user
            .passwords
            .iter()
            .map(|hash| hash.iter().map(|byte| format!("{byte:02x}")).collect())
            .collect();
        let commands = user.command_rules.join(" ");
        let keys = user
            .keys
            .iter()
            .map(|key| {
                format!(
                    "{}{}",
                    match key.access {
                        KEY_READ => "%R~",
                        KEY_WRITE => "%W~",
                        _ => "~",
                    },
                    String::from_utf8_lossy(&key.pattern)
                )
            })
            .collect::<Vec<_>>()
            .join(" ");
        let channels = user
            .channels
            .iter()
            .map(|channel| format!("&{}", String::from_utf8_lossy(channel)))
            .collect::<Vec<_>>()
            .join(" ");
        Some(UserDetails {
            flags,
            passwords,
            commands,
            keys,
            channels,
        })
    }

    pub fn username(connection: &Connection) -> &str {
        &connection.username
    }

    pub fn check_user(
        &self,
        username: &str,
        command: &str,
        keys: &[(&[u8], u8)],
    ) -> Result<(), String> {
        let user = self.user(username).ok_or_else(|| {
            "WRONGPASS invalid username-password pair or user is disabled.".to_string()
        })?;
        if !user.enabled || !user.allows_command(command) {
            return Err(format!(
                "NOPERM User {username} has no permissions to run the '{command}' command"
            ));
        }
        for (key, access) in keys {
            if !user.allows_key(key, *access) {
                return Err(key_permission_error(username, key));
            }
        }
        Ok(())
    }

    pub fn categories(&self, category: Option<&str>) -> Result<Vec<&'static str>, String> {
        if let Some(category) = category {
            let normalized = category.to_ascii_lowercase();
            let Some((_, bit)) = CATEGORIES.iter().find(|(name, _)| *name == normalized) else {
                return Err(format!("ERR Unknown category '{category}'"));
            };
            let mut commands = COMMANDS
                .iter()
                .filter(|command| command_categories(command) & bit != 0)
                .copied()
                .collect::<Vec<_>>();
            if matches!(category, "keyspace" | "read") {
                commands.retain(|command| *command != "object");
                if category == "read" {
                    commands.extend(
                        OBJECT_SUBCOMMANDS
                            .iter()
                            .copied()
                            .filter(|command| *command != "object|help"),
                    );
                } else {
                    commands.extend_from_slice(OBJECT_SUBCOMMANDS);
                }
            } else if category == "slow" {
                commands.extend_from_slice(OBJECT_SUBCOMMANDS);
            }
            commands.sort_unstable();
            return Ok(commands);
        }
        Ok(CATEGORIES.iter().map(|(name, _)| *name).collect())
    }

    pub fn save(&self) -> Result<(), String> {
        let path = self
            .aclfile
            .as_deref()
            .ok_or_else(|| "ERR ACL file is not configured".to_string())?;
        let text = serialize_users(&self.users());
        atomic_write(path, text.as_bytes()).map_err(|error| format!("ERR {error}"))
    }

    pub fn load(&self) -> Result<(), String> {
        let path = self
            .aclfile
            .as_deref()
            .ok_or_else(|| "ERR ACL file is not configured".to_string())?;
        let users = parse_acl_file(path).map_err(|error| format!("ERR {error}"))?;
        self.publish(Snapshot { users });
        Ok(())
    }
}

fn parse_acl_file(path: &Path) -> io::Result<HashMap<String, Arc<UserView>>> {
    let content = fs::read_to_string(path)?;
    let mut users = HashMap::new();
    for (index, line) in content.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut words = line.split_whitespace();
        if words.next() != Some("user") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid ACL line {}", index + 1),
            ));
        }
        let name = words
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing user name"))?;
        let rules = words
            .map(|word| word.as_bytes().to_vec())
            .collect::<Vec<_>>();
        let mut user = UserView::empty(false);
        for rule in rules {
            apply_rule(&mut user, &rule)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        }
        if users.insert(name.to_string(), Arc::new(user)).is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "duplicate ACL user",
            ));
        }
    }
    Ok(users)
}

fn apply_rule(user: &mut UserView, rule: &[u8]) -> Result<(), String> {
    if rule == b"on" {
        user.enabled = true;
    } else if rule == b"off" {
        user.enabled = false;
    } else if rule == b"nopass" {
        user.nopass = true;
        user.passwords.clear();
    } else if rule == b"resetpass" {
        user.nopass = false;
        user.passwords.clear();
    } else if rule == b"sanitize-payload" {
        user.sanitize_payload = true;
    } else if rule == b"skip-sanitize-payload" {
        user.sanitize_payload = false;
    } else if rule == b"allcommands" || rule == b"+@all" {
        user.all_commands = true;
        user.commands.fill(u64::MAX);
        user.command_rules = vec!["+@all".into()];
    } else if rule == b"nocommands" || rule == b"-@all" {
        user.all_commands = false;
        user.commands.fill(0);
        user.command_rules = vec!["-@all".into()];
    } else if rule == b"allkeys" {
        user.all_keys = true;
        user.keys = vec![KeyPattern {
            pattern: b"*".to_vec(),
            access: KEY_READ | KEY_WRITE,
        }];
    } else if rule == b"resetkeys" {
        user.all_keys = false;
        user.keys.clear();
    } else if rule == b"allchannels" {
        user.all_channels = true;
        user.channels = vec![b"*".to_vec()];
    } else if rule == b"resetchannels" {
        user.all_channels = false;
        user.channels.clear();
    } else if rule == b"reset" {
        *user = UserView::empty(false);
    } else if let Some(password) = rule.strip_prefix(b">") {
        user.nopass = false;
        user.passwords.push(sha256(password));
    } else if let Some(password) = rule.strip_prefix(b"<") {
        let hash = sha256(password);
        user.passwords.retain(|candidate| !ct_eq(candidate, &hash));
    } else if let Some(hash) = rule.strip_prefix(b"#") {
        user.nopass = false;
        user.passwords.push(parse_hash(hash)?);
    } else if let Some(hash) = rule.strip_prefix(b"!") {
        let hash = parse_hash(hash)?;
        user.passwords.retain(|candidate| !ct_eq(candidate, &hash));
    } else if let Some(pattern) = rule.strip_prefix(b"~") {
        if pattern == b"*" {
            user.all_keys = true;
        }
        user.keys.push(KeyPattern {
            pattern: pattern.to_vec(),
            access: KEY_READ | KEY_WRITE,
        });
    } else if let Some(pattern) = rule.strip_prefix(b"&") {
        if pattern == b"*" {
            user.all_channels = true;
        }
        user.channels.push(pattern.to_vec());
    } else if let Some(pattern) = rule.strip_prefix(b"%R~") {
        user.keys.push(KeyPattern {
            pattern: pattern.to_vec(),
            access: KEY_READ,
        });
    } else if let Some(pattern) = rule.strip_prefix(b"%W~") {
        user.keys.push(KeyPattern {
            pattern: pattern.to_vec(),
            access: KEY_WRITE,
        });
    } else if let Some(command) = rule.strip_prefix(b"+@") {
        set_category(user, command, true)?;
    } else if let Some(command) = rule.strip_prefix(b"-@") {
        set_category(user, command, false)?;
    } else if let Some(command) = rule.strip_prefix(b"+") {
        set_command(user, command, true)?;
    } else if let Some(command) = rule.strip_prefix(b"-") {
        set_command(user, command, false)?;
    } else {
        return Err(format!(
            "ERR Error in ACL SETUSER modifier '{}'",
            String::from_utf8_lossy(rule)
        ));
    }
    Ok(())
}

fn set_command(user: &mut UserView, command: &[u8], allow: bool) -> Result<(), String> {
    let name = String::from_utf8_lossy(command).to_ascii_lowercase();
    let index = COMMANDS
        .iter()
        .position(|command| *command == name)
        .ok_or_else(|| format!("ERR Unknown command or category name in ACL: '{}'", name))?;
    let mask = 1u64 << (index % 64);
    if allow {
        user.commands[index / 64] |= mask;
    } else {
        user.commands[index / 64] &= !mask;
        user.all_commands = false;
    }
    user.command_rules
        .push(format!("{}{name}", if allow { "+" } else { "-" }));
    Ok(())
}

fn set_category(user: &mut UserView, category: &[u8], allow: bool) -> Result<(), String> {
    let name = String::from_utf8_lossy(category).to_ascii_lowercase();
    if name == "all" {
        return apply_rule(user, if allow { b"allcommands" } else { b"nocommands" });
    }
    let Some((_, bit)) = CATEGORIES
        .iter()
        .find(|(category_name, _)| *category_name == name.as_str())
    else {
        return Err(format!(
            "ERR Unknown command or category name in ACL: '@{name}'"
        ));
    };
    for (index, command) in COMMANDS.iter().enumerate() {
        if command_categories(command) & bit != 0 {
            let mask = 1u64 << (index % 64);
            if allow {
                user.commands[index / 64] |= mask;
            } else {
                user.commands[index / 64] &= !mask;
            }
        }
    }
    user.all_commands = false;
    user.command_rules
        .push(format!("{}@{name}", if allow { "+" } else { "-" }));
    Ok(())
}

fn parse_hash(value: &[u8]) -> Result<[u8; 32], String> {
    if value.len() != 64 {
        return Err("ERR Password hash must be exactly 64 characters".into());
    }
    let mut hash = [0; 32];
    for (index, pair) in value.chunks_exact(2).enumerate() {
        hash[index] = u8::from_str_radix(
            std::str::from_utf8(pair).map_err(|_| "ERR invalid password hash")?,
            16,
        )
        .map_err(|_| "ERR invalid password hash")?;
    }
    Ok(hash)
}

fn command_categories(command: &str) -> u32 {
    let keyspace = matches!(
        command,
        "dbsize"
            | "del"
            | "dump"
            | "exists"
            | "expire"
            | "expiretime"
            | "flushall"
            | "flushdb"
            | "migrate"
            | "object"
            | "persist"
            | "pexpire"
            | "pexpiretime"
            | "pttl"
            | "restore"
            | "scan"
            | "ttl"
            | "type"
            | "touch"
            | "rename"
            | "renamenx"
            | "unlink"
    );
    let read = matches!(
        command,
        "dbsize"
            | "dump"
            | "exists"
            | "get"
            | "getbit"
            | "getrange"
            | "hscan"
            | "hrandfield"
            | "hexists"
            | "hget"
            | "hgetall"
            | "hkeys"
            | "hlen"
            | "hmget"
            | "hstrlen"
            | "hvals"
            | "lindex"
            | "llen"
            | "lrange"
            | "lpos"
            | "mget"
            | "lcs"
            | "strlen"
            | "substr"
            | "bitcount"
            | "bitfield_ro"
            | "bitpos"
            | "pfcount"
            | "pttl"
            | "scan"
            | "scard"
            | "sdiff"
            | "sinter"
            | "sintercard"
            | "sismember"
            | "smembers"
            | "smismember"
            | "srandmember"
            | "sunion"
            | "sscan"
            | "ttl"
            | "type"
            | "xlen"
            | "xpending"
            | "xrange"
            | "xread"
            | "xrevrange"
            | "zcard"
            | "zcount"
            | "zlexcount"
            | "zmscore"
            | "zrange"
            | "zrangebylex"
            | "zrangebyscore"
            | "zrank"
            | "zrevrange"
            | "zrevrangebylex"
            | "zrevrangebyscore"
            | "zrevrank"
            | "zscore"
            | "zscan"
            | "zunion"
            | "zinter"
            | "zdiff"
            | "zintercard"
            | "zrandmember"
            | "sort_ro"
            | "expiretime"
            | "pexpiretime"
            | "touch"
            | "object"
    );
    let write = matches!(
        command,
        "blmove"
            | "blmpop"
            | "blpop"
            | "brpop"
            | "bzmpop"
            | "bzpopmax"
            | "bzpopmin"
            | "decr"
            | "decrby"
            | "append"
            | "del"
            | "expire"
            | "flushall"
            | "flushdb"
            | "hdel"
            | "hincrby"
            | "hincrbyfloat"
            | "hset"
            | "hsetnx"
            | "incr"
            | "incrby"
            | "incrbyfloat"
            | "lmove"
            | "linsert"
            | "lmpop"
            | "lpop"
            | "lpush"
            | "lpushx"
            | "lrem"
            | "lset"
            | "ltrim"
            | "migrate"
            | "mset"
            | "msetnx"
            | "persist"
            | "pexpire"
            | "restore"
            | "rpop"
            | "rpush"
            | "rpushx"
            | "set"
            | "setbit"
            | "setex"
            | "setnx"
            | "setrange"
            | "getdel"
            | "getex"
            | "getset"
            | "bitfield"
            | "bitop"
            | "pfadd"
            | "pfmerge"
            | "pfdebug"
            | "psetex"
            | "sdiffstore"
            | "sinterstore"
            | "sadd"
            | "srem"
            | "spop"
            | "smove"
            | "sunionstore"
            | "unlink"
            | "xack"
            | "xadd"
            | "xautoclaim"
            | "xclaim"
            | "xdel"
            | "xreadgroup"
            | "xtrim"
            | "zadd"
            | "zincrby"
            | "zpopmax"
            | "zpopmin"
            | "zunionstore"
            | "zinterstore"
            | "zdiffstore"
            | "zrangestore"
            | "zmpop"
            | "rename"
            | "renamenx"
            | "sort"
            | "zrem"
            | "zremrangebylex"
            | "zremrangebyrank"
            | "zremrangebyscore"
    );
    let kind = if matches!(
        command,
        "hdel"
            | "hrandfield"
            | "hexists"
            | "hget"
            | "hgetall"
            | "hkeys"
            | "hlen"
            | "hmget"
            | "hset"
            | "hsetnx"
            | "hstrlen"
            | "hvals"
            | "hincrby"
            | "hincrbyfloat"
            | "hscan"
    ) {
        HASH
    } else if matches!(
        command,
        "sadd"
            | "scard"
            | "sdiff"
            | "sdiffstore"
            | "sinter"
            | "sintercard"
            | "sinterstore"
            | "sismember"
            | "smembers"
            | "smismember"
            | "smove"
            | "spop"
            | "srandmember"
            | "srem"
            | "sscan"
            | "sunion"
            | "sunionstore"
    ) {
        SET
    } else if matches!(
        command,
        "blmove"
            | "blmpop"
            | "blpop"
            | "brpop"
            | "linsert"
            | "lmpop"
            | "lindex"
            | "llen"
            | "lpos"
            | "lmove"
            | "lpop"
            | "lpush"
            | "lpushx"
            | "lrange"
            | "lrem"
            | "lset"
            | "ltrim"
            | "rpop"
            | "rpush"
            | "rpushx"
    ) {
        LIST
    } else if command.starts_with('z') || command.starts_with("bzpop") || command == "bzmpop" {
        SORTEDSET
    } else if matches!(
        command,
        "xack"
            | "xadd"
            | "xautoclaim"
            | "xclaim"
            | "xdel"
            | "xlen"
            | "xpending"
            | "xrange"
            | "xread"
            | "xreadgroup"
            | "xrevrange"
            | "xtrim"
    ) {
        STREAM
    } else if matches!(
        command,
        "append"
            | "decr"
            | "decrby"
            | "get"
            | "getdel"
            | "getex"
            | "getrange"
            | "getset"
            | "incr"
            | "incrby"
            | "incrbyfloat"
            | "lcs"
            | "mget"
            | "mset"
            | "msetnx"
            | "psetex"
            | "set"
            | "setex"
            | "setnx"
            | "setrange"
            | "strlen"
            | "substr"
    ) {
        STRING
    } else if matches!(
        command,
        "bitcount" | "bitfield" | "bitfield_ro" | "bitop" | "bitpos" | "getbit" | "setbit"
    ) {
        BITMAP
    } else if matches!(command, "pfadd" | "pfcount" | "pfdebug" | "pfmerge") {
        HYPERLOGLOG
    } else {
        0
    };
    let mut categories = 0;
    if keyspace {
        categories |= KEYSPACE;
    }
    if read {
        categories |= READ;
    }
    if write {
        categories |= WRITE;
    }
    categories |= kind;
    if matches!(command, "sort" | "sort_ro") {
        categories |= SET | SORTEDSET | LIST;
    }
    if matches!(
        command,
        "asking"
            | "auth"
            | "command"
            | "echo"
            | "ping"
            | "hello"
            | "quit"
            | "readonly"
            | "readwrite"
            | "reset"
            | "select"
            | "wait"
    ) {
        categories |= CONNECTION;
    }
    if matches!(command, "discard" | "exec" | "multi" | "unwatch" | "watch") {
        categories |= TRANSACTION;
    }
    if matches!(
        command,
        "bgrewriteaof"
            | "bgsave"
            | "debug"
            | "lastsave"
            | "pfdebug"
            | "psync"
            | "replconf"
            | "replicaof"
            | "role"
            | "save"
            | "slaveof"
    ) {
        categories |= ADMIN;
    }
    if matches!(command, "pfdebug" | "sort" | "sort_ro") {
        categories |= DANGEROUS;
    }
    if matches!(
        command,
        "bgrewriteaof"
            | "bgsave"
            | "debug"
            | "flushall"
            | "flushdb"
            | "info"
            | "lastsave"
            | "migrate"
            | "psync"
            | "replicaof"
            | "restore"
            | "role"
            | "save"
            | "slaveof"
            | "replconf"
    ) {
        categories |= DANGEROUS;
    }
    if matches!(
        command,
        "blmove"
            | "blmpop"
            | "blpop"
            | "brpop"
            | "bzmpop"
            | "bzpopmax"
            | "bzpopmin"
            | "wait"
            | "xread"
            | "xreadgroup"
    ) {
        categories |= BLOCKING;
    }
    if matches!(
        command,
        "psubscribe" | "publish" | "punsubscribe" | "subscribe" | "unsubscribe"
    ) {
        categories |= PUBSUB;
    }
    if matches!(command, "eval" | "eval_ro" | "evalsha" | "evalsha_ro") {
        categories |= SCRIPTING;
    }
    if command.starts_with("client|")
        || command.starts_with("config|")
        || command.starts_with("slowlog|")
        || matches!(
            command,
            "acl"
                | "bgrewriteaof"
                | "bgsave"
                | "blmove"
                | "blpop"
                | "brpop"
                | "cluster"
                | "command"
                | "config"
                | "client"
                | "del"
                | "debug"
                | "eval"
                | "eval_ro"
                | "evalsha"
                | "evalsha_ro"
                | "dump"
                | "exec"
                | "flushall"
                | "flushdb"
                | "hgetall"
                | "hkeys"
                | "hvals"
                | "info"
                | "psetex"
                | "setex"
                | "lindex"
                | "linsert"
                | "lmpop"
                | "lpos"
                | "lrange"
                | "lmove"
                | "lrem"
                | "lset"
                | "ltrim"
                | "migrate"
                | "mset"
                | "msetnx"
                | "lcs"
                | "getrange"
                | "substr"
                | "setrange"
                | "bitcount"
                | "bitfield"
                | "bitop"
                | "bitpos"
                | "setbit"
                | "pfcount"
                | "pfdebug"
                | "pfmerge"
                | "psubscribe"
                | "psync"
                | "pubsub"
                | "punsubscribe"
                | "replconf"
                | "replicaof"
                | "restore"
                | "scan"
                | "save"
                | "set"
                | "script"
                | "slaveof"
                | "subscribe"
                | "sscan"
                | "sinter"
                | "sintercard"
                | "sinterstore"
                | "smembers"
                | "srandmember"
                | "sdiff"
                | "sdiffstore"
                | "sunion"
                | "sunionstore"
                | "unsubscribe"
                | "wait"
                | "xgroup"
                | "xinfo"
                | "xpending"
                | "xrange"
                | "xread"
                | "xreadgroup"
                | "xrevrange"
                | "xtrim"
                | "hscan"
                | "zscan"
                | "zrange"
                | "zrangebylex"
                | "zrangebyscore"
                | "zrevrange"
                | "zrevrangebylex"
                | "zrevrangebyscore"
                | "zremrangebylex"
                | "zremrangebyrank"
                | "zremrangebyscore"
                | "zunion"
                | "zinter"
                | "zdiff"
                | "zunionstore"
                | "zinterstore"
                | "zdiffstore"
                | "zintercard"
                | "zrangestore"
                | "zrandmember"
                | "zmpop"
                | "bzmpop"
                | "blmpop"
                | "hrandfield"
                | "slowlog"
                | "sort"
                | "sort_ro"
                | "rename"
                | "object"
        )
    {
        categories |= SLOW;
    } else {
        categories |= FAST;
    }
    if command.starts_with("client|") {
        categories |= CONNECTION | SLOW;
    }
    if matches!(
        command,
        "client|kill"
            | "client|list"
            | "client|no-evict"
            | "client|pause"
            | "client|unblock"
            | "client|unpause"
    ) {
        categories |= ADMIN | DANGEROUS;
    }
    if matches!(
        command,
        "config|get" | "config|set" | "config|rewrite" | "config|resetstat"
    ) {
        categories |= ADMIN | DANGEROUS | SLOW;
    }
    if matches!(command, "config|help" | "slowlog|help") {
        categories |= SLOW;
    }
    if matches!(command, "slowlog|get" | "slowlog|len" | "slowlog|reset") {
        categories |= ADMIN | DANGEROUS | SLOW;
    }
    categories
}

pub fn command_key_access(name: &[u8], args: &[Bytes], key: &[u8]) -> u8 {
    if matches!(name, b"EVAL_RO" | b"EVALSHA_RO") {
        return KEY_READ;
    }
    if matches!(name, b"EVAL" | b"EVALSHA") {
        return KEY_READ | KEY_WRITE;
    }
    if matches!(name, b"LMPOP" | b"BLMPOP" | b"ZMPOP" | b"BZMPOP") {
        return KEY_READ | KEY_WRITE;
    }
    if name == b"TOUCH" {
        return KEY_READ;
    }
    if matches!(name, b"LMOVE" | b"BLMOVE" | b"SMOVE") {
        return KEY_READ | KEY_WRITE;
    }
    if matches!(name, b"RENAME" | b"RENAMENX") {
        if args.get(1).is_some_and(|source| source.as_ref() == key) {
            return KEY_READ | KEY_WRITE;
        }
        return if args
            .get(2)
            .is_some_and(|destination| destination.as_ref() == key)
        {
            KEY_WRITE
        } else {
            0
        };
    }
    if matches!(name, b"BITFIELD") {
        return KEY_READ | KEY_WRITE;
    }
    if matches!(name, b"BITFIELD_RO") {
        return KEY_READ;
    }
    if name == b"BITOP" {
        let destination = args
            .get(2)
            .is_some_and(|destination| destination.as_ref() == key);
        let source = args
            .get(3..)
            .is_some_and(|sources| sources.iter().any(|source| source.as_ref() == key));
        return (u8::from(destination) * KEY_WRITE) | (u8::from(source) * KEY_READ);
    }
    if name == b"PFMERGE" {
        let destination = args
            .get(1)
            .is_some_and(|destination| destination.as_ref() == key);
        let source = args
            .get(2..)
            .is_some_and(|sources| sources.iter().any(|source| source.as_ref() == key));
        return (u8::from(destination) * KEY_WRITE) | (u8::from(source) * KEY_READ);
    }
    if name == b"PFDEBUG" {
        return if args.get(1).is_some_and(|subcommand| {
            subcommand.eq_ignore_ascii_case(b"TODENSE")
                || subcommand.eq_ignore_ascii_case(b"GETREG")
        }) {
            KEY_WRITE
        } else {
            KEY_READ
        };
    }
    if matches!(name, b"SINTERSTORE" | b"SUNIONSTORE" | b"SDIFFSTORE") {
        let destination = args
            .get(1)
            .is_some_and(|destination| destination.as_ref() == key);
        let source = args
            .get(2..)
            .is_some_and(|sources| sources.iter().any(|source| source.as_ref() == key));
        return (u8::from(destination) * KEY_WRITE) | (u8::from(source) * KEY_READ);
    }
    if matches!(
        name,
        b"ZUNIONSTORE" | b"ZINTERSTORE" | b"ZDIFFSTORE" | b"ZRANGESTORE"
    ) {
        let destination = args
            .get(1)
            .is_some_and(|destination| destination.as_ref() == key);
        let source = if name == b"ZRANGESTORE" {
            args.get(2).is_some_and(|source| source.as_ref() == key)
        } else {
            let count_at = 2;
            let count = args
                .get(count_at)
                .and_then(|value| std::str::from_utf8(value).ok())
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(0);
            args.get(count_at + 1..count_at + 1 + count)
                .is_some_and(|sources| sources.iter().any(|source| source.as_ref() == key))
        };
        return (u8::from(destination) * KEY_WRITE) | (u8::from(source) * KEY_READ);
    }
    if matches!(name, b"SORT" | b"SORT_RO") {
        let source = args.get(1).is_some_and(|source| source.as_ref() == key);
        let destination = name == b"SORT"
            && args.iter().enumerate().any(|(index, arg)| {
                arg.eq_ignore_ascii_case(b"STORE")
                    && args.get(index + 1).is_some_and(|dest| dest.as_ref() == key)
            });
        return (u8::from(source) * KEY_READ) | (u8::from(destination) * KEY_WRITE);
    }
    if matches!(name, b"WATCH" | b"XINFO") {
        return KEY_READ;
    }
    let command = String::from_utf8_lossy(name).to_ascii_lowercase();
    let categories = command_categories(&command);
    if categories & READ != 0 {
        KEY_READ
    } else {
        KEY_WRITE
    }
}

fn key_permission_error(username: &str, key: &[u8]) -> String {
    format!(
        "NOPERM User {username} has no permissions to access the '{}' key",
        String::from_utf8_lossy(key)
    )
}

pub fn is_write_command(name: &[u8]) -> bool {
    if name.eq_ignore_ascii_case(b"EVAL") || name.eq_ignore_ascii_case(b"EVALSHA") {
        return true;
    }
    let command = String::from_utf8_lossy(name).to_ascii_lowercase();
    command_categories(&command) & WRITE != 0
}

pub(crate) fn glob_match(pattern: &[u8], value: &[u8]) -> bool {
    fn class(pattern: &[u8], value: u8) -> Option<(bool, usize)> {
        let mut end = 1;
        while end < pattern.len() {
            if pattern[end] == b'\\' && end + 1 < pattern.len() {
                end += 2;
            } else if pattern[end] == b']' {
                break;
            } else {
                end += 1;
            }
        }
        if end == pattern.len() {
            return None;
        }
        let mut index = 1;
        let negate = pattern.get(index) == Some(&b'^');
        if negate {
            index += 1;
        }
        let mut matched = false;
        while index < end {
            let first = if pattern[index] == b'\\' && index + 1 < end {
                index += 1;
                pattern[index]
            } else {
                pattern[index]
            };
            if index + 2 < end && pattern[index + 1] == b'-' {
                let last = pattern[index + 2];
                matched |= first <= value && value <= last;
                index += 3;
            } else {
                matched |= first == value;
                index += 1;
            }
        }
        Some((matched != negate, end + 1))
    }

    let (mut pattern_index, mut value_index) = (0, 0);
    let (mut last_star, mut star_value) = (None, 0);
    while value_index < value.len() {
        if pattern_index < pattern.len() {
            match pattern[pattern_index] {
                b'*' => {
                    last_star = Some(pattern_index);
                    pattern_index += 1;
                    star_value = value_index;
                    continue;
                }
                b'?' => {
                    pattern_index += 1;
                    value_index += 1;
                    continue;
                }
                b'[' => {
                    if let Some((matched, next)) =
                        class(&pattern[pattern_index..], value[value_index])
                    {
                        if matched {
                            pattern_index += next;
                            value_index += 1;
                            continue;
                        }
                    }
                }
                b'\\' if pattern_index + 1 < pattern.len() => {
                    if pattern[pattern_index + 1] == value[value_index] {
                        pattern_index += 2;
                        value_index += 1;
                        continue;
                    }
                }
                byte if byte == value[value_index] => {
                    pattern_index += 1;
                    value_index += 1;
                    continue;
                }
                _ => {}
            }
        }
        if let Some(star) = last_star {
            star_value += 1;
            if star_value > value.len() {
                return false;
            }
            value_index = star_value;
            pattern_index = star + 1;
        } else {
            return false;
        }
    }
    while pattern.get(pattern_index) == Some(&b'*') {
        pattern_index += 1;
    }
    pattern_index == pattern.len()
}

fn serialize_users(users: &[(String, Arc<UserView>)]) -> String {
    let mut out = String::new();
    for (name, user) in users {
        out.push_str(&user_line(name, user));
        out.push('\n');
    }
    out
}

fn user_line(name: &str, user: &UserView) -> String {
    let mut out = format!("user {} {}", name, if user.enabled { "on" } else { "off" });
    if user.nopass {
        out.push_str(" nopass");
    }
    out.push_str(if user.sanitize_payload {
        " sanitize-payload"
    } else {
        " skip-sanitize-payload"
    });
    for password in &user.passwords {
        out.push_str(" #");
        for byte in password {
            out.push_str(&format!("{byte:02x}"));
        }
    }
    for key in &user.keys {
        out.push(' ');
        out.push_str(match key.access {
            KEY_READ => "%R~",
            KEY_WRITE => "%W~",
            _ => "~",
        });
        out.push_str(&String::from_utf8_lossy(&key.pattern));
    }
    for channel in &user.channels {
        out.push_str(" &");
        out.push_str(&String::from_utf8_lossy(channel));
    }
    if user.keys.is_empty() {
        out.push_str(" resetkeys");
    }
    if user.channels.is_empty() {
        out.push_str(" resetchannels");
    }
    for rule in &user.command_rules {
        out.push(' ');
        out.push_str(rule);
    }
    out
}

fn atomic_write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let mut temp = path.as_os_str().to_os_string();
    temp.push(".tmp");
    let temp = PathBuf::from(temp);
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temp)?;
    use std::io::Write;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(&temp, path)?;
    OpenOptions::new().read(true).open(parent)?.sync_all()
}

fn ct_eq(left: &[u8; 32], right: &[u8; 32]) -> bool {
    left.iter()
        .zip(right)
        .fold(0u8, |diff, (a, b)| diff | (a ^ b))
        == 0
}

fn sha256(input: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut data = input.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    data.push(0x80);
    while data.len() % 64 != 56 {
        data.push(0);
    }
    data.extend_from_slice(&bit_len.to_be_bytes());
    let mut h = [
        0x6a09e667u32,
        0xbb67ae85,
        0x3c6ef372,
        0xa54ff53a,
        0x510e527f,
        0x9b05688c,
        0x1f83d9ab,
        0x5be0cd19,
    ];
    for chunk in data.chunks_exact(64) {
        let mut w = [0u32; 64];
        for (i, word) in chunk.chunks_exact(4).enumerate() {
            w[i] = u32::from_be_bytes(word.try_into().unwrap());
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let mut v = h;
        for i in 0..64 {
            let s1 = v[4].rotate_right(6) ^ v[4].rotate_right(11) ^ v[4].rotate_right(25);
            let ch = (v[4] & v[5]) ^ (!v[4] & v[6]);
            let t1 = v[7]
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = v[0].rotate_right(2) ^ v[0].rotate_right(13) ^ v[0].rotate_right(22);
            let maj = (v[0] & v[1]) ^ (v[0] & v[2]) ^ (v[1] & v[2]);
            let t2 = s0.wrapping_add(maj);
            v = [
                t1.wrapping_add(t2),
                v[0],
                v[1],
                v[2],
                v[3].wrapping_add(t1),
                v[4],
                v[5],
                v[6],
            ];
        }
        for (state, value) in h.iter_mut().zip(v) {
            *state = state.wrapping_add(value);
        }
    }
    let mut output = [0; 32];
    for (chunk, value) in output.chunks_exact_mut(4).zip(h) {
        chunk.copy_from_slice(&value.to_be_bytes());
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    #[test]
    fn password_hash_and_constant_time_equality() {
        assert_eq!(
            hex(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let digest = sha256(b"password");
        assert!(ct_eq(&digest, &digest));
        assert!(!ct_eq(&digest, &sha256(b"wrong")));
    }

    #[test]
    fn user_rules_apply_commands_keys_channels_and_globs() {
        let mut user = UserView::empty(false);
        for rule in [
            &b"on"[..],
            b">secret",
            b"+@read",
            b"-get",
            b"%R~app:[a-z]*",
            b"%W~app:write:*",
            b"&events:*",
        ] {
            apply_rule(&mut user, rule).unwrap();
        }
        assert!(user.enabled);
        assert!(user.matches_password(b"secret"));
        assert!(!user.allows_command("get"));
        assert!(user.allows_command("mget"));
        assert!(user.allows_key(b"app:abc", KEY_READ));
        assert!(!user.allows_key(b"app:abc", KEY_WRITE));
        assert!(user.allows_key(b"app:write:item", KEY_WRITE));
        assert_eq!(user.channels, vec![b"events:*".to_vec()]);
        assert!(glob_match(b"a[^0-9]*", b"abc"));
        assert!(!glob_match(b"a[^0-9]*", b"a7"));
    }

    #[test]
    fn set_multi_key_commands_use_their_read_and_write_key_modes() {
        let b = Bytes::from_static;
        let store = [b(b"SINTERSTORE"), b(b"destination"), b(b"source:one")];
        assert_eq!(command_key_access(&store[0], &store, &store[1]), KEY_WRITE);
        assert_eq!(command_key_access(&store[0], &store, &store[2]), KEY_READ);
        let same_key = [b(b"SINTERSTORE"), b(b"same"), b(b"same")];
        assert_eq!(
            command_key_access(&same_key[0], &same_key, &same_key[1]),
            KEY_READ | KEY_WRITE
        );
        let move_args = [b(b"SMOVE"), b(b"source"), b(b"destination")];
        assert_eq!(
            command_key_access(&move_args[0], &move_args, &move_args[1]),
            KEY_READ | KEY_WRITE
        );
    }

    #[test]
    fn aclfile_load_is_all_or_nothing_and_save_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("users.acl");
        fs::write(&path, "user default on nopass ~* &* +@all\n").unwrap();
        let acl = Acl::new(AclConfig {
            requirepass: None,
            aclfile: Some(path.clone()),
        })
        .unwrap();
        acl.set_user(
            "worker",
            &[
                b"on".to_vec(),
                b">secret".to_vec(),
                b"+get".to_vec(),
                b"%R~app:*".to_vec(),
            ],
        )
        .unwrap();
        acl.save().unwrap();
        let saved = fs::read_to_string(&path).unwrap();
        assert!(saved.contains("user worker on sanitize-payload #"));
        fs::write(&path, "not-an-acl-line\n").unwrap();
        assert!(acl.load().is_err());
        assert!(acl.user("worker").is_some());
        fs::write(&path, saved).unwrap();
        acl.load().unwrap();
        assert!(acl.user("worker").unwrap().matches_password(b"secret"));
    }

    #[test]
    fn acl_log_merges_recent_denials_and_is_bounded() {
        let acl = Acl::new(AclConfig::default()).unwrap();
        for _ in 0..3 {
            acl.log("command", "get", "worker", "toplevel", "addr=127.0.0.1");
        }
        let entries = acl.log_entries();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].4, "addr=127.0.0.1");
        assert_eq!(entries[0].5, 3);
        for index in 0..129 {
            acl.log(
                "key",
                &format!("key-{index}"),
                "worker",
                "toplevel",
                "addr=127.0.0.1",
            );
        }
        assert_eq!(acl.log_entries().len(), 128);
    }
}
