use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use rhcs::replication::ReplConfig;
use rhcs::resp::{encode_command, parse_reply, Reply};
use rhcs::server::{Config, Server, Shared};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

struct Running {
    addr: SocketAddr,
    shared: Arc<Shared>,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<std::io::Result<()>>,
}

impl Running {
    async fn start() -> Self {
        Self::with_config(Config {
            addr: ([127, 0, 0, 1], 0).into(),
            shards: 16,
            ..Config::default()
        })
        .await
    }

    async fn with_config(config: Config) -> Self {
        let server = Server::bind(config).await.unwrap();
        let addr = server.local_addr().unwrap();
        let shared = server.shared();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(server.run(async move {
            let _ = stopped.await;
        }));
        Self {
            addr,
            shared,
            stop: Some(stop),
            task,
        }
    }

    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        tokio::time::timeout(Duration::from_secs(10), self.task)
            .await
            .expect("server shutdown timed out")
            .unwrap()
            .unwrap();
    }
}

struct Client {
    socket: TcpStream,
    buffer: BytesMut,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Self {
        Self {
            socket: TcpStream::connect(addr).await.unwrap(),
            buffer: BytesMut::new(),
        }
    }

    async fn send(&mut self, args: &[&str]) {
        let mut request = BytesMut::new();
        let command = args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>();
        encode_command(&mut request, &command);
        self.socket.write_all(&request).await.unwrap();
    }

    async fn read(&mut self) -> Option<Reply> {
        loop {
            if let Some(reply) = parse_reply(&mut self.buffer).unwrap() {
                return Some(reply);
            }
            match self.socket.read_buf(&mut self.buffer).await {
                Ok(0) | Err(_) => return None,
                Ok(_) => {}
            }
        }
    }

    async fn cmd(&mut self, args: &[&str]) -> Reply {
        self.send(args).await;
        self.read()
            .await
            .unwrap_or_else(|| panic!("server closed connection while handling {args:?}"))
    }

    async fn read_text(&mut self, args: &[&str]) -> String {
        match self.cmd(args).await {
            Reply::Bulk(Some(value)) => String::from_utf8(value.to_vec()).unwrap(),
            reply => panic!("expected bulk reply, got {reply:?}"),
        }
    }
}

fn fields(info: &str) -> Vec<&str> {
    info.split_whitespace()
        .filter_map(|field| field.split_once('=').map(|(name, _)| name))
        .collect()
}

fn bulk_pairs(reply: Reply) -> HashMap<String, String> {
    let Reply::Array(Some(items)) = reply else {
        panic!("expected CONFIG GET array");
    };
    items
        .chunks_exact(2)
        .map(|pair| {
            let Reply::Bulk(Some(key)) = &pair[0] else {
                panic!("expected CONFIG GET key");
            };
            let Reply::Bulk(Some(value)) = &pair[1] else {
                panic!("expected CONFIG GET value");
            };
            (
                String::from_utf8(key.to_vec()).unwrap(),
                String::from_utf8(value.to_vec()).unwrap(),
            )
        })
        .collect()
}

const CLIENT_FIELDS: &[&str] = &[
    "id",
    "addr",
    "laddr",
    "fd",
    "name",
    "age",
    "idle",
    "flags",
    "db",
    "sub",
    "psub",
    "ssub",
    "multi",
    "watch",
    "qbuf",
    "qbuf-free",
    "argv-mem",
    "multi-mem",
    "rbs",
    "rbp",
    "obl",
    "oll",
    "omem",
    "tot-mem",
    "events",
    "cmd",
    "user",
    "redir",
    "resp",
    "lib-name",
    "lib-ver",
];

async fn client_id(client: &mut Client) -> u64 {
    match client.cmd(&["CLIENT", "ID"]).await {
        Reply::Int(id) => id as u64,
        reply => panic!("expected client id, got {reply:?}"),
    }
}

async fn eventually(what: &str, predicate: impl Fn() -> bool) {
    let started = Instant::now();
    while !predicate() {
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_fields_setinfo_and_kill_filters_match_redis_shape() {
    let server = Running::start().await;
    let mut client = Client::connect(server.addr).await;
    let info = client.read_text(&["CLIENT", "INFO"]).await;
    assert_eq!(fields(&info), CLIENT_FIELDS);
    let listing = client.read_text(&["CLIENT", "LIST"]).await;
    assert_eq!(fields(listing.lines().next().unwrap()), CLIENT_FIELDS);
    let id = client_id(&mut client).await.to_string();
    let control_id = id.parse::<u64>().unwrap();
    let filtered = client
        .read_text(&["CLIENT", "LIST", "TYPE", "normal", "ID", &id])
        .await;
    assert_eq!(fields(&filtered), CLIENT_FIELDS);
    assert_eq!(field_value(&filtered, "id"), id);

    assert_eq!(
        client
            .cmd(&["CLIENT", "SETINFO", "LIB-NAME", "test-client"])
            .await,
        Reply::ok()
    );
    assert_eq!(
        client.cmd(&["CLIENT", "SETINFO", "LIB-VER", "1.0"]).await,
        Reply::ok()
    );
    let info = client.read_text(&["CLIENT", "INFO"]).await;
    assert!(info.contains("lib-name=test-client"));
    assert!(info.contains("lib-ver=1.0"));
    let help = format!("{:?}", client.cmd(&["CLIENT", "HELP"]).await);
    assert!(help.contains("PAUSE"));
    assert!(help.contains("NO-EVICT"));
    assert!(!help.contains("NO-TOUCH"));
    assert_eq!(client.cmd(&["CLIENT", "NO-EVICT", "ON"]).await, Reply::ok());
    assert!(field_value(&client.read_text(&["CLIENT", "INFO"]).await, "flags").contains('e'));
    assert_eq!(
        client.cmd(&["CLIENT", "NO-EVICT", "OFF"]).await,
        Reply::ok()
    );
    assert!(matches!(
        client
            .cmd(&["CLIENT", "SETINFO", "LIB-NAME", "bad name"])
            .await,
        Reply::Error(_)
    ));
    assert_eq!(
        client.cmd(&["CLIENT", "NO-TOUCH", "ON"]).await,
        Reply::Error("ERR unknown subcommand 'NO-TOUCH'. Try CLIENT HELP.".into())
    );
    drop(client);
    eventually("control client disconnected", || {
        server
            .shared
            .metrics
            .introspection
            .client(control_id)
            .is_none()
    })
    .await;

    for filter in ["ID", "ADDR", "LADDR", "USER", "TYPE", "MAXAGE", "LEGACY"] {
        let mut victim = Client::connect(server.addr).await;
        let victim_id = client_id(&mut victim).await;
        let victim_info = victim.read_text(&["CLIENT", "INFO"]).await;
        let addr = field_value(&victim_info, "addr");
        let laddr = field_value(&victim_info, "laddr");
        let victim_id = victim_id.to_string();
        let mut killer = Client::connect(server.addr).await;
        let killer_id = client_id(&mut killer).await;
        let command = match filter {
            "ID" => vec!["CLIENT", "KILL", "ID", &victim_id],
            "ADDR" => vec!["CLIENT", "KILL", "ADDR", &addr],
            "LADDR" => vec!["CLIENT", "KILL", "LADDR", &laddr],
            "USER" => vec!["CLIENT", "KILL", "USER", "default", "SKIPME", "yes"],
            "TYPE" => vec!["CLIENT", "KILL", "TYPE", "normal"],
            "MAXAGE" => vec!["CLIENT", "KILL", "MAXAGE", "0"],
            _ => vec!["CLIENT", "KILL", &addr],
        };
        let expected = if filter == "LEGACY" {
            Reply::ok()
        } else {
            Reply::Int(1)
        };
        assert_eq!(killer.cmd(&command).await, expected, "{filter}");
        assert!(tokio::time::timeout(Duration::from_secs(1), victim.read())
            .await
            .expect("killed client did not close promptly")
            .is_none());
        drop(killer);
        eventually("killed client registry entry removed", || {
            server
                .shared
                .metrics
                .introspection
                .client(victim_id.parse().unwrap())
                .is_none()
                && server
                    .shared
                    .metrics
                    .introspection
                    .client(killer_id)
                    .is_none()
        })
        .await;
    }

    let mut pubsub = Client::connect(server.addr).await;
    assert_eq!(
        pubsub.cmd(&["SUBSCRIBE", "introspection-kill"]).await,
        Reply::Array(Some(vec![
            Reply::bulk("subscribe"),
            Reply::bulk("introspection-kill"),
            Reply::Int(1)
        ]))
    );
    let mut killer = Client::connect(server.addr).await;
    let pubsub_list = killer
        .read_text(&["CLIENT", "LIST", "TYPE", "pubsub"])
        .await;
    assert!(pubsub_list.contains("flags=P"));
    assert_eq!(
        killer.cmd(&["CLIENT", "KILL", "TYPE", "pubsub"]).await,
        Reply::Int(1)
    );
    let killer_id = client_id(&mut killer).await;
    assert!(tokio::time::timeout(Duration::from_secs(1), pubsub.read())
        .await
        .expect("killed pubsub client did not close")
        .is_none());
    drop(killer);
    eventually("pubsub control client disconnected", || {
        server
            .shared
            .metrics
            .introspection
            .client(killer_id)
            .is_none()
    })
    .await;
    let mut victim = Client::connect(server.addr).await;
    let mut killer = Client::connect(server.addr).await;
    assert_eq!(
        killer
            .cmd(&["CLIENT", "KILL", "TYPE", "normal", "SKIPME", "no"])
            .await,
        Reply::Int(2)
    );
    assert!(tokio::time::timeout(Duration::from_secs(1), victim.read())
        .await
        .expect("client with SKIPME NO was not killed")
        .is_none());
    assert!(tokio::time::timeout(Duration::from_secs(1), killer.read())
        .await
        .expect("self was not killed with SKIPME NO")
        .is_none());
    server.stop().await;
}

fn field_value(info: &str, key: &str) -> String {
    info.split_whitespace()
        .find_map(|field| {
            let (name, value) = field.split_once('=')?;
            (name == key).then(|| value.to_owned())
        })
        .unwrap()
}

async fn start_blocked_client(
    addr: SocketAddr,
    command: Vec<String>,
) -> (u64, JoinHandle<Option<Reply>>) {
    let (id_sender, id_receiver) = oneshot::channel();
    let task = tokio::spawn(async move {
        let mut client = Client::connect(addr).await;
        let id = client_id(&mut client).await;
        id_sender.send(id).unwrap();
        client
            .send(&command.iter().map(String::as_str).collect::<Vec<_>>())
            .await;
        client.read().await
    });
    (id_receiver.await.unwrap(), task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unblock_and_kill_wake_blocked_list_and_stream_clients() {
    let server = Running::start().await;
    let mut killer = Client::connect(server.addr).await;

    for (command, reason, expected) in [
        (
            vec!["BLPOP".to_owned(), "unblock-timeout".into(), "0".into()],
            "TIMEOUT",
            Reply::Array(None),
        ),
        (
            vec![
                "XREAD".into(),
                "BLOCK".into(),
                "0".into(),
                "STREAMS".into(),
                "unblock-stream".into(),
                "$".into(),
            ],
            "ERROR",
            Reply::Error("UNBLOCKED client unblocked via CLIENT UNBLOCK".into()),
        ),
    ] {
        let (id, blocked) = start_blocked_client(server.addr, command).await;
        eventually("blocked client", || {
            server
                .shared
                .metrics
                .introspection
                .clients()
                .into_iter()
                .find(|entry| entry.id == id)
                .is_some_and(|entry| entry.snapshot().blocked)
        })
        .await;
        assert_eq!(
            killer
                .cmd(&["CLIENT", "UNBLOCK", &id.to_string(), reason])
                .await,
            Reply::Int(1)
        );
        assert_eq!(blocked.await.unwrap(), Some(expected));
    }

    for command in [
        vec!["BLPOP".to_owned(), "kill-blocked-list".into(), "0".into()],
        vec![
            "XREAD".into(),
            "BLOCK".into(),
            "0".into(),
            "STREAMS".into(),
            "kill-blocked-stream".into(),
            "$".into(),
        ],
    ] {
        let (id, blocked) = start_blocked_client(server.addr, command).await;
        eventually("blocked client before kill", || {
            server
                .shared
                .metrics
                .introspection
                .clients()
                .into_iter()
                .find(|entry| entry.id == id)
                .is_some_and(|entry| entry.snapshot().blocked)
        })
        .await;
        assert_eq!(
            killer.cmd(&["CLIENT", "KILL", "ID", &id.to_string()]).await,
            Reply::Int(1)
        );
        assert!(tokio::time::timeout(Duration::from_secs(1), blocked)
            .await
            .expect("blocked client kill did not wake")
            .unwrap()
            .is_none());
    }
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_reply_info_slowlog_and_config_semantics() {
    let server = Running::start().await;
    let mut admin = Client::connect(server.addr).await;
    let mut reader = Client::connect(server.addr).await;
    let mut writer = Client::connect(server.addr).await;

    assert_eq!(writer.cmd(&["SET", "pause-key", "old"]).await, Reply::ok());
    assert_eq!(
        admin.cmd(&["CLIENT", "PAUSE", "1000", "WRITE"]).await,
        Reply::ok()
    );
    let write = tokio::spawn(async move { writer.cmd(&["SET", "pause-key", "new"]).await });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(reader.cmd(&["GET", "pause-key"]).await, Reply::bulk("old"));
    assert_eq!(admin.cmd(&["CLIENT", "UNPAUSE"]).await, Reply::ok());
    assert_eq!(write.await.unwrap(), Reply::ok());

    let mut subscriber = Client::connect(server.addr).await;
    assert!(matches!(
        subscriber.cmd(&["SUBSCRIBE", "pause-channel"]).await,
        Reply::Array(Some(_))
    ));
    assert_eq!(
        admin.cmd(&["CLIENT", "PAUSE", "1000", "WRITE"]).await,
        Reply::ok()
    );
    let mut publisher = Client::connect(server.addr).await;
    let publish = tokio::spawn(async move {
        publisher
            .cmd(&["PUBLISH", "pause-channel", "message"])
            .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!publish.is_finished(), "PUBLISH passed CLIENT PAUSE WRITE");
    assert_eq!(reader.cmd(&["GET", "pause-key"]).await, Reply::bulk("new"));
    assert_eq!(admin.cmd(&["CLIENT", "UNPAUSE"]).await, Reply::ok());
    assert_eq!(publish.await.unwrap(), Reply::Int(1));
    assert!(matches!(
        subscriber.read().await,
        Some(Reply::Array(Some(_)))
    ));

    assert_eq!(
        admin.cmd(&["CLIENT", "PAUSE", "1000", "WRITE"]).await,
        Reply::ok()
    );
    let mut script_client = Client::connect(server.addr).await;
    let script = tokio::spawn(async move {
        script_client
            .cmd(&[
                "EVAL",
                "return redis.call('SET', KEYS[1], ARGV[1])",
                "1",
                "pause-eval",
                "new",
            ])
            .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        !script.is_finished(),
        "write-capable EVAL passed CLIENT PAUSE WRITE"
    );
    assert_eq!(admin.cmd(&["CLIENT", "UNPAUSE"]).await, Reply::ok());
    assert!(!matches!(script.await.unwrap(), Reply::Error(_)));
    assert_eq!(reader.cmd(&["GET", "pause-eval"]).await, Reply::bulk("new"));

    assert_eq!(
        admin.cmd(&["CLIENT", "PAUSE", "120", "ALL"]).await,
        Reply::ok()
    );
    let started = Instant::now();
    assert_eq!(reader.cmd(&["PING"]).await, Reply::Simple("PONG".into()));
    assert!(started.elapsed() >= Duration::from_millis(80));

    admin.send(&["CLIENT", "REPLY", "OFF"]).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(50), admin.read())
            .await
            .is_err()
    );
    admin.send(&["PING"]).await;
    admin.send(&["CLIENT", "REPLY", "ON"]).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), admin.read())
            .await
            .unwrap(),
        Some(Reply::ok())
    );
    assert_eq!(admin.cmd(&["CLIENT", "REPLY", "SKIP"]).await, Reply::ok());
    admin.send(&["PING"]).await;
    admin.send(&["CLIENT", "REPLY", "ON"]).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), admin.read())
            .await
            .unwrap(),
        Some(Reply::ok())
    );

    let server_info = admin.read_text(&["INFO", "SERVER"]).await;
    assert!(server_info.contains("redis_version:7.4.0"));
    assert!(!server_info.contains("# Clients"));
    let multi_info = admin.read_text(&["INFO", "SERVER", "CPU"]).await;
    assert!(multi_info.contains("# Server"));
    assert!(multi_info.contains("# CPU"));
    assert!(!multi_info.contains("# Clients"));
    for section in ["default", "all", "everything"] {
        assert!(admin
            .read_text(&["INFO", section])
            .await
            .contains("# Server"));
    }
    let default_info = admin.read_text(&["INFO", "default"]).await;
    assert!(!default_info.contains("# Commandstats"));
    assert!(!default_info.contains("# Latencystats"));
    let all_info = admin.read_text(&["INFO", "all"]).await;
    assert!(all_info.contains("# Commandstats"));
    assert!(all_info.contains("# Latencystats"));
    let everything_info = admin.read_text(&["INFO", "everything"]).await;
    assert!(everything_info.contains("# Commandstats"));
    assert!(everything_info.contains("# Latencystats"));
    assert_eq!(admin.read_text(&["INFO", "not-a-section"]).await, "");
    let config = bulk_pairs(
        admin
            .cmd(&["CONFIG", "GET", "save", "maxmemory", "save"])
            .await,
    );
    assert_eq!(config.len(), 2);
    assert_eq!(config.get("save").map(String::as_str), Some(""));
    assert_eq!(config.get("maxmemory").map(String::as_str), Some("0"));
    assert_eq!(
        admin
            .cmd(&[
                "CONFIG",
                "SET",
                "maxmemory",
                "1mb",
                "notify-keyspace-events",
                "KEA",
                "unknown-option",
                "x",
            ])
            .await,
        Reply::Error(
            "ERR Unknown option or number of arguments for CONFIG SET - 'unknown-option'".into()
        )
    );
    let after = bulk_pairs(
        admin
            .cmd(&["CONFIG", "GET", "maxmemory", "notify-keyspace-events"])
            .await,
    );
    assert_eq!(after.get("maxmemory").map(String::as_str), Some("0"));
    assert_eq!(
        after.get("notify-keyspace-events").map(String::as_str),
        Some("")
    );

    assert_eq!(
        admin
            .cmd(&[
                "CONFIG",
                "SET",
                "maxmemory",
                "1mb",
                "maxmemory-policy",
                "allkeys-lru",
                "notify-keyspace-events",
                "KEA",
                "slowlog-max-len",
                "64",
                "maxclients",
                "1000",
                "timeout",
                "0",
            ])
            .await,
        Reply::ok()
    );
    let runtime = bulk_pairs(
        admin
            .cmd(&[
                "CONFIG",
                "GET",
                "maxmemory",
                "maxmemory-policy",
                "notify-keyspace-events",
                "slowlog-max-len",
                "maxclients",
                "timeout",
            ])
            .await,
    );
    assert_eq!(
        runtime.get("maxmemory").map(String::as_str),
        Some("1048576")
    );
    assert_eq!(
        runtime.get("maxmemory-policy").map(String::as_str),
        Some("allkeys-lru")
    );
    assert_eq!(
        runtime.get("notify-keyspace-events").map(String::as_str),
        Some("AKE")
    );
    assert_eq!(
        runtime.get("slowlog-max-len").map(String::as_str),
        Some("64")
    );
    assert_eq!(runtime.get("maxclients").map(String::as_str), Some("1000"));
    assert_eq!(runtime.get("timeout").map(String::as_str), Some("0"));
    assert_eq!(
        admin
            .cmd(&[
                "CONFIG",
                "SET",
                "maxmemory",
                "0",
                "maxmemory-policy",
                "noeviction",
                "notify-keyspace-events",
                "",
                "slowlog-max-len",
                "128",
                "maxclients",
                "10000",
            ])
            .await,
        Reply::ok()
    );
    assert_eq!(
        admin
            .cmd(&["CONFIG", "SET", "slowlog-log-slower-than", "0"])
            .await,
        Reply::ok()
    );
    assert_eq!(admin.cmd(&["PING"]).await, Reply::Simple("PONG".into()));
    let slowlog = admin.cmd(&["SLOWLOG", "GET", "-1"]).await;
    assert!(matches!(slowlog, Reply::Array(Some(ref entries)) if !entries.is_empty()));
    assert!(matches!(admin.cmd(&["SLOWLOG", "LEN"]).await, Reply::Int(length) if length > 0));
    assert!(matches!(
        admin.cmd(&["SLOWLOG", "HELP"]).await,
        Reply::Array(Some(_))
    ));
    assert_eq!(admin.cmd(&["SLOWLOG", "RESET"]).await, Reply::ok());
    assert_eq!(admin.cmd(&["SLOWLOG", "LEN"]).await, Reply::Int(1));
    let commandstats = admin.read_text(&["INFO", "commandstats"]).await;
    assert!(commandstats.contains("cmdstat_ping:calls="));
    let errorstats = admin.read_text(&["INFO", "errorstats"]).await;
    assert!(errorstats.contains("errorstat_ERR:count="));
    assert_eq!(
        admin.cmd(&["LPUSH", "wrongtype:key", "value"]).await,
        Reply::Int(1)
    );
    assert!(matches!(
        admin.cmd(&["GET", "wrongtype:key"]).await,
        Reply::Error(error) if error.starts_with("WRONGTYPE ")
    ));
    let errorstats = admin.read_text(&["INFO", "errorstats"]).await;
    assert!(errorstats.contains("errorstat_WRONGTYPE:count="));
    let commandstats = admin.read_text(&["INFO", "commandstats"]).await;
    let getstats = commandstats
        .lines()
        .find(|line| line.starts_with("cmdstat_get:"))
        .unwrap();
    assert!(getstats.contains("failed_calls=1"));
    let keyspace = admin.read_text(&["INFO", "keyspace"]).await;
    assert!(keyspace.contains("db0:keys="));
    assert!(keyspace.contains("expires="));
    assert_eq!(admin.cmd(&["CONFIG", "RESETSTAT"]).await, Reply::ok());
    let commandstats = admin.read_text(&["INFO", "commandstats"]).await;
    assert!(!commandstats.contains("cmdstat_ping:"));
    assert!(commandstats.contains("cmdstat_config|resetstat:"));
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_write_holds_exec_with_queued_write_until_unpause() {
    let server = Running::start().await;
    let mut admin = Client::connect(server.addr).await;
    let mut reader = Client::connect(server.addr).await;
    let mut writer = Client::connect(server.addr).await;

    assert_eq!(writer.cmd(&["MULTI"]).await, Reply::ok());
    assert_eq!(
        writer.cmd(&["SET", "pause-exec-key", "value"]).await,
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        admin.cmd(&["CLIENT", "PAUSE", "4000", "WRITE"]).await,
        Reply::ok()
    );
    writer.send(&["EXEC"]).await;
    let mut exec = tokio::spawn(async move { writer.read().await });
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut exec)
            .await
            .is_err(),
        "EXEC with a queued write passed CLIENT PAUSE WRITE"
    );
    assert_eq!(
        reader.cmd(&["GET", "pause-exec-key"]).await,
        Reply::Bulk(None)
    );
    assert_eq!(admin.cmd(&["CLIENT", "UNPAUSE"]).await, Reply::ok());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), &mut exec)
            .await
            .expect("EXEC did not resume after unpause")
            .unwrap(),
        Some(Reply::Array(Some(vec![Reply::ok()])))
    );
    assert_eq!(
        reader.cmd(&["GET", "pause-exec-key"]).await,
        Reply::bulk("value")
    );
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_write_allows_read_only_exec() {
    let server = Running::start().await;
    let mut admin = Client::connect(server.addr).await;
    let mut reader = Client::connect(server.addr).await;
    let mut writer = Client::connect(server.addr).await;

    assert_eq!(
        reader.cmd(&["SET", "pause-read-key", "value"]).await,
        Reply::ok()
    );
    assert_eq!(writer.cmd(&["MULTI"]).await, Reply::ok());
    assert_eq!(
        writer.cmd(&["GET", "pause-read-key"]).await,
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        admin.cmd(&["CLIENT", "PAUSE", "4000", "WRITE"]).await,
        Reply::ok()
    );
    writer.send(&["EXEC"]).await;
    let exec = tokio::spawn(async move { writer.read().await });
    assert_eq!(
        tokio::time::timeout(Duration::from_millis(300), exec)
            .await
            .expect("read-only EXEC was held by CLIENT PAUSE WRITE")
            .unwrap(),
        Some(Reply::Array(Some(vec![Reply::bulk("value")])))
    );
    assert_eq!(admin.cmd(&["CLIENT", "UNPAUSE"]).await, Reply::ok());
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_write_holds_exec_with_queued_publish() {
    let server = Running::start().await;
    let mut admin = Client::connect(server.addr).await;
    let mut subscriber = Client::connect(server.addr).await;
    assert!(matches!(
        subscriber.cmd(&["SUBSCRIBE", "pause-exec-channel"]).await,
        Reply::Array(Some(_))
    ));
    let mut writer = Client::connect(server.addr).await;
    assert_eq!(writer.cmd(&["MULTI"]).await, Reply::ok());
    assert_eq!(
        writer
            .cmd(&["PUBLISH", "pause-exec-channel", "message"])
            .await,
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        admin.cmd(&["CLIENT", "PAUSE", "4000", "WRITE"]).await,
        Reply::ok()
    );
    writer.send(&["EXEC"]).await;
    let mut exec = tokio::spawn(async move { writer.read().await });
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut exec)
            .await
            .is_err(),
        "EXEC with a queued PUBLISH passed CLIENT PAUSE WRITE"
    );
    assert_eq!(admin.cmd(&["CLIENT", "UNPAUSE"]).await, Reply::ok());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), &mut exec)
            .await
            .expect("PUBLISH EXEC did not resume after unpause")
            .unwrap(),
        Some(Reply::Array(Some(vec![Reply::Int(1)])))
    );
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), subscriber.read())
            .await
            .expect("subscriber did not receive queued PUBLISH"),
        Some(Reply::Array(Some(_)))
    ));
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killing_client_held_in_exec_discards_transaction() {
    let server = Running::start().await;
    let mut admin = Client::connect(server.addr).await;
    let mut reader = Client::connect(server.addr).await;
    let mut writer = Client::connect(server.addr).await;
    let writer_id = client_id(&mut writer).await.to_string();

    assert_eq!(writer.cmd(&["MULTI"]).await, Reply::ok());
    assert_eq!(
        writer.cmd(&["SET", "pause-kill-key", "value"]).await,
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        admin.cmd(&["CLIENT", "PAUSE", "4000", "WRITE"]).await,
        Reply::ok()
    );
    writer.send(&["EXEC"]).await;
    let mut exec = tokio::spawn(async move { writer.read().await });
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut exec)
            .await
            .is_err(),
        "EXEC with a queued write passed CLIENT PAUSE WRITE"
    );
    assert_eq!(
        admin.cmd(&["CLIENT", "KILL", "ID", &writer_id]).await,
        Reply::Int(1)
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), &mut exec)
            .await
            .expect("CLIENT KILL did not interrupt the paused EXEC")
            .unwrap(),
        None
    );
    assert_eq!(
        reader.cmd(&["GET", "pause-kill-key"]).await,
        Reply::Bulk(None)
    );
    assert_eq!(admin.cmd(&["CLIENT", "UNPAUSE"]).await, Reply::ok());
    assert_eq!(
        reader.cmd(&["GET", "pause-kill-key"]).await,
        Reply::Bulk(None)
    );
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_write_holds_writes_queued_after_pause_begins() {
    let server = Running::start().await;
    let mut admin = Client::connect(server.addr).await;
    let mut reader = Client::connect(server.addr).await;
    let mut writer = Client::connect(server.addr).await;

    assert_eq!(writer.cmd(&["MULTI"]).await, Reply::ok());
    assert_eq!(
        admin.cmd(&["CLIENT", "PAUSE", "4000", "WRITE"]).await,
        Reply::ok()
    );
    writer.send(&["SET", "pause-queue-key", "value"]).await;
    let mut queued = tokio::spawn(async move {
        let reply = writer.read().await;
        (writer, reply)
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut queued)
            .await
            .is_err(),
        "write inside MULTI was queued during CLIENT PAUSE WRITE"
    );
    assert_eq!(
        reader.cmd(&["GET", "pause-queue-key"]).await,
        Reply::Bulk(None)
    );
    assert_eq!(admin.cmd(&["CLIENT", "UNPAUSE"]).await, Reply::ok());
    let (mut writer, queued_reply) = tokio::time::timeout(Duration::from_secs(1), &mut queued)
        .await
        .expect("queued write did not resume after unpause")
        .unwrap();
    assert_eq!(queued_reply, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(
        writer.cmd(&["EXEC"]).await,
        Reply::Array(Some(vec![Reply::ok()]))
    );
    assert_eq!(
        reader.cmd(&["GET", "pause-queue-key"]).await,
        Reply::bulk("value")
    );
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replication_links_are_registered_with_redis_roles() {
    let leader = Running::start().await;
    let follower = Running::with_config(Config {
        addr: ([127, 0, 0, 1], 0).into(),
        shards: 16,
        repl: ReplConfig {
            replicaof: Some(("127.0.0.1".to_owned(), leader.addr.port())),
            ..ReplConfig::default()
        },
        ..Config::default()
    })
    .await;

    eventually("replication roles registered", || {
        let master = follower
            .shared
            .metrics
            .introspection
            .clients()
            .iter()
            .any(|entry| entry.snapshot().role_flag == Some('M'));
        let replica = leader
            .shared
            .metrics
            .introspection
            .clients()
            .iter()
            .any(|entry| entry.snapshot().role_flag == Some('S'));
        master && replica
    })
    .await;

    let mut follower_client = Client::connect(follower.addr).await;
    let master_list = follower_client
        .read_text(&["CLIENT", "LIST", "TYPE", "master"])
        .await;
    assert!(master_list.contains("flags=M"));
    let mut leader_client = Client::connect(leader.addr).await;
    let replica_list = leader_client
        .read_text(&["CLIENT", "LIST", "TYPE", "replica"])
        .await;
    assert!(replica_list.contains("flags=S"));

    let master_id = follower
        .shared
        .metrics
        .introspection
        .clients()
        .into_iter()
        .find(|entry| entry.snapshot().role_flag == Some('M'))
        .unwrap()
        .id;
    assert_eq!(
        follower_client
            .cmd(&["CLIENT", "KILL", "TYPE", "master"])
            .await,
        Reply::Int(1)
    );
    eventually("master link reconnected", || {
        let clients = follower.shared.metrics.introspection.clients();
        !clients.iter().any(|entry| entry.id == master_id)
            && clients
                .iter()
                .any(|entry| entry.snapshot().role_flag == Some('M'))
    })
    .await;

    eventually("replica link reconnected on leader", || {
        leader
            .shared
            .metrics
            .introspection
            .clients()
            .iter()
            .any(|entry| entry.snapshot().role_flag == Some('S'))
    })
    .await;
    let replica_id = leader
        .shared
        .metrics
        .introspection
        .clients()
        .into_iter()
        .find(|entry| entry.snapshot().role_flag == Some('S'))
        .unwrap()
        .id;
    assert_eq!(
        leader_client
            .cmd(&["CLIENT", "KILL", "TYPE", "replica"])
            .await,
        Reply::Int(1)
    );
    eventually("replica link reconnected", || {
        let clients = leader.shared.metrics.introspection.clients();
        !clients.iter().any(|entry| entry.id == replica_id)
            && clients
                .iter()
                .any(|entry| entry.snapshot().role_flag == Some('S'))
    })
    .await;
    follower.stop().await;
    leader.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn client_registry_survives_concurrent_list_and_kill_stress() {
    let server = Running::start().await;
    let mut targets = Vec::new();
    let mut ids = Vec::new();
    for _ in 0..64 {
        let mut client = Client::connect(server.addr).await;
        ids.push(client_id(&mut client).await);
        targets.push(client);
    }
    let churn_addr = server.addr;
    let churn = tokio::spawn(async move {
        for _ in 0..64 {
            let mut client = Client::connect(churn_addr).await;
            let _ = client_id(&mut client).await;
            drop(client);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    let mut control = Client::connect(server.addr).await;
    let listing = tokio::spawn(async move {
        for _ in 0..64 {
            let response = control.cmd(&["CLIENT", "LIST"]).await;
            assert!(matches!(response, Reply::Bulk(Some(_))));
        }
        control
    });
    let mut killers = Vec::new();
    for _ in 0..4 {
        killers.push(Client::connect(server.addr).await);
    }
    let kill_tasks = killers
        .into_iter()
        .enumerate()
        .map(|(index, mut killer)| {
            let ids = ids
                .iter()
                .skip(index * 16)
                .take(16)
                .copied()
                .collect::<Vec<_>>();
            tokio::spawn(async move {
                for id in ids {
                    assert_eq!(
                        killer.cmd(&["CLIENT", "KILL", "ID", &id.to_string()]).await,
                        Reply::Int(1)
                    );
                }
            })
        })
        .collect::<Vec<_>>();
    for task in kill_tasks {
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("concurrent kill timed out")
            .unwrap();
    }
    drop(targets);
    drop(listing.await.unwrap());
    churn.await.unwrap();
    eventually("all connections disconnected", || {
        server
            .shared
            .metrics
            .connections_active
            .load(std::sync::atomic::Ordering::Relaxed)
            == 0
    })
    .await;
    assert!(server.shared.metrics.introspection.clients().is_empty());
    server.stop().await;
}
