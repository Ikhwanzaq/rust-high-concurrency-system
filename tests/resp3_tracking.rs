use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rhcs::resp::{encode_command, parse_reply, Reply};
use rhcs::server::{Config, Server};
use rhcs::store::Eviction;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

struct Running {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<std::io::Result<()>>,
}

async fn start() -> Running {
    start_with_config(Config {
        addr: ([127, 0, 0, 1], 0).into(),
        shards: 8,
        ..Config::default()
    })
    .await
}

async fn start_with_config(config: Config) -> Running {
    let server = Server::bind(config).await.unwrap();
    let addr = server.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(server.run(async move {
        let _ = stopped.await;
    }));
    Running { addr, stop, task }
}

impl Running {
    async fn stop(self) {
        let _ = self.stop.send(());
        tokio::time::timeout(Duration::from_secs(5), self.task)
            .await
            .expect("server shutdown timed out")
            .unwrap()
            .unwrap();
    }
}

struct Client {
    stream: TcpStream,
    buffer: BytesMut,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Client {
        Client {
            stream: TcpStream::connect(addr).await.unwrap(),
            buffer: BytesMut::new(),
        }
    }

    async fn command(&mut self, args: &[&[u8]]) -> Reply {
        let mut request = BytesMut::new();
        encode_command(&mut request, args);
        self.stream.write_all(&request).await.unwrap();
        self.read_reply().await
    }

    async fn read_reply(&mut self) -> Reply {
        match read_reply_from(&mut self.stream, &mut self.buffer).await {
            Ok(Some(reply)) => reply,
            Ok(None) => panic!("server closed the connection"),
            Err(error) => panic!("failed to read server reply: {error}"),
        }
    }
}

async fn read_reply_from(
    stream: &mut (impl AsyncRead + Unpin),
    buffer: &mut BytesMut,
) -> std::io::Result<Option<Reply>> {
    loop {
        if let Some(reply) = parse_reply(buffer).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, format!("{error:?}"))
        })? {
            return Ok(Some(reply));
        }
        let count = stream.read_buf(buffer).await?;
        if count == 0 {
            return Ok(None);
        }
    }
}

fn map_value<'a>(map: &'a [(Reply, Reply)], key: &[u8]) -> Option<&'a Reply> {
    map.iter().find_map(|(name, value)| match name {
        Reply::Bulk(Some(name)) if name.as_ref() == key => Some(value),
        _ => None,
    })
}

fn push_keys(reply: Reply) -> Vec<Bytes> {
    let Reply::Push(values) = reply else {
        panic!("expected invalidation push, got {reply:?}");
    };
    assert_eq!(values.first(), Some(&Reply::bulk("invalidate")));
    match values.get(1) {
        Some(Reply::Null) => Vec::new(),
        Some(Reply::Array(Some(keys))) => keys
            .iter()
            .map(|key| match key {
                Reply::Bulk(Some(key)) => key.clone(),
                other => panic!("unexpected invalidation key {other:?}"),
            })
            .collect(),
        other => panic!("unexpected invalidation payload {other:?}"),
    }
}

async fn read_push(client: &mut Client) -> Vec<Bytes> {
    let reply = tokio::time::timeout(Duration::from_secs(2), client.read_reply())
        .await
        .expect("timed out waiting for invalidation push");
    push_keys(reply)
}

async fn assert_invalidations(tracked: &mut Client, expected: &[&[u8]]) {
    let expected = expected
        .iter()
        .map(|key| Bytes::copy_from_slice(key))
        .collect::<HashSet<_>>();
    let mut actual = HashSet::new();
    while !expected.is_subset(&actual) {
        let next = read_push(tracked).await;
        assert!(!next.is_empty(), "timed out waiting for invalidations");
        actual.extend(next);
    }
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn resp3_pubsub_pushes_mix_with_normal_commands() {
    let server = start().await;
    let mut subscriber = Client::connect(server.addr).await;
    assert!(matches!(
        subscriber.command(&[b"HELLO", b"3"]).await,
        Reply::Map(_)
    ));
    assert!(matches!(
        subscriber.command(&[b"SUBSCRIBE", b"events"]).await,
        Reply::Push(_)
    ));
    assert_eq!(
        subscriber.command(&[b"SET", b"ordinary", b"value"]).await,
        Reply::ok()
    );
    assert_eq!(
        subscriber.command(&[b"GET", b"ordinary"]).await,
        Reply::bulk("value")
    );
    let mut publisher = Client::connect(server.addr).await;
    assert_eq!(
        publisher
            .command(&[b"PUBLISH", b"events", b"changed"])
            .await,
        Reply::Int(1)
    );
    let Reply::Push(message) = subscriber.read_reply().await else {
        panic!("expected RESP3 Pub/Sub push");
    };
    assert_eq!(
        message,
        vec![
            Reply::bulk("message"),
            Reply::bulk("events"),
            Reply::bulk("changed")
        ]
    );
    server.stop().await;
}

#[tokio::test]
async fn tracking_redirect_delivers_on_invalidation_channel() {
    let server = start().await;
    let mut target = Client::connect(server.addr).await;
    let Reply::Int(target_id) = target.command(&[b"CLIENT", b"ID"]).await else {
        panic!("expected client ID");
    };
    assert!(matches!(
        target
            .command(&[b"SUBSCRIBE", b"__redis__:invalidate"])
            .await,
        Reply::Array(Some(_))
    ));
    let mut tracker = Client::connect(server.addr).await;
    assert!(matches!(
        tracker.command(&[b"HELLO", b"3"]).await,
        Reply::Map(_)
    ));
    assert_eq!(
        tracker
            .command(&[
                b"CLIENT",
                b"TRACKING",
                b"ON",
                b"REDIRECT",
                target_id.to_string().as_bytes(),
            ])
            .await,
        Reply::ok()
    );
    assert_eq!(
        tracker.command(&[b"GET", b"redirect-key"]).await,
        Reply::Null
    );
    let mut writer = Client::connect(server.addr).await;
    assert_eq!(
        writer.command(&[b"SET", b"redirect-key", b"value"]).await,
        Reply::ok()
    );
    let Reply::Array(Some(message)) = target.read_reply().await else {
        panic!("expected redirected Pub/Sub message");
    };
    assert_eq!(message[0], Reply::bulk("message"));
    assert_eq!(message[1], Reply::bulk("__redis__:invalidate"));
    assert_eq!(
        message[2],
        Reply::Array(Some(vec![Reply::bulk("redirect-key")]))
    );
    server.stop().await;
}

#[tokio::test]
async fn pubsub_acl_channel_patterns_return_redis_noperm() {
    let server = start().await;
    let mut admin = Client::connect(server.addr).await;
    assert_eq!(
        admin
            .command(&[
                b"ACL",
                b"SETUSER",
                b"channel-user",
                b"on",
                b"nopass",
                b"resetchannels",
                b"&allowed:*",
                b"+subscribe",
                b"+publish",
            ])
            .await,
        Reply::ok()
    );
    let mut user = Client::connect(server.addr).await;
    assert_eq!(
        user.command(&[b"AUTH", b"channel-user", b""]).await,
        Reply::ok()
    );
    assert_eq!(
        user.command(&[b"SUBSCRIBE", b"forbidden"]).await,
        Reply::Error(
            "NOPERM this user has no permissions to access one of the channels used as arguments"
                .into()
        )
    );
    assert_eq!(
        user.command(&[b"PUBLISH", b"forbidden", b"value"]).await,
        Reply::Error(
            "NOPERM this user has no permissions to access one of the channels used as arguments"
                .into()
        )
    );
    server.stop().await;
}

enum ReaderEvent {
    Frame(Reply),
    Disconnected,
    Error(String),
}

struct TrackingCache {
    addr: SocketAddr,
    writer: tokio::net::tcp::OwnedWriteHalf,
    replies: mpsc::UnboundedReceiver<ReaderEvent>,
    push_delay: Duration,
    values: HashMap<Bytes, Option<Bytes>>,
    invalidation_epoch: u64,
}

impl TrackingCache {
    async fn connect(addr: SocketAddr) -> TrackingCache {
        Self::connect_with_push_delay(addr, Duration::ZERO).await
    }

    async fn connect_with_push_delay(addr: SocketAddr, push_delay: Duration) -> TrackingCache {
        let mut client = Client::connect(addr).await;
        client.command(&[b"HELLO", b"3"]).await;
        assert_eq!(
            client.command(&[b"CLIENT", b"TRACKING", b"ON"]).await,
            Reply::ok()
        );
        let Client { stream, mut buffer } = client;
        let (mut reader, writer) = stream.into_split();
        let (reply_sender, replies) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                match read_reply_from(&mut reader, &mut buffer).await {
                    Ok(Some(reply)) => {
                        if matches!(reply, Reply::Push(_)) && !push_delay.is_zero() {
                            tokio::time::sleep(push_delay).await;
                        }
                        if reply_sender.send(ReaderEvent::Frame(reply)).is_err() {
                            break;
                        }
                    }
                    Ok(None) => {
                        let _ = reply_sender.send(ReaderEvent::Disconnected);
                        break;
                    }
                    Err(error) => {
                        let _ = reply_sender.send(ReaderEvent::Error(error.to_string()));
                        break;
                    }
                }
            }
        });
        TrackingCache {
            addr,
            writer,
            replies,
            push_delay,
            values: HashMap::new(),
            invalidation_epoch: 0,
        }
    }

    async fn command(&mut self, args: &[&[u8]]) -> Result<Reply, ()> {
        let mut request = BytesMut::new();
        encode_command(&mut request, args);
        if self.writer.write_all(&request).await.is_err() {
            return Err(());
        }
        loop {
            match self.replies.recv().await {
                Some(ReaderEvent::Frame(reply)) if matches!(&reply, Reply::Push(_)) => {
                    self.apply_invalidation(reply);
                }
                Some(ReaderEvent::Frame(reply)) => return Ok(reply),
                Some(ReaderEvent::Disconnected) => return Err(()),
                Some(ReaderEvent::Error(error)) => {
                    panic!("tracking reader failed: {error}")
                }
                None => panic!("tracking reader task stopped without a disconnect event"),
            }
        }
    }

    async fn get(&mut self, key: &Bytes) -> Option<Bytes> {
        loop {
            if self.replies.is_closed() {
                self.reconnect().await;
                continue;
            }

            if self.values.contains_key(key) {
                if self.drain_available_pushes() {
                    self.reconnect().await;
                    continue;
                }
                if let Some(value) = self.values.get(key) {
                    return value.clone();
                }
            }

            let epoch = self.invalidation_epoch;
            let reply = match self.command(&[b"GET", key]).await {
                Ok(reply) => reply,
                Err(()) => {
                    self.reconnect().await;
                    continue;
                }
            };
            let value = match reply {
                Reply::Bulk(value) => value,
                Reply::Null => None,
                other => panic!("unexpected GET reply {other:?}"),
            };
            if epoch == self.invalidation_epoch {
                self.values.insert(key.clone(), value.clone());
            }
            return value;
        }
    }

    async fn reconnect(&mut self) {
        let replacement = Self::connect_with_push_delay(self.addr, self.push_delay).await;
        self.writer = replacement.writer;
        self.replies = replacement.replies;
        self.values.clear();
        self.invalidation_epoch = self.invalidation_epoch.wrapping_add(1);
    }

    fn drain_available_pushes(&mut self) -> bool {
        let mut disconnected = false;
        while let Ok(event) = self.replies.try_recv() {
            match event {
                ReaderEvent::Frame(reply) => self.apply_invalidation(reply),
                ReaderEvent::Disconnected => {
                    disconnected = true;
                    break;
                }
                ReaderEvent::Error(error) => panic!("tracking reader failed: {error}"),
            }
        }
        disconnected || self.replies.is_closed()
    }

    fn apply_invalidation(&mut self, reply: Reply) {
        self.invalidation_epoch = self.invalidation_epoch.wrapping_add(1);
        let keys = push_keys(reply);
        if keys.is_empty() {
            self.values.clear();
        } else {
            for key in keys {
                self.values.remove(&key);
            }
        }
    }

    async fn drain_pushes(&mut self) {
        match self.command(&[b"PING"]).await {
            Ok(Reply::Simple(reply)) if reply == "PONG" => {}
            Ok(other) => panic!("unexpected PING reply {other:?}"),
            Err(()) => self.reconnect().await,
        }
    }
}

enum PropertyOp {
    Get(Bytes),
    Set(Bytes, Bytes),
    Del(Bytes),
    Expire(Bytes),
    Multi(Bytes, Bytes, Bytes),
    FlushAll,
}

async fn run_cache_case(
    mut cache: TrackingCache,
    operations: Vec<PropertyOp>,
    barrier: Arc<tokio::sync::Barrier>,
) -> TrackingCache {
    barrier.wait().await;
    for operation in operations {
        if let PropertyOp::Get(key) = operation {
            cache.get(&key).await;
        } else {
            panic!("writer operation assigned to a caching client");
        }
        tokio::task::yield_now().await;
    }
    cache
}

async fn run_writer_case(
    mut writer: Client,
    operations: Vec<PropertyOp>,
    barrier: Arc<tokio::sync::Barrier>,
) -> Client {
    barrier.wait().await;
    for operation in operations {
        match operation {
            PropertyOp::Set(key, value) => {
                assert_eq!(writer.command(&[b"SET", &key, &value]).await, Reply::ok());
            }
            PropertyOp::Del(key) => {
                assert!(matches!(
                    writer.command(&[b"DEL", &key]).await,
                    Reply::Int(_)
                ));
            }
            PropertyOp::Expire(key) => {
                assert!(matches!(
                    writer.command(&[b"EXPIRE", &key, b"600"]).await,
                    Reply::Int(_)
                ));
            }
            PropertyOp::Multi(key, other_key, value) => {
                assert_eq!(writer.command(&[b"MULTI"]).await, Reply::ok());
                assert_eq!(
                    writer.command(&[b"SET", &key, &value]).await,
                    Reply::Simple("QUEUED".into())
                );
                assert_eq!(
                    writer.command(&[b"DEL", &other_key]).await,
                    Reply::Simple("QUEUED".into())
                );
                assert_eq!(
                    writer.command(&[b"EXPIRE", &key, b"600"]).await,
                    Reply::Simple("QUEUED".into())
                );
                assert!(matches!(
                    writer.command(&[b"EXEC"]).await,
                    Reply::Array(Some(_))
                ));
            }
            PropertyOp::FlushAll => loop {
                match writer.command(&[b"FLUSHALL"]).await {
                    Reply::Simple(reply) if reply == "OK" => break,
                    Reply::Error(error) if error == "TRYAGAIN key is being migrated" => {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    other => panic!("FLUSHALL failed: {other:?}"),
                }
            },
            PropertyOp::Get(_) => panic!("cache operation assigned to a writer"),
        }
        tokio::task::yield_now().await;
    }
    writer
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp3_shapes_and_tracking_modes() {
    let server = start().await;
    let mut tracked = Client::connect(server.addr).await;
    let mut writer = Client::connect(server.addr).await;

    let hello = tracked.command(&[b"HELLO", b"3"]).await;
    let Reply::Map(hello) = hello else {
        panic!("HELLO 3 did not return a map: {hello:?}");
    };
    assert_eq!(map_value(&hello, b"proto"), Some(&Reply::Int(3)));
    let tracking_info = tracked.command(&[b"CLIENT", b"TRACKINGINFO"]).await;
    assert!(matches!(
        map_value(match &tracking_info {
            Reply::Map(fields) => fields,
            reply => panic!("unexpected CLIENT TRACKINGINFO reply {reply:?}"),
        }, b"flags"),
        Some(Reply::Set(flags)) if flags.is_empty()
    ));
    assert!(matches!(
        map_value(
            match &tracking_info {
                Reply::Map(fields) => fields,
                reply => panic!("unexpected CLIENT TRACKINGINFO reply {reply:?}"),
            },
            b"redirect"
        ),
        Some(Reply::Int(0))
    ));
    assert!(matches!(
        map_value(match &tracking_info {
            Reply::Map(fields) => fields,
            reply => panic!("unexpected CLIENT TRACKINGINFO reply {reply:?}"),
        }, b"prefixes"),
        Some(Reply::Array(Some(prefixes))) if prefixes.is_empty()
    ));
    assert!(matches!(
        tracked.command(&[b"CLIENT", b"ID"]).await,
        Reply::Int(id) if id > 0
    ));
    assert_eq!(
        tracked.command(&[b"CLIENT", b"GETREDIR"]).await,
        Reply::Int(-1)
    );
    assert_eq!(
        tracked
            .command(&[b"CLIENT", b"TRACKING", b"ON", b"REDIRECT", b"1"])
            .await,
        Reply::ok()
    );
    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"OFF"]).await,
        Reply::ok()
    );

    let config = tracked
        .command(&[b"CONFIG", b"GET", b"maxmemory-policy"])
        .await;
    assert!(
        matches!(config, Reply::Map(ref values) if map_value(values, b"maxmemory-policy").is_some())
    );

    assert_eq!(
        writer.command(&[b"HSET", b"h", b"f", b"v"]).await,
        Reply::Int(1)
    );
    assert!(matches!(
        tracked.command(&[b"HGETALL", b"h"]).await,
        Reply::Map(ref values) if map_value(values, b"f") == Some(&Reply::bulk("v"))
    ));

    assert_eq!(
        writer.command(&[b"ZADD", b"z", b"1.5", b"m"]).await,
        Reply::Int(1)
    );
    assert!(matches!(
        tracked.command(&[b"ZSCORE", b"z", b"m"]).await,
        Reply::Double(_)
    ));
    assert!(matches!(
        tracked
            .command(&[b"ZRANGE", b"z", b"0", b"-1", b"WITHSCORES"])
            .await,
        Reply::Array(Some(values))
            if matches!(values.as_slice(), [Reply::Array(Some(pair))] if matches!(pair.as_slice(), [Reply::Bulk(Some(_)), Reply::Double(_)]))
    ));
    let lua_reply = tracked
        .command(&[
            b"EVAL",
            b"redis.setresp(3); local m=redis.call('hgetall',KEYS[1]); local d=redis.call('zscore',KEYS[2],ARGV[1]); return {m,d,true,false}",
            b"2",
            b"h",
            b"z",
            b"m",
        ])
        .await;
    assert!(
        matches!(
            &lua_reply,
            Reply::Array(Some(values))
                if matches!(values.as_slice(), [Reply::Map(_), Reply::Double(_), Reply::Boolean(true), Reply::Boolean(false)])
        ),
        "unexpected Lua RESP3 reply: {lua_reply:?}"
    );
    let lua_set = tracked
        .command(&[
            b"EVAL",
            b"redis.setresp(3); return {set={a=true,b=true}}",
            b"0",
        ])
        .await;
    let Reply::Set(lua_set) = lua_set else {
        panic!("unexpected Lua RESP3 set reply {lua_set:?}");
    };
    assert_eq!(lua_set.len(), 2);
    assert!(lua_set.contains(&Reply::bulk("a")));
    assert!(lua_set.contains(&Reply::bulk("b")));
    assert_eq!(
        tracked
            .command(&[b"EVAL", b"redis.setresp(3); return {double=1.25}", b"0"])
            .await,
        Reply::Double("1.25".into())
    );
    assert_eq!(
        tracked
            .command(&[b"EVAL", b"redis.setresp(3); return nil", b"0"])
            .await,
        Reply::Null
    );

    let xadd_reply = tokio::time::timeout(
        Duration::from_secs(2),
        writer.command(&[b"XADD", b"s", b"*", b"f", b"v"]),
    )
    .await
    .expect("XADD did not reply");
    let stream_id = match xadd_reply {
        Reply::Bulk(Some(id)) => id,
        reply => panic!("unexpected XADD reply {reply:?}"),
    };
    let xread_reply = tokio::time::timeout(
        Duration::from_secs(2),
        tracked.command(&[b"XREAD", b"STREAMS", b"s", b"0-0"]),
    )
    .await
    .unwrap_or_else(|_| panic!("XREAD timed out with bytes {:?}", tracked.buffer));
    let streams = match xread_reply {
        Reply::Map(streams) => streams,
        reply => panic!("unexpected XREAD reply {reply:?}"),
    };
    let stream_entries = match map_value(&streams, b"s") {
        Some(Reply::Array(Some(entries))) => entries,
        reply => panic!("unexpected XREAD stream entry {reply:?}"),
    };
    assert!(matches!(
        stream_entries.as_slice(),
        [Reply::Array(Some(entry))]
            if matches!(entry.as_slice(), [Reply::Bulk(Some(id)), _] if id == &stream_id)
    ));
    assert!(matches!(
        tracked.command(&[b"XINFO", b"STREAM", b"s"]).await,
        Reply::Map(ref values) if map_value(values, b"length") == Some(&Reply::Int(1))
    ));
    assert_eq!(
        tracked
            .command(&[b"XGROUP", b"CREATE", b"s", b"g", b"0"])
            .await,
        Reply::ok()
    );
    let groups = tracked.command(&[b"XINFO", b"GROUPS", b"s"]).await;
    assert!(matches!(
        groups,
        Reply::Array(Some(groups))
            if matches!(groups.as_slice(), [Reply::Map(fields)]
                if matches!(map_value(fields, b"name"), Some(Reply::Bulk(Some(name))) if name.as_ref() == b"g")
                && map_value(fields, b"entries-read") == Some(&Reply::Null))
    ));
    assert!(matches!(
        tracked
            .command(&[
                b"XREADGROUP",
                b"GROUP",
                b"g",
                b"consumer",
                b"COUNT",
                b"1",
                b"STREAMS",
                b"s",
                b">",
            ])
            .await,
        Reply::Map(ref streams) if streams.len() == 1
    ));
    let read_groups = tracked.command(&[b"XINFO", b"GROUPS", b"s"]).await;
    assert!(matches!(
        read_groups,
        Reply::Array(Some(groups))
            if matches!(groups.as_slice(), [Reply::Map(fields)]
                if map_value(fields, b"entries-read") == Some(&Reply::Int(1))
                && map_value(fields, b"lag") == Some(&Reply::Int(0)))
    ));
    assert!(matches!(
        tracked
            .command(&[b"XINFO", b"CONSUMERS", b"s", b"g"])
            .await,
        Reply::Array(Some(consumers))
            if matches!(consumers.as_slice(), [Reply::Map(fields)] if matches!(map_value(fields, b"name"), Some(Reply::Bulk(Some(name))) if name.as_ref() == b"consumer"))
    ));
    let mut blocking = Client::connect(server.addr).await;
    assert!(matches!(
        blocking.command(&[b"HELLO", b"3"]).await,
        Reply::Map(_)
    ));
    let mut request = BytesMut::new();
    encode_command(
        &mut request,
        &[
            &b"XREAD"[..],
            &b"BLOCK"[..],
            &b"1000"[..],
            &b"STREAMS"[..],
            &b"s"[..],
            stream_id.as_ref(),
        ],
    );
    blocking.stream.write_all(&request).await.unwrap();
    assert!(matches!(
        writer.command(&[b"XADD", b"s", b"*", b"f", b"next"]).await,
        Reply::Bulk(Some(_))
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), blocking.read_reply())
            .await
            .expect("blocking XREAD did not reply"),
        Reply::Map(ref streams) if streams.len() == 1
    ));

    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"ON"]).await,
        Reply::ok()
    );
    assert_eq!(tracked.command(&[b"GET", b"watched"]).await, Reply::Null);
    assert_eq!(
        writer.command(&[b"SET", b"watched", b"value"]).await,
        Reply::ok()
    );
    assert_eq!(
        read_push(&mut tracked).await,
        vec![Bytes::from_static(b"watched")]
    );

    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"OFF"]).await,
        Reply::ok()
    );
    assert_eq!(
        tracked
            .command(&[b"CLIENT", b"TRACKING", b"ON", b"NOLOOP"])
            .await,
        Reply::ok()
    );
    assert_eq!(
        tracked.command(&[b"GET", b"watched"]).await,
        Reply::bulk("value")
    );
    assert_eq!(
        tracked.command(&[b"SET", b"watched", b"self"]).await,
        Reply::ok()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(25), tracked.read_reply())
            .await
            .is_err()
    );
    assert_eq!(
        tracked.command(&[b"GET", b"watched"]).await,
        Reply::bulk("self")
    );
    assert_eq!(
        writer.command(&[b"SET", b"watched", b"other"]).await,
        Reply::ok()
    );
    assert_eq!(
        read_push(&mut tracked).await,
        vec![Bytes::from_static(b"watched")]
    );

    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"OFF"]).await,
        Reply::ok()
    );
    assert_eq!(
        tracked
            .command(&[b"CLIENT", b"TRACKING", b"ON", b"OPTOUT"])
            .await,
        Reply::ok()
    );
    tracked.command(&[b"GET", b"optout:yes"]).await;
    tracked.command(&[b"CLIENT", b"CACHING", b"NO"]).await;
    tracked.command(&[b"GET", b"optout:no"]).await;
    writer.command(&[b"SET", b"optout:yes", b"v"]).await;
    writer.command(&[b"SET", b"optout:no", b"v"]).await;
    assert_eq!(
        read_push(&mut tracked).await,
        vec![Bytes::from_static(b"optout:yes")]
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(25), tracked.read_reply())
            .await
            .is_err()
    );

    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"OFF"]).await,
        Reply::ok()
    );
    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"ON"]).await,
        Reply::ok()
    );
    tracked.command(&[b"GET", b"multi:a"]).await;
    tracked.command(&[b"GET", b"multi:b"]).await;
    assert_eq!(writer.command(&[b"MULTI"]).await, Reply::ok());
    assert_eq!(
        writer.command(&[b"SET", b"multi:a", b"1"]).await,
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        writer.command(&[b"SET", b"multi:b", b"2"]).await,
        Reply::Simple("QUEUED".into())
    );
    assert!(matches!(
        writer.command(&[b"EXEC"]).await,
        Reply::Array(Some(_))
    ));
    let mut multi_keys = read_push(&mut tracked).await;
    multi_keys.sort();
    assert_eq!(
        multi_keys,
        vec![
            Bytes::from_static(b"multi:a"),
            Bytes::from_static(b"multi:b")
        ]
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(25), tracked.read_reply())
            .await
            .is_err()
    );

    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"OFF"]).await,
        Reply::ok()
    );
    assert_eq!(
        tracked
            .command(&[
                b"CLIENT",
                b"TRACKING",
                b"ON",
                b"BCAST",
                b"PREFIX",
                b"watch:",
            ])
            .await,
        Reply::ok()
    );
    writer.command(&[b"SET", b"watch:key", b"v"]).await;
    assert_eq!(
        read_push(&mut tracked).await,
        vec![Bytes::from_static(b"watch:key")]
    );
    writer.command(&[b"SET", b"other:key", b"v"]).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(25), tracked.read_reply())
            .await
            .is_err()
    );

    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"OFF"]).await,
        Reply::ok()
    );
    assert_eq!(
        tracked
            .command(&[b"CLIENT", b"TRACKING", b"ON", b"OPTIN"])
            .await,
        Reply::ok()
    );
    tracked.command(&[b"GET", b"optin"]).await;
    writer.command(&[b"SET", b"optin", b"no-cache"]).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(25), tracked.read_reply())
            .await
            .is_err()
    );
    assert_eq!(
        tracked.command(&[b"CLIENT", b"CACHING", b"YES"]).await,
        Reply::ok()
    );
    tracked.command(&[b"GET", b"optin"]).await;
    writer.command(&[b"SET", b"optin", b"cached"]).await;
    assert_eq!(
        read_push(&mut tracked).await,
        vec![Bytes::from_static(b"optin")]
    );

    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"OFF"]).await,
        Reply::ok()
    );
    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"ON"]).await,
        Reply::ok()
    );
    tracked.command(&[b"GET", b"flush-me"]).await;
    assert_eq!(writer.command(&[b"FLUSHALL"]).await, Reply::ok());
    assert!(read_push(&mut tracked).await.is_empty());
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tracking_invalidates_set_reads_after_sadd() {
    let server = start().await;
    let mut tracked = Client::connect(server.addr).await;
    let mut writer = Client::connect(server.addr).await;
    assert!(matches!(
        tracked.command(&[b"HELLO", b"3"]).await,
        Reply::Map(_)
    ));
    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"ON"]).await,
        Reply::ok()
    );
    let _ = tracked.command(&[b"SMEMBERS", b"tracking:set"]).await;
    assert_eq!(
        writer.command(&[b"SADD", b"tracking:set", b"member"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        read_push(&mut tracked).await,
        vec![Bytes::from_static(b"tracking:set")]
    );
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tracking_invalidates_every_command_coverage_write_key() {
    let server = start().await;
    let mut tracked = Client::connect(server.addr).await;
    let mut writer = Client::connect(server.addr).await;
    assert!(matches!(
        tracked.command(&[b"HELLO", b"3"]).await,
        Reply::Map(_)
    ));
    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"ON"]).await,
        Reply::ok()
    );

    assert_eq!(
        writer.command(&[b"SET", b"rename:src", b"value"]).await,
        Reply::ok()
    );
    tracked.command(&[b"EXISTS", b"rename:src"]).await;
    tracked.command(&[b"EXISTS", b"rename:dst"]).await;
    assert_eq!(
        writer
            .command(&[b"RENAME", b"rename:src", b"rename:dst"])
            .await,
        Reply::ok()
    );
    assert_invalidations(&mut tracked, &[b"rename:src", b"rename:dst"]).await;

    writer.command(&[b"ZADD", b"union:a", b"1", b"a"]).await;
    writer.command(&[b"ZADD", b"union:b", b"2", b"b"]).await;
    tracked.command(&[b"EXISTS", b"union:dst"]).await;
    assert_eq!(
        writer
            .command(&[b"ZUNIONSTORE", b"union:dst", b"2", b"union:a", b"union:b",])
            .await,
        Reply::Int(2)
    );
    assert_invalidations(&mut tracked, &[b"union:dst"]).await;

    writer
        .command(&[b"RPUSH", b"coverage:list", b"a", b"c"])
        .await;
    tracked.command(&[b"LLEN", b"coverage:list"]).await;
    assert_eq!(
        writer
            .command(&[b"LINSERT", b"coverage:list", b"BEFORE", b"c", b"b"])
            .await,
        Reply::Int(3)
    );
    assert_invalidations(&mut tracked, &[b"coverage:list"]).await;

    tracked.command(&[b"LLEN", b"coverage:list"]).await;
    assert!(matches!(
        writer
            .command(&[b"LMPOP", b"1", b"coverage:list", b"LEFT", b"COUNT", b"1",])
            .await,
        Reply::Array(Some(_))
    ));
    assert_invalidations(&mut tracked, &[b"coverage:list"]).await;

    writer
        .command(&[b"RPUSH", b"sort:source", b"2", b"1"])
        .await;
    tracked.command(&[b"EXISTS", b"sort:dst"]).await;
    assert_eq!(
        writer
            .command(&[b"SORT", b"sort:source", b"STORE", b"sort:dst"])
            .await,
        Reply::Int(2)
    );
    assert_invalidations(&mut tracked, &[b"sort:dst"]).await;
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn randomized_local_cache_consistency() {
    let server = start().await;
    let mut writer0 = Client::connect(server.addr).await;
    assert_eq!(writer0.command(&[b"FLUSHALL"]).await, Reply::ok());
    let keys: Vec<_> = (0..24)
        .map(|index| Bytes::from(format!("property:{index}")))
        .collect();
    for (index, key) in keys.iter().enumerate() {
        let value = Bytes::from(format!("initial-{index}"));
        assert_eq!(writer0.command(&[b"SET", key, &value]).await, Reply::ok());
    }
    let mut writer1 = Client::connect(server.addr).await;
    let mut cache0 = TrackingCache::connect(server.addr).await;
    let mut cache1 = TrackingCache::connect(server.addr).await;
    let mut cache2 = TrackingCache::connect(server.addr).await;
    let mut cache3 = TrackingCache::connect(server.addr).await;
    for key in &keys {
        cache0.get(key).await;
        cache1.get(key).await;
        cache2.get(key).await;
        cache3.get(key).await;
    }

    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    for case in 0..200 {
        let mut cache_operations: [Vec<PropertyOp>; 4] = std::array::from_fn(|_| Vec::new());
        let mut writer_operations: [Vec<PropertyOp>; 2] = std::array::from_fn(|_| Vec::new());
        for step in 0..500 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let kind = if step < 6 {
                step
            } else {
                ((seed >> 24) % 6) as usize
            };
            let key = keys[((seed >> 32) as usize) % keys.len()].clone();
            let writer = if step < 6 {
                step % writer_operations.len()
            } else {
                ((seed >> 16) as usize) % writer_operations.len()
            };
            match kind {
                0 => {
                    let cache = ((seed >> 8) as usize) % cache_operations.len();
                    cache_operations[cache].push(PropertyOp::Get(key));
                }
                1 => writer_operations[writer].push(PropertyOp::Set(
                    key,
                    Bytes::from(format!("value-{case}-{step}-{seed}")),
                )),
                2 => writer_operations[writer].push(PropertyOp::Del(key)),
                3 => writer_operations[writer].push(PropertyOp::Expire(key)),
                4 => {
                    let other_key = keys[((seed >> 40) as usize) % keys.len()].clone();
                    writer_operations[writer].push(PropertyOp::Multi(
                        key,
                        other_key,
                        Bytes::from(format!("multi-{case}-{step}-{seed}")),
                    ));
                }
                5 => writer_operations[writer].push(PropertyOp::FlushAll),
                _ => unreachable!(),
            }
        }
        assert_eq!(
            cache_operations.iter().map(Vec::len).sum::<usize>()
                + writer_operations.iter().map(Vec::len).sum::<usize>(),
            500
        );

        let [cache_ops0, cache_ops1, cache_ops2, cache_ops3] = cache_operations;
        let [writer_ops0, writer_ops1] = writer_operations;
        let barrier = Arc::new(tokio::sync::Barrier::new(6));
        let (
            cache0_result,
            cache1_result,
            cache2_result,
            cache3_result,
            writer0_result,
            writer1_result,
        ) = tokio::join!(
            tokio::spawn(run_cache_case(cache0, cache_ops0, Arc::clone(&barrier))),
            tokio::spawn(run_cache_case(cache1, cache_ops1, Arc::clone(&barrier))),
            tokio::spawn(run_cache_case(cache2, cache_ops2, Arc::clone(&barrier))),
            tokio::spawn(run_cache_case(cache3, cache_ops3, Arc::clone(&barrier))),
            tokio::spawn(run_writer_case(writer0, writer_ops0, Arc::clone(&barrier),)),
            tokio::spawn(run_writer_case(writer1, writer_ops1, Arc::clone(&barrier),)),
        );
        cache0 = cache0_result.unwrap();
        cache1 = cache1_result.unwrap();
        cache2 = cache2_result.unwrap();
        cache3 = cache3_result.unwrap();
        writer0 = writer0_result.unwrap();
        writer1 = writer1_result.unwrap();

        tokio::join!(
            cache0.drain_pushes(),
            cache1.drain_pushes(),
            cache2.drain_pushes(),
            cache3.drain_pushes(),
        );
        let mut stale_entries = 0;
        for cache in [&cache0, &cache1, &cache2, &cache3] {
            for (cached_key, cached_value) in &cache.values {
                let truth = match writer0.command(&[b"GET", cached_key]).await {
                    Reply::Bulk(value) => value,
                    Reply::Null => None,
                    other => panic!("unexpected truth GET reply {other:?}"),
                };
                if cached_value != &truth {
                    stale_entries += 1;
                    eprintln!(
                        "stale cache entry case={case} key={cached_key:?} cached={cached_value:?} truth={truth:?}"
                    );
                }
            }
        }
        assert_eq!(stale_entries, 0, "stale cache entries after case {case}");
    }
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tracking_cache_drain_waits_for_delayed_invalidation() {
    let server = start().await;
    let key = Bytes::from_static(b"property:13");
    let mut writer = Client::connect(server.addr).await;
    assert_eq!(writer.command(&[b"SET", &key, b"old"]).await, Reply::ok());
    let mut cache =
        TrackingCache::connect_with_push_delay(server.addr, Duration::from_millis(100)).await;

    assert_eq!(cache.get(&key).await, Some(Bytes::from_static(b"old")));
    assert_eq!(writer.command(&[b"SET", &key, b"new"]).await, Reply::ok());
    cache.drain_pushes().await;

    assert!(!cache.values.contains_key(&key));
    assert_eq!(cache.get(&key).await, Some(Bytes::from_static(b"new")));
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expiry_and_migration_invalidate_tracked_keys() {
    let source = start().await;
    let target = start().await;
    let mut tracked = Client::connect(source.addr).await;
    let mut writer = Client::connect(source.addr).await;
    let mut target_client = Client::connect(target.addr).await;
    tracked.command(&[b"HELLO", b"3"]).await;
    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"ON"]).await,
        Reply::ok()
    );

    writer.command(&[b"SET", b"expiring", b"value"]).await;
    tracked.command(&[b"GET", b"expiring"]).await;
    writer.command(&[b"PEXPIRE", b"expiring", b"40"]).await;
    assert_eq!(
        read_push(&mut tracked).await,
        vec![Bytes::from_static(b"expiring")]
    );
    tracked.command(&[b"GET", b"expiring"]).await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        writer.command(&[b"GET", b"expiring"]).await,
        Reply::Bulk(None)
    );
    assert_eq!(
        read_push(&mut tracked).await,
        vec![Bytes::from_static(b"expiring")]
    );

    writer.command(&[b"SET", b"moving", b"value"]).await;
    tracked.command(&[b"GET", b"moving"]).await;
    let target_port = target.addr.port().to_string();
    assert_eq!(
        writer
            .command(&[
                b"MIGRATE",
                b"127.0.0.1",
                target_port.as_bytes(),
                b"moving",
                b"0",
                b"2000",
            ])
            .await,
        Reply::ok()
    );
    assert_eq!(
        read_push(&mut tracked).await,
        vec![Bytes::from_static(b"moving")]
    );
    assert_eq!(
        writer.command(&[b"GET", b"moving"]).await,
        Reply::Bulk(None)
    );
    assert_eq!(
        target_client.command(&[b"GET", b"moving"]).await,
        Reply::bulk("value")
    );
    source.stop().await;
    target.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_applied_write_invalidates_local_tracking() {
    let leader = start().await;
    let follower = start().await;
    let mut follower_admin = Client::connect(follower.addr).await;
    let leader_port = leader.addr.port().to_string();
    assert_eq!(
        follower_admin
            .command(&[b"REPLICAOF", b"127.0.0.1", leader_port.as_bytes(),])
            .await,
        Reply::ok()
    );
    let mut synchronized = false;
    for _ in 0..200 {
        if matches!(
            follower_admin.command(&[b"INFO"]).await,
            Reply::Bulk(Some(info))
                if String::from_utf8_lossy(&info).contains("master_link_status:up")
                    && String::from_utf8_lossy(&info).contains("master_sync_in_progress:0")
        ) {
            synchronized = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(synchronized, "follower did not synchronize");

    let mut leader_client = Client::connect(leader.addr).await;
    assert_eq!(
        leader_client
            .command(&[b"SET", b"follower:key", b"first"])
            .await,
        Reply::ok()
    );
    assert_eq!(
        leader_client.command(&[b"WAIT", b"1", b"5000"]).await,
        Reply::Int(1)
    );
    let mut tracked = Client::connect(follower.addr).await;
    tracked.command(&[b"HELLO", b"3"]).await;
    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"ON"]).await,
        Reply::ok()
    );
    assert_eq!(
        tracked.command(&[b"GET", b"follower:key"]).await,
        Reply::bulk("first")
    );
    assert_eq!(
        leader_client
            .command(&[b"SET", b"follower:key", b"second"])
            .await,
        Reply::ok()
    );
    assert_eq!(
        leader_client.command(&[b"WAIT", b"1", b"5000"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        read_push(&mut tracked).await,
        vec![Bytes::from_static(b"follower:key")]
    );
    leader.stop().await;
    follower.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maxmemory_eviction_invalidates_tracked_key() {
    let server = start_with_config(Config {
        addr: ([127, 0, 0, 1], 0).into(),
        shards: 1,
        maxmemory: 700,
        eviction: Eviction::AllKeysRandom,
        ..Config::default()
    })
    .await;
    let mut tracked = Client::connect(server.addr).await;
    let mut writer = Client::connect(server.addr).await;
    tracked.command(&[b"HELLO", b"3"]).await;
    tracked.command(&[b"CLIENT", b"TRACKING", b"ON"]).await;
    let value = Bytes::from(vec![b'a'; 500]);
    writer.command(&[b"SET", b"evicted", &value]).await;
    tracked.command(&[b"GET", b"evicted"]).await;
    writer.command(&[b"SET", b"replacement", &value]).await;
    assert_eq!(
        read_push(&mut tracked).await,
        vec![Bytes::from_static(b"evicted")]
    );
    assert_eq!(
        writer.command(&[b"GET", b"evicted"]).await,
        Reply::Bulk(None)
    );
    server.stop().await;
}
