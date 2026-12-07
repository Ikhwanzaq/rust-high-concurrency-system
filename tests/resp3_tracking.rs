use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rhcs::resp::{encode_command, parse_reply, Reply};
use rhcs::server::{Config, Server};
use rhcs::store::Eviction;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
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
        loop {
            if let Some(reply) = parse_reply(&mut self.buffer).unwrap() {
                return reply;
            }
            let count = self.stream.read_buf(&mut self.buffer).await.unwrap();
            assert_ne!(count, 0, "server closed the connection");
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

async fn drain_pushes(client: &mut Client, cache: &mut HashMap<Bytes, Option<Bytes>>) {
    loop {
        match tokio::time::timeout(Duration::from_millis(10), client.read_reply()).await {
            Ok(reply) => {
                for key in push_keys(reply) {
                    cache.remove(&key);
                }
            }
            Err(_) => return,
        }
    }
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
        Reply::Error("ERR REDIRECT is not supported yet".into())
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
async fn randomized_local_cache_consistency() {
    let server = start().await;
    let mut tracked = Client::connect(server.addr).await;
    let mut writer = Client::connect(server.addr).await;
    tracked.command(&[b"HELLO", b"3"]).await;
    assert_eq!(
        tracked.command(&[b"CLIENT", b"TRACKING", b"ON"]).await,
        Reply::ok()
    );

    let mut cache = HashMap::<Bytes, Option<Bytes>>::new();
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    for step in 0..240 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let key = Bytes::from(format!("property:{}", (seed >> 32) % 12));
        match (seed >> 24) % 3 {
            0 => {
                let reply = tracked.command(&[b"GET", &key]).await;
                let value = match reply {
                    Reply::Bulk(value) => value,
                    Reply::Null => None,
                    other => panic!("unexpected GET reply {other:?}"),
                };
                cache.insert(key.clone(), value);
            }
            1 => {
                let value = Bytes::from(format!("value-{step}"));
                writer.command(&[b"SET", &key, &value]).await;
                drain_pushes(&mut tracked, &mut cache).await;
            }
            _ => {
                writer.command(&[b"DEL", &key]).await;
                drain_pushes(&mut tracked, &mut cache).await;
            }
        }
        for (cached_key, cached_value) in &cache {
            let truth = writer.command(&[b"GET", cached_key]).await;
            let truth = match truth {
                Reply::Bulk(value) => value,
                Reply::Null => None,
                other => panic!("unexpected truth GET reply {other:?}"),
            };
            assert_eq!(
                cached_value, &truth,
                "stale cache value at step {step} for key {cached_key:?}"
            );
        }
    }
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
