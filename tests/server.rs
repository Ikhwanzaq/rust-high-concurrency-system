//! End-to-end tests over real TCP against an in-process server.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use rhcs::acl::AclConfig;
use rhcs::cluster::{key_slot, ClusterNode, ConfigPayload, SlotRange, SLOT_COUNT};
use rhcs::persist::{Fsync, PersistConfig};
use rhcs::resp::{encode_command, parse_command, parse_reply, Limits, Reply};
use rhcs::server::{Config, Server, Shared};
use rhcs::store::Eviction;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

struct Running {
    addr: SocketAddr,
    metrics: Option<SocketAddr>,
    shared: Arc<Shared>,
    stop: Option<oneshot::Sender<()>>,
    done: JoinHandle<std::io::Result<()>>,
}

impl Running {
    async fn stop(mut self) -> Duration {
        let t = Instant::now();
        let _ = self.stop.take().unwrap().send(());
        tokio::time::timeout(Duration::from_secs(10), self.done)
            .await
            .expect("shutdown hung")
            .unwrap()
            .unwrap();
        t.elapsed()
    }
}

fn cfg() -> Config {
    Config {
        addr: ([127, 0, 0, 1], 0).into(),
        shards: 64,
        ..Config::default()
    }
}

fn cluster_cfg(dir: std::path::PathBuf) -> Config {
    Config {
        cluster_enabled: true,
        persist: Some(PersistConfig::new(dir)),
        ..cfg()
    }
}

async fn start(cfg: Config) -> Running {
    let srv = Server::bind(cfg).await.unwrap();
    let (addr, metrics, shared) = (srv.local_addr().unwrap(), srv.metrics_addr(), srv.shared());
    let (tx, rx) = oneshot::channel();
    let done = tokio::spawn(srv.run(async move {
        let _ = rx.await;
    }));
    Running {
        addr,
        metrics,
        shared,
        stop: Some(tx),
        done,
    }
}

fn find_key_in_slot_range(start: u16, end: u16, prefix: &str) -> String {
    (0..100_000)
        .map(|index| format!("{prefix}-{index}"))
        .find(|key| (start..=end).contains(&key_slot(key.as_bytes())))
        .expect("a key in requested slot range")
}

fn ranges_for_three(nodes: &[ClusterNode]) -> Vec<SlotRange> {
    vec![
        SlotRange {
            start: 0,
            end: 5460,
            node_id: nodes[0].id.clone(),
        },
        SlotRange {
            start: 5461,
            end: 10922,
            node_id: nodes[1].id.clone(),
        },
        SlotRange {
            start: 10923,
            end: (SLOT_COUNT - 1) as u16,
            node_id: nodes[2].id.clone(),
        },
    ]
}

struct Client {
    s: TcpStream,
    buf: BytesMut,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Client {
        Client {
            s: TcpStream::connect(addr).await.unwrap(),
            buf: BytesMut::new(),
        }
    }
    async fn send(&mut self, cmds: &[Vec<String>]) {
        let mut out = BytesMut::new();
        for c in cmds {
            encode_command(&mut out, c);
        }
        self.s.write_all(&out).await.unwrap();
    }
    /// Next reply, or `None` on EOF/reset.
    async fn read(&mut self) -> Option<Reply> {
        loop {
            if let Some(r) = parse_reply(&mut self.buf).unwrap() {
                return Some(r);
            }
            match self.s.read_buf(&mut self.buf).await {
                Ok(0) | Err(_) => return None,
                Ok(_) => {}
            }
        }
    }
    async fn cmd(&mut self, args: &[&str]) -> Reply {
        self.send(&[c(args)]).await;
        self.read().await.expect("connection closed")
    }

    async fn cmd_bytes(&mut self, args: &[Bytes]) -> Reply {
        let mut out = BytesMut::new();
        encode_command(&mut out, args);
        self.s.write_all(&out).await.unwrap();
        self.read().await.expect("connection closed")
    }
}

fn c(args: &[&str]) -> Vec<String> {
    args.iter().map(|s| s.to_string()).collect()
}

fn stream_read_reply(key: &str, id: &str) -> Reply {
    Reply::Array(Some(vec![Reply::Array(Some(vec![
        Reply::bulk(key),
        Reply::Array(Some(vec![Reply::Array(Some(vec![
            Reply::bulk(id),
            Reply::Array(Some(vec![Reply::bulk("field"), Reply::bulk("value")])),
        ]))])),
    ]))]))
}

async fn eventually(what: &str, f: impl Fn() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(
            t.elapsed() < Duration::from_secs(5),
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_replica(client: &mut Client) {
    for _ in 0..200 {
        if matches!(
            client.cmd(&["INFO"]).await,
            Reply::Bulk(Some(info))
                if {
                    let info = String::from_utf8_lossy(&info);
                    info.contains("master_link_status:up")
                        && info.contains("master_sync_in_progress:0")
                }
        ) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("replica did not finish full resync");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_commands_route_slots_and_rehash_exactly() {
    let dirs = (0..3)
        .map(|_| tempfile::tempdir().unwrap())
        .collect::<Vec<_>>();
    let a = start(cluster_cfg(dirs[0].path().to_path_buf())).await;
    let b = start(cluster_cfg(dirs[1].path().to_path_buf())).await;
    let c = start(cluster_cfg(dirs[2].path().to_path_buf())).await;
    let servers = [a, b, c];
    let mut clients = Vec::new();
    for server in &servers {
        clients.push(Client::connect(server.addr).await);
    }
    let mut ids = Vec::new();
    for client in &mut clients {
        match client.cmd(&["CLUSTER", "MYID"]).await {
            Reply::Bulk(Some(id)) => ids.push(String::from_utf8(id.to_vec()).unwrap()),
            reply => panic!("unexpected MYID reply: {reply:?}"),
        }
    }
    let nodes = (0..3)
        .map(|index| ClusterNode {
            id: ids[index].clone(),
            host: "127.0.0.1".into(),
            port: servers[index].addr.port(),
        })
        .collect::<Vec<_>>();
    let payload = serde_json::to_string(&ConfigPayload {
        nodes: nodes.clone(),
        slots: ranges_for_three(&nodes),
    })
    .unwrap();
    for client in &mut clients {
        assert_eq!(
            client.cmd(&["CLUSTER", "SETCONFIG", "1", &payload]).await,
            Reply::ok()
        );
        assert!(matches!(
            client.cmd(&["CLUSTER", "INFO"]).await,
            Reply::Bulk(Some(info)) if String::from_utf8_lossy(&info).contains("cluster_state:ok")
        ));
    }
    assert!(matches!(
        clients[0].cmd(&["CLUSTER", "INFO"]).await,
        Reply::Bulk(Some(info)) if String::from_utf8_lossy(&info).contains("cluster_size:3\r\n")
    ));
    assert!(matches!(
        clients[0].cmd(&["INFO"]).await,
        Reply::Bulk(Some(info)) if String::from_utf8_lossy(&info).contains("cluster_enabled:1\r\n")
    ));
    assert_eq!(
        clients[0]
            .cmd(&["CLUSTER", "SETCONFIG", "1", &payload])
            .await,
        Reply::Error("ERR stale config epoch".into())
    );

    let key_a = find_key_in_slot_range(0, 5460, "cluster-a");
    let key_b = find_key_in_slot_range(5461, 10922, "cluster-b");
    let slot_a = key_slot(key_a.as_bytes());
    let slot_a_text = slot_a.to_string();
    assert_eq!(
        clients[0].cmd(&["CLUSTER", "KEYSLOT", &key_a]).await,
        Reply::Int(i64::from(slot_a))
    );
    assert!(matches!(
        clients[0].cmd(&["CLUSTER", "SLOTS"]).await,
        Reply::Array(Some(ranges)) if ranges.len() == 3
    ));
    assert_eq!(
        clients[0].cmd(&["SET", &key_a, "value"]).await,
        Reply::Simple("OK".into())
    );
    assert_eq!(
        clients[0]
            .cmd(&["CLUSTER", "COUNTKEYSINSLOT", &slot_a_text])
            .await,
        Reply::Int(1)
    );
    assert!(matches!(
        clients[0]
            .cmd(&["CLUSTER", "GETKEYSINSLOT", &slot_a_text, "10"])
            .await,
        Reply::Array(Some(keys))
            if keys == vec![Reply::bulk(&key_a)]
    ));
    let dump_tag = (0..100_000)
        .map(|index| format!("dump-tag-{index}"))
        .find(|key| {
            let slot = key_slot(key.as_bytes());
            slot <= 5460 && slot != slot_a
        })
        .unwrap();
    let dump_keys = [
        format!("dump-str{{{dump_tag}}}"),
        format!("dump-hash{{{dump_tag}}}"),
        format!("dump-list{{{dump_tag}}}"),
        format!("dump-zset{{{dump_tag}}}"),
        format!("dump-set{{{dump_tag}}}"),
    ];
    let restore_keys = [
        format!("restore-str{{{dump_tag}}}"),
        format!("restore-hash{{{dump_tag}}}"),
        format!("restore-list{{{dump_tag}}}"),
        format!("restore-zset{{{dump_tag}}}"),
        format!("restore-set{{{dump_tag}}}"),
    ];
    assert_eq!(
        clients[0]
            .cmd(&["SET", &dump_keys[0], "value", "PX", "300000"])
            .await,
        Reply::ok()
    );
    assert_eq!(
        clients[0]
            .cmd(&["HSET", &dump_keys[1], "field", "value"])
            .await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[0].cmd(&["PEXPIRE", &dump_keys[1], "300000"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[0]
            .cmd(&["RPUSH", &dump_keys[2], "left", "right"])
            .await,
        Reply::Int(2)
    );
    assert_eq!(
        clients[0].cmd(&["PEXPIRE", &dump_keys[2], "300000"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[0]
            .cmd(&["ZADD", &dump_keys[3], "1.5", "member"])
            .await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[0].cmd(&["PEXPIRE", &dump_keys[3], "300000"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[0].cmd(&["SADD", &dump_keys[4], "member"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[0].cmd(&["PEXPIRE", &dump_keys[4], "300000"]).await,
        Reply::Int(1)
    );
    for index in 0..dump_keys.len() {
        let payload = match clients[0].cmd(&["DUMP", &dump_keys[index]]).await {
            Reply::Bulk(Some(payload)) => payload,
            reply => panic!("unexpected DUMP reply: {reply:?}"),
        };
        let ttl = match clients[0].cmd(&["PTTL", &dump_keys[index]]).await {
            Reply::Int(ttl) if ttl >= 0 => ttl.to_string(),
            Reply::Int(_) => "0".into(),
            reply => panic!("unexpected PTTL reply: {reply:?}"),
        };
        if index == 0 {
            let foreign_key = Bytes::from(format!("foreign-payload{{{dump_tag}}}"));
            assert_eq!(
                clients[0]
                    .cmd_bytes(&[
                        Bytes::from_static(b"RESTORE"),
                        Bytes::from(dump_keys[index].clone()),
                        Bytes::from_static(b"0"),
                        payload.clone(),
                    ])
                    .await,
                Reply::Error("BUSYKEY Target key name already exists.".into())
            );
            assert_eq!(
                clients[0]
                    .cmd_bytes(&[
                        Bytes::from_static(b"RESTORE"),
                        foreign_key,
                        Bytes::from_static(b"0"),
                        Bytes::from_static(b"REDIS0009"),
                    ])
                    .await,
                Reply::Error("ERR DUMP payload version or checksum are wrong".into())
            );
        }
        assert_eq!(
            clients[0]
                .cmd_bytes(&[
                    Bytes::from_static(b"RESTORE"),
                    Bytes::from(restore_keys[index].clone()),
                    Bytes::from(ttl),
                    payload,
                ])
                .await,
            Reply::ok()
        );
        assert!(matches!(
            clients[0]
                .cmd(&["PTTL", &restore_keys[index]])
                .await,
            Reply::Int(ttl) if (0..=300_000).contains(&ttl)
        ));
    }
    assert_eq!(
        clients[0].cmd(&["GET", &restore_keys[0]]).await,
        Reply::bulk("value")
    );
    assert_eq!(
        clients[0].cmd(&["HGET", &restore_keys[1], "field"]).await,
        Reply::bulk("value")
    );
    assert_eq!(
        clients[0]
            .cmd(&["LRANGE", &restore_keys[2], "0", "-1"])
            .await,
        Reply::Array(Some(vec![Reply::bulk("left"), Reply::bulk("right")]))
    );
    assert_eq!(
        clients[0]
            .cmd(&["ZRANGE", &restore_keys[3], "0", "-1", "WITHSCORES"])
            .await,
        Reply::Array(Some(vec![Reply::bulk("member"), Reply::bulk("1.5")]))
    );
    assert_eq!(
        clients[0].cmd(&["SMEMBERS", &restore_keys[4]]).await,
        Reply::Array(Some(vec![Reply::bulk("member")]))
    );
    assert_eq!(
        clients[1].cmd(&["GET", &key_a]).await,
        Reply::Error(format!(
            "MOVED {slot_a} 127.0.0.1:{}",
            servers[0].addr.port()
        ))
    );
    let crossslot = Reply::Error("CROSSSLOT Keys in request don't hash to the same slot".into());
    assert_eq!(clients[0].cmd(&["MGET", &key_a, &key_b]).await, crossslot);
    assert_eq!(clients[0].cmd(&["RENAME", &key_a, &key_b]).await, crossslot);
    assert_eq!(
        clients[0].cmd(&["ZUNION", "2", &key_a, &key_b]).await,
        crossslot
    );
    assert_eq!(
        clients[0]
            .cmd(&["ZUNIONSTORE", "z:dst", "2", &key_a, &key_b])
            .await,
        crossslot
    );
    assert_eq!(
        clients[0].cmd(&["ZINTERCARD", "2", &key_a, &key_b]).await,
        crossslot
    );
    assert_eq!(
        clients[0]
            .cmd(&["LMPOP", "2", &key_a, &key_b, "LEFT"])
            .await,
        crossslot
    );
    assert_eq!(
        clients[0]
            .cmd(&["BZMPOP", "0", "2", &key_a, &key_b, "MIN"])
            .await,
        crossslot
    );
    assert_eq!(
        clients[0].cmd(&["SORT", &key_a, "BY", "weight:*"]).await,
        Reply::Error("ERR BY option of SORT denied in Cluster mode when keys formed by the pattern may be in different slots.".into())
    );
    assert_eq!(
        clients[0].cmd(&["SORT", &key_a, "GET", "value:*"]).await,
        Reply::Error("ERR GET option of SORT denied in Cluster mode when keys formed by the pattern may be in different slots.".into())
    );
    let slot_b = key_slot(key_b.as_bytes());
    let set_tag = (0..100_000)
        .map(|index| format!("sets-slot-{index}"))
        .find(|tag| key_slot(format!("{{{tag}}}").as_bytes()) <= 5460)
        .unwrap();
    let set_source = format!("set-source{{{set_tag}}}");
    let set_other = format!("set-other{{{set_tag}}}");
    let set_destination = format!("set-destination{{{set_tag}}}");
    assert_eq!(
        clients[0].cmd(&["SADD", &set_source, "member"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[0]
            .cmd(&["SMOVE", &set_source, &set_destination, "member"])
            .await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[0].cmd(&["SADD", &set_source, "overlap"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[0].cmd(&["SADD", &set_other, "overlap"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[0]
            .cmd(&["SINTERSTORE", &set_destination, &set_source, &set_other,])
            .await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[0].cmd(&["SMEMBERS", &set_destination]).await,
        Reply::Array(Some(vec![Reply::bulk("overlap")]))
    );
    assert_eq!(
        clients[0].cmd(&["SMOVE", &key_a, &key_b, "member"]).await,
        Reply::Error("CROSSSLOT Keys in request don't hash to the same slot".into())
    );
    assert_eq!(
        clients[0].cmd(&["SINTER", &key_a, &key_b]).await,
        Reply::Error("CROSSSLOT Keys in request don't hash to the same slot".into())
    );
    assert_eq!(
        clients[0]
            .cmd(&["SINTERSTORE", &set_destination, &key_a, &key_b])
            .await,
        Reply::Error("CROSSSLOT Keys in request don't hash to the same slot".into())
    );
    assert_eq!(
        clients[0]
            .cmd(&["BITOP", "OR", "bitmap:destination", &key_a, &key_b])
            .await,
        crossslot
    );
    assert_eq!(
        clients[0]
            .cmd(&["PFMERGE", "hll:destination", &key_a, &key_b])
            .await,
        crossslot
    );
    assert_eq!(
        clients[0].cmd(&["PFCOUNT", &key_a, &key_b]).await,
        crossslot
    );
    assert_eq!(
        clients[0]
            .cmd(&["MSETNX", &key_a, "one", &key_b, "two"])
            .await,
        crossslot
    );
    assert_eq!(clients[0].cmd(&["LCS", &key_a, &key_b]).await, crossslot);

    let migrating_tag = (0..100_000)
        .map(|index| format!("sets-migrate-{index}"))
        .find(|tag| {
            let slot = key_slot(format!("{{{tag}}}").as_bytes());
            slot < 5460
                && slot != slot_a
                && slot != slot_b
                && slot != key_slot(format!("{{{set_tag}}}").as_bytes())
        })
        .unwrap();
    let migrating_key = format!("large-set{{{migrating_tag}}}");
    let migrating_slot = key_slot(migrating_key.as_bytes());
    let slot_text = migrating_slot.to_string();
    for start in (0..5_000).step_by(512) {
        let end = (start + 512).min(5_000);
        let mut args = vec!["SADD".to_string(), migrating_key.clone()];
        args.extend((start..end).map(|index| format!("member-{index:05}")));
        let refs: Vec<_> = args.iter().map(String::as_str).collect();
        assert_eq!(
            clients[0].cmd(&refs).await,
            Reply::Int((end - start) as i64)
        );
    }
    assert_eq!(
        clients[0]
            .cmd(&["CLUSTER", "SETSLOT", &slot_text, "MIGRATING", &nodes[1].id])
            .await,
        Reply::ok()
    );
    assert_eq!(
        clients[1]
            .cmd(&["CLUSTER", "SETSLOT", &slot_text, "IMPORTING", &nodes[0].id])
            .await,
        Reply::ok()
    );
    let target_port = servers[1].addr.port().to_string();
    assert_eq!(
        clients[0]
            .cmd(&[
                "MIGRATE",
                "127.0.0.1",
                &target_port,
                &migrating_key,
                "0",
                "5000",
                "REPLACE",
            ])
            .await,
        Reply::ok()
    );
    for client in &mut clients {
        assert_eq!(
            client
                .cmd(&["CLUSTER", "SETSLOT", &slot_text, "NODE", &nodes[1].id])
                .await,
            Reply::ok()
        );
    }
    assert_eq!(
        clients[1].cmd(&["SCARD", &migrating_key]).await,
        Reply::Int(5_000)
    );
    assert_eq!(
        clients[1]
            .cmd(&["SISMEMBER", &migrating_key, "member-04999"])
            .await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[1]
            .cmd(&["CLUSTER", "COUNTKEYSINSLOT", &slot_text])
            .await,
        Reply::Int(1)
    );
    assert_eq!(
        clients[0]
            .cmd(&["CLUSTER", "COUNTKEYSINSLOT", &slot_text])
            .await,
        Reply::Int(0)
    );

    assert_eq!(
        clients[0]
            .cmd(&["EVAL", "return 1", "2", &key_a, &key_b])
            .await,
        Reply::Error("CROSSSLOT Keys in request don't hash to the same slot".into())
    );
    assert_eq!(
        clients[0]
            .cmd(&["EVAL", "return redis.call('get',KEYS[1])", "1", &key_b,])
            .await,
        Reply::Error(format!(
            "MOVED {slot_b} 127.0.0.1:{}",
            servers[1].addr.port()
        ))
    );
    assert!(matches!(
        clients[0]
            .cmd(&[
                "EVAL",
                "return redis.call('get','cluster-undeclared')",
                "0",
            ])
            .await,
        Reply::Error(error) if error.contains("Script attempted to access a non local key")
    ));

    let missing_slot = 7000u16;
    let missing_key = (0..100_000)
        .map(|index| format!("cluster-unassigned-{index}"))
        .find(|key| key_slot(key.as_bytes()) == missing_slot)
        .unwrap();
    let partial = ConfigPayload {
        nodes: nodes.clone(),
        slots: vec![
            SlotRange {
                start: 0,
                end: 5460,
                node_id: nodes[0].id.clone(),
            },
            SlotRange {
                start: 5461,
                end: missing_slot - 1,
                node_id: nodes[1].id.clone(),
            },
            SlotRange {
                start: missing_slot + 1,
                end: 10922,
                node_id: nodes[1].id.clone(),
            },
            SlotRange {
                start: 10923,
                end: (SLOT_COUNT - 1) as u16,
                node_id: nodes[2].id.clone(),
            },
        ],
    };
    let partial = serde_json::to_string(&partial).unwrap();
    for client in &mut clients {
        assert_eq!(
            client.cmd(&["CLUSTER", "SETCONFIG", "3", &partial]).await,
            Reply::ok()
        );
    }
    assert_eq!(
        clients[1].cmd(&["GET", &missing_key]).await,
        Reply::Error("CLUSTERDOWN Hash slot not served".into())
    );
    for client in &mut clients {
        assert_eq!(
            client.cmd(&["CLUSTER", "SETCONFIG", "4", &payload]).await,
            Reply::ok()
        );
    }

    let (moving_key, absent_key, moving_slot) = (0..100_000)
        .map(|index| {
            let tag = format!("{{moving-{index}}}");
            let slot = key_slot(tag.as_bytes());
            (format!("present{tag}"), format!("absent{tag}"), slot)
        })
        .find(|(_, _, slot)| *slot <= 5460)
        .unwrap();
    let moving_slot_text = moving_slot.to_string();
    assert_eq!(
        clients[0].cmd(&["SET", &moving_key, "present"]).await,
        Reply::Simple("OK".into())
    );
    assert_eq!(
        clients[0]
            .cmd(&[
                "CLUSTER",
                "SETSLOT",
                &moving_slot_text,
                "MIGRATING",
                &nodes[1].id,
            ])
            .await,
        Reply::ok()
    );
    assert_eq!(
        clients[1]
            .cmd(&[
                "CLUSTER",
                "SETSLOT",
                &moving_slot_text,
                "IMPORTING",
                &nodes[0].id,
            ])
            .await,
        Reply::ok()
    );
    assert_eq!(
        clients[0].cmd(&["GET", &moving_key]).await,
        Reply::bulk("present")
    );
    assert_eq!(
        clients[0].cmd(&["GET", &absent_key]).await,
        Reply::Error(format!(
            "ASK {moving_slot} 127.0.0.1:{}",
            servers[1].addr.port()
        ))
    );
    assert_eq!(
        clients[0].cmd(&["MGET", &moving_key, &absent_key]).await,
        Reply::Error("TRYAGAIN Multiple keys request during rehashing of slot".into())
    );
    assert_eq!(
        clients[1].cmd(&["GET", &absent_key]).await,
        Reply::Error(format!(
            "MOVED {moving_slot} 127.0.0.1:{}",
            servers[0].addr.port()
        ))
    );
    assert_eq!(
        clients[1].cmd(&["ASKING"]).await,
        Reply::Simple("OK".into())
    );
    assert_eq!(
        clients[1].cmd(&["GET", &absent_key]).await,
        Reply::Bulk(None)
    );
    assert_eq!(
        clients[1].cmd(&["GET", &absent_key]).await,
        Reply::Error(format!(
            "MOVED {moving_slot} 127.0.0.1:{}",
            servers[0].addr.port()
        ))
    );
    let target_port = servers[1].addr.port().to_string();
    assert_eq!(
        clients[0]
            .cmd(&[
                "MIGRATE",
                "127.0.0.1",
                &target_port,
                "",
                "0",
                "5000",
                "REPLACE",
                "KEYS",
                &moving_key,
            ])
            .await,
        Reply::Simple("OK".into())
    );
    assert_eq!(
        clients[0].cmd(&["GET", &moving_key]).await,
        Reply::Error(format!(
            "ASK {moving_slot} 127.0.0.1:{}",
            servers[1].addr.port()
        ))
    );
    assert_eq!(
        clients[1].cmd(&["ASKING"]).await,
        Reply::Simple("OK".into())
    );
    assert_eq!(
        clients[1].cmd(&["GET", &moving_key]).await,
        Reply::bulk("present")
    );
    assert_eq!(
        clients[0]
            .cmd(&["CLUSTER", "COUNTKEYSINSLOT", &moving_slot_text])
            .await,
        Reply::Int(0)
    );
    assert_eq!(
        clients[1]
            .cmd(&["CLUSTER", "COUNTKEYSINSLOT", &moving_slot_text])
            .await,
        Reply::Int(1)
    );

    let blocked_key = (0..100_000)
        .map(|index| format!("blocked-{index}"))
        .find(|key| {
            let slot = key_slot(key.as_bytes());
            slot <= 5460 && slot != moving_slot && slot != slot_a
        })
        .unwrap();
    let blocked_slot = key_slot(blocked_key.as_bytes());
    let blocked_addr = servers[0].addr;
    let (started_tx, started_rx) = oneshot::channel();
    let blocked_key_task = blocked_key.clone();
    let blocked = tokio::spawn(async move {
        let mut client = Client::connect(blocked_addr).await;
        started_tx.send(()).unwrap();
        client.cmd(&["BLPOP", &blocked_key_task, "0"]).await
    });
    started_rx.await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let blocked_slot_text = blocked_slot.to_string();
    for client in &mut clients {
        assert_eq!(
            client
                .cmd(&[
                    "CLUSTER",
                    "SETSLOT",
                    &blocked_slot_text,
                    "NODE",
                    &nodes[1].id,
                ])
                .await,
            Reply::ok()
        );
    }
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), blocked)
            .await
            .unwrap()
            .unwrap(),
        Reply::Error(format!(
            "MOVED {blocked_slot} 127.0.0.1:{}",
            servers[1].addr.port()
        ))
    );

    assert_eq!(clients[0].cmd(&["MULTI"]).await, Reply::ok());
    assert_eq!(
        clients[0].cmd(&["GET", &key_a]).await,
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        clients[0].cmd(&["GET", &key_b]).await,
        Reply::Error("CROSSSLOT Keys in request don't hash to the same slot".into())
    );
    assert_eq!(
        clients[0].cmd(&["EXEC"]).await,
        Reply::Error("EXECABORT Transaction discarded because of previous errors.".into())
    );

    assert_eq!(clients[0].cmd(&["MULTI"]).await, Reply::ok());
    assert_eq!(
        clients[0].cmd(&["GET", &key_a]).await,
        Reply::Simple("QUEUED".into())
    );
    for client in &mut clients {
        assert_eq!(
            client
                .cmd(&["CLUSTER", "SETSLOT", &slot_a_text, "NODE", &nodes[1].id,])
                .await,
            Reply::ok()
        );
    }
    assert_eq!(
        clients[0].cmd(&["EXEC"]).await,
        Reply::Error(format!(
            "MOVED {slot_a} 127.0.0.1:{}",
            servers[1].addr.port()
        ))
    );
    assert_eq!(
        clients[1].cmd(&["SET", &key_a, "replica-value"]).await,
        Reply::Simple("OK".into())
    );
    let leader_port = servers[1].addr.port().to_string();
    assert_eq!(
        clients[0]
            .cmd(&["REPLICAOF", "127.0.0.1", &leader_port])
            .await,
        Reply::ok()
    );
    let mut linked = false;
    for _ in 0..100 {
        if matches!(
            clients[0].cmd(&["INFO"]).await,
            Reply::Bulk(Some(info))
                if String::from_utf8_lossy(&info).contains("master_link_status:up")
        ) {
            linked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(linked, "replica did not finish full resync");
    assert_eq!(
        clients[0].cmd(&["GET", &key_a]).await,
        Reply::Error(format!(
            "MOVED {slot_a} 127.0.0.1:{}",
            servers[1].addr.port()
        ))
    );
    assert_eq!(clients[0].cmd(&["READONLY"]).await, Reply::ok());
    assert_eq!(
        clients[0].cmd(&["GET", &key_a]).await,
        Reply::bulk("replica-value")
    );
    assert_eq!(
        clients[0].cmd(&["SET", &key_a, "not-written"]).await,
        Reply::Error(format!(
            "MOVED {slot_a} 127.0.0.1:{}",
            servers[1].addr.port()
        ))
    );
    assert_eq!(clients[0].cmd(&["READWRITE"]).await, Reply::ok());
    assert_eq!(
        clients[0].cmd(&["GET", &key_a]).await,
        Reply::Error(format!(
            "MOVED {slot_a} 127.0.0.1:{}",
            servers[1].addr.port()
        ))
    );
    for server in servers {
        server.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_key_uses_new_cluster_view_after_setslot_node() {
    let dirs = (0..2)
        .map(|_| tempfile::tempdir().unwrap())
        .collect::<Vec<_>>();
    let servers = [
        start(cluster_cfg(dirs[0].path().to_path_buf())).await,
        start(cluster_cfg(dirs[1].path().to_path_buf())).await,
    ];
    let mut clients = Vec::new();
    for server in &servers {
        clients.push(Client::connect(server.addr).await);
    }
    let mut nodes = Vec::new();
    for (index, client) in clients.iter_mut().enumerate() {
        let id = client.cmd(&["CLUSTER", "MYID"]).await;
        let Reply::Bulk(Some(id)) = id else {
            panic!("unexpected MYID reply: {id:?}");
        };
        nodes.push(ClusterNode {
            id: String::from_utf8(id.to_vec()).unwrap(),
            host: "127.0.0.1".into(),
            port: servers[index].addr.port(),
        });
    }
    let payload = ConfigPayload {
        nodes: nodes.clone(),
        slots: vec![SlotRange {
            start: 0,
            end: (SLOT_COUNT - 1) as u16,
            node_id: nodes[0].id.clone(),
        }],
    };
    let payload = serde_json::to_string(&payload).unwrap();
    for client in &mut clients {
        assert_eq!(
            client.cmd(&["CLUSTER", "SETCONFIG", "1", &payload]).await,
            Reply::ok()
        );
    }

    let key = "cluster-cache-refresh";
    let slot = key_slot(key.as_bytes());
    let slot_text = slot.to_string();
    assert_eq!(clients[0].cmd(&["SET", key, "present"]).await, Reply::ok());
    let commands = vec![
        c(&["CLUSTER", "SETSLOT", &slot_text, "NODE", &nodes[1].id]),
        c(&["GET", key]),
    ];
    clients[0].send(&commands).await;
    assert_eq!(clients[0].read().await, Some(Reply::ok()));
    assert_eq!(
        clients[0].read().await,
        Some(Reply::Error(format!(
            "MOVED {slot} 127.0.0.1:{}",
            servers[1].addr.port()
        )))
    );
    for server in servers {
        server.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn migrate_fences_a_hot_key_and_journals_delete_after_three_resends() {
    let dir = tempfile::tempdir().unwrap();
    let mut source_cfg = cfg();
    source_cfg.persist = Some(PersistConfig {
        fsync: Fsync::Always,
        ..PersistConfig::new(dir.path())
    });
    let source = start(source_cfg).await;
    let target_server = start(cfg()).await;
    let key = Bytes::from_static(b"migrate-race");
    let mut seed_client = Client::connect(source.addr).await;
    assert_eq!(
        seed_client.cmd(&["RPUSH", "migrate-race", "before"]).await,
        Reply::Int(1)
    );
    drop(seed_client);

    let follower = start(cfg()).await;
    let mut follower_client = Client::connect(follower.addr).await;
    let source_port = source.addr.port().to_string();
    assert_eq!(
        follower_client
            .cmd(&["REPLICAOF", "127.0.0.1", &source_port])
            .await,
        Reply::ok()
    );
    wait_for_replica(&mut follower_client).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_addr = listener.local_addr().unwrap();
    let source_addr = source.addr;
    let restore_addr = target_server.addr;
    let target_key = key.clone();
    let proxy = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut input = BytesMut::new();
        let mut payloads = Vec::new();
        let mut deferred = Vec::new();
        let mut source_client = Client::connect(source_addr).await;
        let mut restore_client = Client::connect(restore_addr).await;
        for attempt in 0..5 {
            let args = loop {
                if let Some(args) = parse_command(&mut input, &Limits::default()).unwrap() {
                    break args;
                }
                assert_ne!(socket.read_buf(&mut input).await.unwrap(), 0);
            };
            assert_eq!(args[0].as_ref(), b"RESTORE");
            payloads.push(args[3].clone());
            assert_eq!(
                restore_client.cmd_bytes(&args).await,
                Reply::Simple("OK".into())
            );
            let value = Bytes::from(format!("after-{}", attempt + 1));
            let write = source_client
                .cmd_bytes(&[
                    Bytes::from_static(b"RPUSH"),
                    target_key.clone(),
                    value.clone(),
                ])
                .await;
            if attempt < 4 {
                assert_eq!(write, Reply::Int(attempt as i64 + 2));
            } else {
                assert!(matches!(
                    write,
                    Reply::Error(error) if error.starts_with("TRYAGAIN ")
                ));
                deferred.push(value);
            }
            socket.write_all(b"+OK\r\n").await.unwrap();
        }
        (payloads, deferred)
    });

    let mut client = Client::connect(source.addr).await;
    let target_port = target_addr.port().to_string();
    assert_eq!(
        client
            .cmd(&[
                "MIGRATE",
                "127.0.0.1",
                &target_port,
                "migrate-race",
                "0",
                "5000",
                "REPLACE",
            ])
            .await,
        Reply::Simple("OK".into())
    );
    assert_eq!(client.cmd(&["WAIT", "1", "5000"]).await, Reply::Int(1));
    let (payloads, deferred) = tokio::time::timeout(Duration::from_secs(10), proxy)
        .await
        .expect("migration proxy did not finish")
        .unwrap();
    assert_eq!(payloads.len(), 5);
    assert!(payloads.windows(2).all(|pair| pair[0] != pair[1]));
    assert_eq!(deferred.as_slice(), &[Bytes::from_static(b"after-5")]);
    assert_eq!(
        source
            .shared
            .store
            .exists(std::slice::from_ref(&key), Instant::now()),
        0
    );
    assert_eq!(
        follower_client.cmd(&["GET", "migrate-race"]).await,
        Reply::Bulk(None)
    );
    let mut target_client = Client::connect(restore_addr).await;
    assert_eq!(
        target_client
            .cmd_bytes(&[
                Bytes::from_static(b"RPUSH"),
                key.clone(),
                deferred[0].clone(),
            ])
            .await,
        Reply::Int(6)
    );
    assert_eq!(
        target_client.cmd(&["LINDEX", "migrate-race", "5"]).await,
        Reply::bulk("after-5")
    );
    drop(target_client);
    drop(client);
    source.stop().await;
    let mut source_cfg = cfg();
    source_cfg.addr = source_addr;
    source_cfg.persist = Some(PersistConfig {
        fsync: Fsync::Always,
        ..PersistConfig::new(dir.path())
    });
    let source = start(source_cfg).await;
    wait_for_replica(&mut follower_client).await;
    let mut restarted_source = Client::connect(source.addr).await;
    assert_eq!(
        restarted_source.cmd(&["GET", "migrate-race"]).await,
        Reply::Bulk(None)
    );
    assert_eq!(
        restarted_source.cmd(&["WAIT", "1", "5000"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        follower_client.cmd(&["GET", "migrate-race"]).await,
        Reply::Bulk(None)
    );
    let mut target_client = Client::connect(restore_addr).await;
    assert_eq!(
        target_client.cmd(&["LINDEX", "migrate-race", "5"]).await,
        Reply::bulk("after-5")
    );
    drop(restarted_source);
    drop(target_client);
    drop(follower_client);
    source.stop().await;
    follower.stop().await;
    target_server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn migration_fence_timeout_releases_source_key_for_writes() {
    let server = start(cfg()).await;
    let key = Bytes::from_static(b"migrate-timeout");
    server
        .shared
        .store
        .set(
            key.clone(),
            Bytes::from_static(b"before"),
            Default::default(),
            Instant::now(),
        )
        .unwrap();
    let permit = server
        .shared
        .store
        .try_write_permit(std::slice::from_ref(&key))
        .unwrap();

    assert!(server
        .shared
        .store
        .begin_migration(&key, Duration::from_millis(20))
        .await
        .is_err());
    drop(permit);
    assert_eq!(
        server.shared.store.get(&key, Instant::now()),
        Some(Bytes::from_static(b"before"))
    );

    let mut client = Client::connect(server.addr).await;
    assert_eq!(
        client.cmd(&["SET", "migrate-timeout", "after"]).await,
        Reply::Simple("OK".into())
    );
    assert_eq!(
        server.shared.store.get(&key, Instant::now()),
        Some(Bytes::from_static(b"after"))
    );
    let fence = server
        .shared
        .store
        .begin_migration(&key, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(matches!(
        client.cmd(&["BLPOP", "migrate-timeout", "0"]).await,
        Reply::Error(error) if error.starts_with("TRYAGAIN ")
    ));
    drop(fence);
    drop(client);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn migration_fence_rejects_pfadd_while_key_is_fenced() {
    let server = start(cfg()).await;
    let mut client = Client::connect(server.addr).await;
    assert_eq!(
        client.cmd(&["PFADD", "migrate-pfadd", "before"]).await,
        Reply::Int(1)
    );
    let key = Bytes::from_static(b"migrate-pfadd");
    let fence = server
        .shared
        .store
        .begin_migration(&key, Duration::from_secs(1))
        .await
        .unwrap();

    assert!(matches!(
        client.cmd(&["PFADD", "migrate-pfadd", "during"]).await,
        Reply::Error(error) if error.starts_with("TRYAGAIN ")
    ));

    drop(fence);
    assert_eq!(
        client.cmd(&["PFADD", "migrate-pfadd", "after"]).await,
        Reply::Int(1)
    );
    drop(client);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sorted_set_commands_match_redis_order_and_errors() {
    let srv = start(cfg()).await;
    let mut client = Client::connect(srv.addr).await;
    assert_eq!(
        client.cmd(&["ZADD", "z", "1", "one", "2", "two"]).await,
        Reply::Int(2)
    );
    assert_eq!(
        client.cmd(&["ZADD", "z", "NX", "3", "three"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        client.cmd(&["ZADD", "z", "GT", "CH", "4", "two"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        client.cmd(&["ZRANGE", "z", "0", "-1", "WITHSCORES"]).await,
        Reply::Array(Some(vec![
            Reply::bulk("one"),
            Reply::bulk("1"),
            Reply::bulk("three"),
            Reply::bulk("3"),
            Reply::bulk("two"),
            Reply::bulk("4"),
        ]))
    );
    assert_eq!(
        client
            .cmd(&["ZRANGE", "z", "+inf", "-inf", "BYSCORE", "REV", "LIMIT", "0", "2"])
            .await,
        Reply::Array(Some(vec![Reply::bulk("two"), Reply::bulk("three")]))
    );
    assert_eq!(
        client.cmd(&["ZCOUNT", "z", "(1", "+inf"]).await,
        Reply::Int(2)
    );
    assert_eq!(
        client.cmd(&["ZMSCORE", "z", "one", "missing"]).await,
        Reply::Array(Some(vec![Reply::bulk("1"), Reply::Bulk(None)]))
    );
    assert_eq!(
        client.cmd(&["ZRANK", "z", "three", "WITHSCORE"]).await,
        Reply::Array(Some(vec![Reply::Int(1), Reply::bulk("3")]))
    );
    assert_eq!(
        client.cmd(&["ZADD", "z", "NX", "GT", "5", "five"]).await,
        Reply::Error("ERR GT, LT, and/or NX options at the same time are not compatible".into())
    );
    assert_eq!(client.cmd(&["SET", "string", "v"]).await, Reply::ok());
    assert!(matches!(
        client.cmd(&["ZCARD", "string"]).await,
        Reply::Error(message) if message.starts_with("WRONGTYPE")
    ));
    assert_eq!(
        client.cmd(&["ZREM", "z", "one", "three", "two"]).await,
        Reply::Int(3)
    );
    assert_eq!(
        client.cmd(&["TYPE", "z"]).await,
        Reply::Simple("none".into())
    );
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sorted_set_add_remove_and_pop_invalidate_watch() {
    let srv = start(cfg()).await;
    let mut client = Client::connect(srv.addr).await;
    for key in ["watch-add", "watch-remove", "watch-pop"] {
        assert_eq!(
            client.cmd(&["ZADD", key, "1", "member"]).await,
            Reply::Int(1)
        );
    }
    assert_eq!(client.cmd(&["WATCH", "watch-add"]).await, Reply::ok());
    assert_eq!(
        client.cmd(&["ZADD", "watch-add", "2", "another"]).await,
        Reply::Int(1)
    );
    client
        .send(&[c(&["MULTI"]), c(&["ZCARD", "watch-add"]), c(&["EXEC"])])
        .await;
    assert_eq!(client.read().await, Some(Reply::ok()));
    assert_eq!(client.read().await, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(client.read().await, Some(Reply::Array(None)));

    assert_eq!(client.cmd(&["WATCH", "watch-remove"]).await, Reply::ok());
    assert_eq!(
        client.cmd(&["ZREM", "watch-remove", "member"]).await,
        Reply::Int(1)
    );
    client
        .send(&[c(&["MULTI"]), c(&["ZCARD", "watch-remove"]), c(&["EXEC"])])
        .await;
    assert_eq!(client.read().await, Some(Reply::ok()));
    assert_eq!(client.read().await, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(client.read().await, Some(Reply::Array(None)));

    assert_eq!(client.cmd(&["WATCH", "watch-pop"]).await, Reply::ok());
    assert_eq!(
        client.cmd(&["ZPOPMIN", "watch-pop"]).await,
        Reply::Array(Some(vec![Reply::Array(Some(vec![
            Reply::bulk("member"),
            Reply::bulk("1"),
        ]))]))
    );
    client
        .send(&[c(&["MULTI"]), c(&["ZCARD", "watch-pop"]), c(&["EXEC"])])
        .await;
    assert_eq!(client.read().await, Some(Reply::ok()));
    assert_eq!(client.read().await, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(client.read().await, Some(Reply::Array(None)));
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_mutations_invalidate_watch() {
    let srv = start(cfg()).await;
    let mut client = Client::connect(srv.addr).await;
    for key in [
        "set-add",
        "set-remove",
        "set-pop",
        "set-move-src",
        "set-store-src-a",
        "set-store-src-b",
    ] {
        assert_eq!(client.cmd(&["SADD", key, "member"]).await, Reply::Int(1));
    }
    assert_eq!(
        client.cmd(&["SADD", "set-store-src-b", "shared"]).await,
        Reply::Int(1)
    );

    assert_eq!(client.cmd(&["WATCH", "set-add"]).await, Reply::ok());
    assert_eq!(
        client.cmd(&["SADD", "set-add", "another"]).await,
        Reply::Int(1)
    );
    client
        .send(&[c(&["MULTI"]), c(&["SCARD", "set-add"]), c(&["EXEC"])])
        .await;
    assert_eq!(client.read().await, Some(Reply::ok()));
    assert_eq!(client.read().await, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(client.read().await, Some(Reply::Array(None)));

    assert_eq!(client.cmd(&["WATCH", "set-remove"]).await, Reply::ok());
    assert_eq!(
        client.cmd(&["SREM", "set-remove", "member"]).await,
        Reply::Int(1)
    );
    client
        .send(&[c(&["MULTI"]), c(&["SCARD", "set-remove"]), c(&["EXEC"])])
        .await;
    assert_eq!(client.read().await, Some(Reply::ok()));
    assert_eq!(client.read().await, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(client.read().await, Some(Reply::Array(None)));

    assert_eq!(client.cmd(&["WATCH", "set-pop"]).await, Reply::ok());
    assert_eq!(
        client.cmd(&["SPOP", "set-pop"]).await,
        Reply::bulk("member")
    );
    client
        .send(&[c(&["MULTI"]), c(&["SCARD", "set-pop"]), c(&["EXEC"])])
        .await;
    assert_eq!(client.read().await, Some(Reply::ok()));
    assert_eq!(client.read().await, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(client.read().await, Some(Reply::Array(None)));

    assert_eq!(
        client.cmd(&["WATCH", "set-move-src", "set-move-dst"]).await,
        Reply::ok()
    );
    assert_eq!(
        client
            .cmd(&["SMOVE", "set-move-src", "set-move-dst", "member"])
            .await,
        Reply::Int(1)
    );
    client
        .send(&[
            c(&["MULTI"]),
            c(&["SCARD", "set-move-src"]),
            c(&["SCARD", "set-move-dst"]),
            c(&["EXEC"]),
        ])
        .await;
    assert_eq!(client.read().await, Some(Reply::ok()));
    assert_eq!(client.read().await, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(client.read().await, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(client.read().await, Some(Reply::Array(None)));

    assert_eq!(client.cmd(&["WATCH", "set-store-dst"]).await, Reply::ok());
    assert_eq!(
        client
            .cmd(&[
                "SINTERSTORE",
                "set-store-dst",
                "set-store-src-a",
                "set-store-src-b",
            ])
            .await,
        Reply::Int(1)
    );
    client
        .send(&[c(&["MULTI"]), c(&["SCARD", "set-store-dst"]), c(&["EXEC"])])
        .await;
    assert_eq!(client.read().await, Some(Reply::ok()));
    assert_eq!(client.read().await, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(client.read().await, Some(Reply::Array(None)));
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocking_zset_pops_are_fifo_and_multi_is_nonblocking() {
    let srv = start(cfg()).await;
    let mut first = Client::connect(srv.addr).await;
    let first_waiter = tokio::spawn(async move { first.cmd(&["BZPOPMIN", "jobs", "2"]).await });
    eventually("first blocked zset pop", || {
        srv.shared.store.blocked_clients() == 1
    })
    .await;
    let mut second = Client::connect(srv.addr).await;
    let second_waiter = tokio::spawn(async move { second.cmd(&["BZPOPMIN", "jobs", "2"]).await });
    eventually("second blocked zset pop", || {
        srv.shared.store.blocked_clients() == 2
    })
    .await;

    let mut writer = Client::connect(srv.addr).await;
    assert_eq!(
        writer
            .cmd(&["ZADD", "jobs", "1", "first", "2", "second"])
            .await,
        Reply::Int(2)
    );
    assert_eq!(
        first_waiter.await.unwrap(),
        Reply::Array(Some(vec![
            Reply::bulk("jobs"),
            Reply::bulk("first"),
            Reply::bulk("1"),
        ]))
    );
    assert_eq!(
        second_waiter.await.unwrap(),
        Reply::Array(Some(vec![
            Reply::bulk("jobs"),
            Reply::bulk("second"),
            Reply::bulk("2"),
        ]))
    );

    assert_eq!(
        writer.cmd(&["BZPOPMIN", "empty", "0.01"]).await,
        Reply::Array(None)
    );
    writer
        .send(&[c(&["MULTI"]), c(&["BZPOPMIN", "empty", "0"]), c(&["EXEC"])])
        .await;
    assert_eq!(writer.read().await, Some(Reply::ok()));
    assert_eq!(writer.read().await, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(
        writer.read().await,
        Some(Reply::Array(Some(vec![Reply::Array(None)])))
    );
    assert_eq!(srv.shared.store.blocked_clients(), 0);
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_blocking_timeout_errors_match_redis() {
    let srv = start(cfg()).await;
    let mut client = Client::connect(srv.addr).await;
    assert_eq!(
        client
            .cmd(&["XGROUP", "CREATE", "stream-errors", "g", "$", "MKSTREAM"])
            .await,
        Reply::ok()
    );

    for (timeout, error) in [
        ("1.5", "ERR timeout is not an integer or out of range"),
        ("abc", "ERR timeout is not an integer or out of range"),
        (
            "9223372036854775808",
            "ERR timeout is not an integer or out of range",
        ),
        ("-1", "ERR timeout is negative"),
        ("9223372036854775807", "ERR timeout is out of range"),
    ] {
        assert_eq!(
            client
                .cmd(&["XREAD", "BLOCK", timeout, "STREAMS", "stream-errors", "$"])
                .await,
            Reply::Error(error.into())
        );
        assert_eq!(
            client
                .cmd(&[
                    "XREADGROUP",
                    "GROUP",
                    "g",
                    "c",
                    "BLOCK",
                    timeout,
                    "STREAMS",
                    "stream-errors",
                    ">",
                ])
                .await,
            Reply::Error(error.into())
        );
    }
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_blocking_timeouts_use_milliseconds() {
    let srv = start(cfg()).await;
    let mut client = Client::connect(srv.addr).await;
    assert_eq!(
        client
            .cmd(&[
                "XGROUP",
                "CREATE",
                "stream-timeout-group",
                "g",
                "$",
                "MKSTREAM"
            ])
            .await,
        Reply::ok()
    );

    let started = Instant::now();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(2),
            client.cmd(&["XREAD", "BLOCK", "50", "STREAMS", "stream-timeout", "$"]),
        )
        .await
        .expect("XREAD BLOCK 50 exceeded two seconds"),
        Reply::Array(None)
    );
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(40) && elapsed <= Duration::from_secs(2),
        "XREAD BLOCK 50 elapsed {elapsed:?}"
    );

    let started = Instant::now();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(2),
            client.cmd(&[
                "XREADGROUP",
                "GROUP",
                "g",
                "c",
                "BLOCK",
                "50",
                "STREAMS",
                "stream-timeout-group",
                ">",
            ]),
        )
        .await
        .expect("XREADGROUP BLOCK 50 exceeded two seconds"),
        Reply::Array(None)
    );
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(40) && elapsed <= Duration::from_secs(2),
        "XREADGROUP BLOCK 50 elapsed {elapsed:?}"
    );
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_block_zero_waits_for_entries() {
    let srv = start(cfg()).await;
    let mut writer = Client::connect(srv.addr).await;
    let xread_key = "stream-block-zero";
    let read = tokio::spawn({
        let addr = srv.addr;
        async move {
            let mut reader = Client::connect(addr).await;
            reader
                .cmd(&["XREAD", "BLOCK", "0", "STREAMS", xread_key, "$"])
                .await
        }
    });
    eventually("XREAD BLOCK 0 waiter registration", || {
        srv.shared.store.blocked_clients() == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let Reply::Bulk(Some(xread_id)) = writer
        .cmd(&["XADD", xread_key, "*", "field", "value"])
        .await
    else {
        panic!("XADD did not return a stream ID");
    };
    let xread_id = String::from_utf8(xread_id.to_vec()).unwrap();
    assert_eq!(read.await.unwrap(), stream_read_reply(xread_key, &xread_id));

    let group_key = "stream-group-block-zero";
    assert_eq!(
        writer
            .cmd(&["XGROUP", "CREATE", group_key, "g", "$", "MKSTREAM"])
            .await,
        Reply::ok()
    );
    let group_read = tokio::spawn({
        let addr = srv.addr;
        async move {
            let mut reader = Client::connect(addr).await;
            reader
                .cmd(&[
                    "XREADGROUP",
                    "GROUP",
                    "g",
                    "c",
                    "BLOCK",
                    "0",
                    "STREAMS",
                    group_key,
                    ">",
                ])
                .await
        }
    });
    eventually("XREADGROUP BLOCK 0 waiter registration", || {
        srv.shared.store.blocked_clients() == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let Reply::Bulk(Some(group_id)) = writer
        .cmd(&["XADD", group_key, "*", "field", "value"])
        .await
    else {
        panic!("XADD did not return a group stream ID");
    };
    let group_id = String::from_utf8(group_id.to_vec()).unwrap();
    assert_eq!(
        group_read.await.unwrap(),
        stream_read_reply(group_key, &group_id)
    );
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_replies_arrive_in_order() {
    let srv = start(cfg()).await;
    let mut cl = Client::connect(srv.addr).await;
    let mut cmds = Vec::new();
    for i in 0..10_000 {
        cmds.push(c(&["SET", &format!("k{i}"), &i.to_string()]));
        cmds.push(c(&["GET", &format!("k{i}")]));
    }
    cl.send(&cmds).await;
    for i in 0..10_000 {
        assert_eq!(cl.read().await, Some(Reply::ok()));
        assert_eq!(cl.read().await, Some(Reply::bulk(&i.to_string())));
    }
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn byte_at_a_time_and_inline_commands() {
    let srv = start(cfg()).await;
    let mut cl = Client::connect(srv.addr).await;
    cl.s.set_nodelay(true).unwrap();
    let mut req = BytesMut::new();
    encode_command(&mut req, &["SET", "frag", "v\r\n1"]);
    req.extend_from_slice(b"GET frag\r\n");
    for b in req.iter() {
        cl.s.write_all(&[*b]).await.unwrap();
        tokio::task::yield_now().await;
    }
    assert_eq!(cl.read().await, Some(Reply::ok()));
    assert_eq!(cl.read().await, Some(Reply::bulk("v\r\n1")));
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_commands_and_wrongtype_semantics() {
    let srv = start(cfg()).await;
    let mut cl = Client::connect(srv.addr).await;
    assert_eq!(
        cl.cmd(&["TYPE", "missing"]).await,
        Reply::Simple("none".into())
    );
    assert_eq!(
        cl.cmd(&["HSET", "h", "f", "10", "g", "abc"]).await,
        Reply::Int(2)
    );
    assert_eq!(cl.cmd(&["TYPE", "h"]).await, Reply::Simple("hash".into()));
    assert_eq!(cl.cmd(&["HSET", "h", "f", "11"]).await, Reply::Int(0));
    assert_eq!(cl.cmd(&["HSETNX", "h", "f", "12"]).await, Reply::Int(0));
    assert_eq!(cl.cmd(&["HSETNX", "h", "new", "x"]).await, Reply::Int(1));
    assert_eq!(cl.cmd(&["HGET", "h", "f"]).await, Reply::bulk("11"));
    assert_eq!(
        cl.cmd(&["HMGET", "h", "f", "absent"]).await,
        Reply::Array(Some(vec![Reply::bulk("11"), Reply::Bulk(None)]))
    );
    assert_eq!(cl.cmd(&["HLEN", "h"]).await, Reply::Int(3));
    assert_eq!(cl.cmd(&["HEXISTS", "h", "g"]).await, Reply::Int(1));
    assert_eq!(cl.cmd(&["HEXISTS", "h", "absent"]).await, Reply::Int(0));
    assert_eq!(cl.cmd(&["HSTRLEN", "h", "g"]).await, Reply::Int(3));
    for command in ["HGETALL", "HKEYS", "HVALS"] {
        assert!(matches!(
            cl.cmd(&[command, "h"]).await,
            Reply::Array(Some(_))
        ));
    }
    assert_eq!(
        cl.cmd(&["HINCRBY", "h", "counter", "2"]).await,
        Reply::Int(2)
    );
    assert_eq!(
        cl.cmd(&["HINCRBY", "h", "counter", "-1"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        cl.cmd(&["HSET", "h", "counter", "9223372036854775807"])
            .await,
        Reply::Int(0)
    );
    assert_eq!(
        cl.cmd(&["HINCRBY", "h", "counter", "1"]).await,
        Reply::Error("ERR increment or decrement would overflow".into())
    );
    assert_eq!(cl.cmd(&["HSET", "h", "float", "10.5"]).await, Reply::Int(1));
    assert_eq!(
        cl.cmd(&["HINCRBYFLOAT", "h", "float", "0.1"]).await,
        Reply::bulk("10.6")
    );
    assert_eq!(cl.cmd(&["HSET", "h", "exp", "5.0e3"]).await, Reply::Int(1));
    assert_eq!(
        cl.cmd(&["HINCRBYFLOAT", "h", "exp", "2"]).await,
        Reply::bulk("5002")
    );
    assert_eq!(
        cl.cmd(&["HSET", "h", "huge", "1.7976931348623157e308"])
            .await,
        Reply::Int(1)
    );
    assert_eq!(
        cl.cmd(&["HINCRBYFLOAT", "h", "huge", "1.7976931348623157e308"])
            .await,
        Reply::Error("ERR increment would produce NaN or Infinity".into())
    );
    for increment in ["NaN", "inf"] {
        assert_eq!(
            cl.cmd(&["HINCRBYFLOAT", "h", "float", increment]).await,
            Reply::Error("ERR increment would produce NaN or Infinity".into())
        );
    }
    assert_eq!(cl.cmd(&["HSET", "h", "bad", "x"]).await, Reply::Int(1));
    assert_eq!(
        cl.cmd(&["HINCRBY", "h", "bad", "1"]).await,
        Reply::Error("ERR hash value is not an integer".into())
    );

    let wrongtype = "WRONGTYPE Operation against a key holding the wrong kind of value";
    assert_eq!(cl.cmd(&["GET", "h"]).await, Reply::Error(wrongtype.into()));
    assert_eq!(cl.cmd(&["MGET", "h"]).await, Reply::Error(wrongtype.into()));
    assert_eq!(
        cl.cmd(&["HSET", "set-overwrite", "field", "value"]).await,
        Reply::Int(1)
    );
    assert_eq!(cl.cmd(&["SET", "set-overwrite", "x"]).await, Reply::ok());
    assert_eq!(cl.cmd(&["GET", "set-overwrite"]).await, Reply::bulk("x"));
    assert_eq!(
        cl.cmd(&["MSET", "h", "x"]).await,
        Reply::Error(wrongtype.into())
    );
    assert_eq!(cl.cmd(&["INCR", "h"]).await, Reply::Error(wrongtype.into()));
    assert_eq!(cl.cmd(&["HGET", "plain", "f"]).await, Reply::Bulk(None));
    assert_eq!(cl.cmd(&["SET", "plain", "v"]).await, Reply::ok());
    for args in [
        vec!["HSET", "plain", "f", "v"],
        vec!["HSETNX", "plain", "f", "v"],
        vec!["HGET", "plain", "f"],
        vec!["HMGET", "plain", "f"],
        vec!["HDEL", "plain", "f"],
        vec!["HLEN", "plain"],
        vec!["HEXISTS", "plain", "f"],
        vec!["HGETALL", "plain"],
        vec!["HKEYS", "plain"],
        vec!["HVALS", "plain"],
        vec!["HSTRLEN", "plain", "f"],
        vec!["HINCRBY", "plain", "f", "1"],
        vec!["HINCRBYFLOAT", "plain", "f", "1"],
    ] {
        assert_eq!(
            cl.cmd(&args).await,
            Reply::Error(wrongtype.into()),
            "{args:?}"
        );
    }

    assert_eq!(cl.cmd(&["PEXPIRE", "h", "60000"]).await, Reply::Int(1));
    assert!(matches!(cl.cmd(&["PTTL", "h"]).await, Reply::Int(ms) if ms > 0));
    assert_eq!(cl.cmd(&["PERSIST", "h"]).await, Reply::Int(1));
    assert_eq!(cl.cmd(&["TTL", "h"]).await, Reply::Int(-1));
    assert_eq!(
        cl.cmd(&["HDEL", "h", "f", "g", "new", "counter", "float", "exp", "huge", "bad"])
            .await,
        Reply::Int(8)
    );
    assert_eq!(cl.cmd(&["TYPE", "h"]).await, Reply::Simple("none".into()));
    assert_eq!(cl.cmd(&["EXISTS", "h"]).await, Reply::Int(0));
    srv.stop().await;
}

/// 32 clients race INCR on one key. Every returned value must be distinct and
/// together they must be exactly 1..=N: no lost or duplicated increments.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_incr_is_linearizable() {
    let srv = start(cfg()).await;
    let (clients, per) = (32, 1000);
    let tasks: Vec<_> = (0..clients)
        .map(|_| {
            let addr = srv.addr;
            tokio::spawn(async move {
                let mut cl = Client::connect(addr).await;
                let mut seen = Vec::with_capacity(per);
                for _ in 0..per / 50 {
                    cl.send(&vec![c(&["INCR", "ctr"]); 50]).await;
                    for _ in 0..50 {
                        match cl.read().await {
                            Some(Reply::Int(n)) => seen.push(n),
                            r => panic!("unexpected {r:?}"),
                        }
                    }
                }
                seen
            })
        })
        .collect();
    let mut all = HashSet::new();
    for t in tasks {
        for n in t.await.unwrap() {
            assert!(all.insert(n), "duplicate counter value {n}");
        }
    }
    let total = (clients * per) as i64;
    assert_eq!(all, (1..=total).collect());
    let mut cl = Client::connect(srv.addr).await;
    assert_eq!(
        cl.cmd(&["GET", "ctr"]).await,
        Reply::bulk(&total.to_string())
    );
    srv.stop().await;
}

/// Writers MSET 8 keys (spread over shards) to one value; readers MGET them
/// and must never observe a mix of two writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn mset_mget_are_atomic_over_tcp() {
    let srv = start(cfg()).await;
    let keys: Vec<String> = (0..8).map(|i| format!("atom:{i}")).collect();
    let shards: HashSet<_> = keys
        .iter()
        .map(|k| srv.shared.store.shard_of(k.as_bytes()))
        .collect();
    assert!(shards.len() >= 4, "keys should span shards");
    let mut tasks = Vec::new();
    for w in 0..4 {
        let (addr, keys) = (srv.addr, keys.clone());
        tasks.push(tokio::spawn(async move {
            let mut cl = Client::connect(addr).await;
            for i in 0..2000 {
                let v = format!("{w}:{i}");
                let mut cmd = vec!["MSET".to_string()];
                for k in &keys {
                    cmd.push(k.clone());
                    cmd.push(v.clone());
                }
                cl.send(&[cmd]).await;
                assert_eq!(cl.read().await, Some(Reply::ok()));
            }
        }));
    }
    for _ in 0..4 {
        let (addr, keys) = (srv.addr, keys.clone());
        tasks.push(tokio::spawn(async move {
            let mut cl = Client::connect(addr).await;
            let mut cmd = vec!["MGET".to_string()];
            cmd.extend(keys);
            for _ in 0..2000 {
                cl.send(&[cmd.clone()]).await;
                let Some(Reply::Array(Some(v))) = cl.read().await else {
                    panic!()
                };
                assert!(v.windows(2).all(|w| w[0] == w[1]), "torn read: {v:?}");
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cross_shard_transfer_and_mget_preserve_the_sum() {
    let srv = start(cfg()).await;
    let source = "transfer:source".to_string();
    let dest = (0..1000)
        .map(|i| format!("transfer:dest:{i}"))
        .find(|key| {
            srv.shared.store.shard_of(source.as_bytes())
                != srv.shared.store.shard_of(key.as_bytes())
        })
        .unwrap();
    assert_ne!(
        srv.shared.store.shard_of(source.as_bytes()),
        srv.shared.store.shard_of(dest.as_bytes())
    );
    let mut setup = Client::connect(srv.addr).await;
    assert_eq!(setup.cmd(&["SET", &source, "500"]).await, Reply::ok());
    assert_eq!(setup.cmd(&["SET", &dest, "0"]).await, Reply::ok());

    let done = Arc::new(AtomicBool::new(false));
    let reader_done = done.clone();
    let (addr, read_source, read_dest) = (srv.addr, source.clone(), dest.clone());
    let reader = tokio::spawn(async move {
        let mut client = Client::connect(addr).await;
        let mut samples = 0;
        while !reader_done.load(Relaxed) || samples == 0 {
            let reply = client.cmd(&["MGET", &read_source, &read_dest]).await;
            let Reply::Array(Some(values)) = reply else {
                panic!("MGET: {reply:?}");
            };
            let value = |reply: &Reply| match reply {
                Reply::Bulk(Some(bytes)) => {
                    std::str::from_utf8(bytes).unwrap().parse::<i64>().unwrap()
                }
                other => panic!("MGET value: {other:?}"),
            };
            assert_eq!(value(&values[0]) + value(&values[1]), 500);
            samples += 1;
        }
        samples
    });

    let writer_done = done.clone();
    let (addr, write_source, write_dest) = (srv.addr, source, dest);
    let writer = tokio::spawn(async move {
        let mut client = Client::connect(addr).await;
        for i in 0..1000 {
            let (from, to) = if i % 2 == 0 {
                (&write_source, &write_dest)
            } else {
                (&write_dest, &write_source)
            };
            client
                .send(&[
                    c(&["MULTI"]),
                    c(&["DECRBY", from, "1"]),
                    c(&["INCRBY", to, "1"]),
                    c(&["EXEC"]),
                ])
                .await;
            assert_eq!(client.read().await, Some(Reply::ok()));
            assert_eq!(client.read().await, Some(Reply::Simple("QUEUED".into())));
            assert_eq!(client.read().await, Some(Reply::Simple("QUEUED".into())));
            assert!(matches!(
                client.read().await,
                Some(Reply::Array(Some(values)))
                    if values.len() == 2
                        && matches!(values[0], Reply::Int(_))
                        && matches!(values[1], Reply::Int(_))
            ));
        }
        writer_done.store(true, Relaxed);
    });
    writer.await.unwrap();
    assert!(reader.await.unwrap() > 0);
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn max_clients_rejects_then_recovers() {
    let srv = start(Config {
        max_clients: 2,
        ..cfg()
    })
    .await;
    let mut a = Client::connect(srv.addr).await;
    let mut b = Client::connect(srv.addr).await;
    assert_eq!(a.cmd(&["PING"]).await, Reply::Simple("PONG".into()));
    assert_eq!(b.cmd(&["PING"]).await, Reply::Simple("PONG".into()));
    let mut rejected = Client::connect(srv.addr).await;
    assert_eq!(
        rejected.read().await,
        Some(Reply::Error("ERR max number of clients reached".into()))
    );
    assert_eq!(rejected.read().await, None);
    assert_eq!(srv.shared.metrics.connections_rejected.load(Relaxed), 1);
    drop(a);
    let m = srv.shared.clone();
    eventually("permit release", || {
        m.metrics.connections_active.load(Relaxed) == 1
    })
    .await;
    let mut d = Client::connect(srv.addr).await;
    assert_eq!(d.cmd(&["PING"]).await, Reply::Simple("PONG".into()));
    srv.stop().await;
}

/// A client that floods GETs for a big value and never reads must not make
/// the server buffer its replies, and must not slow anyone else down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_consumer_gets_backpressure_and_is_isolated() {
    let srv = start(cfg()).await;
    let mut setup = Client::connect(srv.addr).await;
    let big = "x".repeat(256 << 10);
    assert_eq!(setup.cmd(&["SET", "big", &big]).await, Reply::ok());

    let mut slow = Client::connect(srv.addr).await;
    slow.send(&vec![c(&["GET", "big"]); 400]).await; // 100 MiB of replies
    tokio::time::sleep(Duration::from_millis(300)).await;

    let t = Instant::now();
    let mut fast = Client::connect(srv.addr).await;
    for _ in 0..1000 {
        assert_eq!(fast.cmd(&["PING"]).await, Reply::Simple("PONG".into()));
    }
    assert!(
        t.elapsed() < Duration::from_secs(2),
        "fast client slowed: {:?}",
        t.elapsed()
    );

    let written = srv.shared.metrics.bytes_written_total.load(Relaxed);
    assert!(
        written < 40 << 20,
        "server pushed {written} bytes into a client that is not reading"
    );
    drop(slow);
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protocol_errors_and_limits_close_the_connection() {
    let limits = Limits {
        max_bulk: 1024,
        ..Limits::default()
    };
    let srv = start(Config {
        limits,
        max_query_buffer: 4096,
        ..cfg()
    })
    .await;
    for (input, want) in [
        (&b"*1\r\n$x\r\n"[..], "ERR Protocol error: invalid length"),
        (
            b"*1\r\n$2048\r\n",
            "ERR Protocol error: invalid bulk length",
        ),
        // Valid but incomplete frame that outgrows the 4 KiB query buffer.
        (
            &[&b"*1000\r\n"[..], &b"$1\r\na\r\n".repeat(699)].concat()[..],
            "ERR Protocol error: query buffer limit exceeded",
        ),
    ] {
        let mut cl = Client::connect(srv.addr).await;
        let _ = cl.s.write_all(input).await;
        assert_eq!(cl.read().await, Some(Reply::Error(want.into())), "{want}");
        assert_eq!(cl.read().await, None);
    }
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_expiry_reclaims_untouched_keys() {
    let srv = start(Config {
        sweep_interval: Duration::from_millis(10),
        ..cfg()
    })
    .await;
    let mut cl = Client::connect(srv.addr).await;
    let cmds: Vec<_> = (0..500)
        .map(|i| c(&["SET", &format!("t{i}"), "v", "PX", "30"]))
        .collect();
    cl.send(&cmds).await;
    for _ in 0..500 {
        cl.read().await.unwrap();
    }
    assert_eq!(cl.cmd(&["SET", "keep", "v"]).await, Reply::ok());
    let sh = srv.shared.clone();
    eventually("sweep", || sh.store.len() == 1).await;
    assert_eq!(sh.store.expired_total(), 500);
    assert_eq!(cl.cmd(&["DBSIZE"]).await, Reply::Int(1));
    srv.stop().await;
}

/// Shutdown while a client is mid-pipeline: every command the server executed
/// was answered, every answer reflects an executed command, idle clients see
/// EOF, and the listener is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graceful_shutdown_answers_everything_it_executed() {
    let mut srv = Some(start(cfg()).await);
    let addr = srv.as_ref().unwrap().addr;
    let shared = srv.as_ref().unwrap().shared.clone();
    let mut idle = Client::connect(addr).await;
    assert_eq!(idle.cmd(&["PING"]).await, Reply::Simple("PONG".into()));
    let mut partial = Client::connect(addr).await;
    partial
        .s
        .write_all(b"*2\r\n$3\r\nGET\r\n$5\r\nab")
        .await
        .unwrap();

    // Write from a separate task so the pipeline cannot deadlock on full buffers.
    let (mut rd, mut wr) = TcpStream::connect(addr).await.unwrap().into_split();
    let mut req = BytesMut::new();
    for _ in 0..200_000 {
        encode_command(&mut req, &["INCR", "n"]);
    }
    let writer = tokio::spawn(async move {
        let _ = wr.write_all(&req).await;
    });
    let mut buf = BytesMut::new();
    let mut answered = 0;
    let mut stopping = None;
    loop {
        while let Some(r) = parse_reply(&mut buf).unwrap() {
            answered += 1;
            assert_eq!(r, Reply::Int(answered));
        }
        if answered > 0 && stopping.is_none() {
            stopping = Some(tokio::spawn(srv.take().unwrap().stop()));
        }
        match rd.read_buf(&mut buf).await {
            Ok(0) => break,
            Ok(_) => {}
            Err(e) => panic!("replies lost to {e}"),
        }
    }
    let took = stopping.unwrap().await.unwrap();
    assert!(took < Duration::from_secs(5), "shutdown took {took:?}");
    writer.abort();
    let applied = shared.store.get(b"n", Instant::now()).map(|v| v.to_vec());
    assert_eq!(
        applied,
        Some(answered.to_string().into_bytes()),
        "answered {answered}"
    );
    assert_eq!(idle.read().await, None);
    assert_eq!(partial.read().await, None);
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "listener still open"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metrics_endpoint() {
    let srv = start(Config {
        metrics_addr: Some(([127, 0, 0, 1], 0).into()),
        ..cfg()
    })
    .await;
    let mut cl = Client::connect(srv.addr).await;
    cl.cmd(&["SET", "a", "1"]).await;
    let mut s = TcpStream::connect(srv.metrics.unwrap()).await.unwrap();
    s.write_all(b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    let mut body = String::new();
    s.read_to_string(&mut body).await.unwrap();
    assert!(body.starts_with("HTTP/1.1 200 OK"), "{body}");
    for m in [
        "kv_commands_total 1",
        "kv_keys 1",
        "kv_connections_active 1",
        "kv_used_memory_bytes ",
        "kv_maxmemory_bytes 0",
        "kv_evicted_keys_total 0",
        "kv_blocked_clients 0",
        "kv_blocked_served_total 0",
        "kv_blocked_timeouts_total 0",
        "kv_pubsub_channels 0",
    ] {
        assert!(body.contains(m), "missing {m} in\n{body}");
    }
    let mut names = HashSet::new();
    for line in body.lines().filter(|line| line.starts_with("kv_")) {
        let name = line.split_whitespace().next().unwrap();
        assert!(names.insert(name), "duplicate metric name {name}");
    }
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maxmemory_allkeys_lru_evicts_during_pipelined_sets() {
    let srv = start(Config {
        shards: 1,
        maxmemory: 1 << 20,
        eviction: Eviction::AllKeysLru,
        ..cfg()
    })
    .await;
    let mut cl = Client::connect(srv.addr).await;
    let value = "x".repeat(1024);
    let cmds: Vec<_> = (0..10_000)
        .map(|i| c(&["SET", &format!("key{i}"), &value]))
        .collect();
    cl.send(&cmds).await;
    for _ in 0..cmds.len() {
        assert_eq!(cl.read().await, Some(Reply::ok()));
    }
    assert!(srv.shared.store.used_memory() <= 1 << 20);
    assert!(srv.shared.store.evicted_total() > 0);
    let Reply::Bulk(Some(info)) = cl.cmd(&["INFO"]).await else {
        panic!("INFO did not return a bulk reply");
    };
    assert!(
        String::from_utf8_lossy(&info).contains("evicted_keys:"),
        "INFO omitted evicted_keys"
    );
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn noeviction_oom_keeps_tcp_connection_open() {
    let srv = start(Config {
        shards: 1,
        maxmemory: 66,
        eviction: Eviction::NoEviction,
        ..cfg()
    })
    .await;
    let mut cl = Client::connect(srv.addr).await;
    assert_eq!(cl.cmd(&["SET", "k", "v"]).await, Reply::ok());
    assert_eq!(
        cl.cmd(&["SET", "x", "v"]).await,
        Reply::Error("OOM command not allowed when used memory > 'maxmemory'.".into())
    );
    assert_eq!(cl.cmd(&["PING"]).await, Reply::Simple("PONG".into()));
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn blocking_list_fifo_surplus_multikey_and_timeout_cleanup() {
    let srv = start(cfg()).await;
    let mut waiters = Vec::new();
    for index in 0..3 {
        let addr = srv.addr;
        waiters.push(tokio::spawn(async move {
            let mut client = Client::connect(addr).await;
            client.send(&[c(&["BLPOP", "fifo", "3"])]).await;
            client.read().await.unwrap()
        }));
        eventually("FIFO waiter registration", || {
            srv.shared.store.blocked_clients() == index + 1
        })
        .await;
    }

    let mut writer = Client::connect(srv.addr).await;
    let Reply::Bulk(Some(info)) = writer.cmd(&["INFO"]).await else {
        panic!("INFO did not return a bulk reply");
    };
    assert!(
        String::from_utf8_lossy(&info).contains("blocked_clients:3\r\n"),
        "INFO omitted blocked client count"
    );
    assert_eq!(
        writer
            .cmd(&["RPUSH", "fifo", "a", "b", "c", "d", "e"])
            .await,
        Reply::Int(5)
    );
    for (waiter, value) in waiters.into_iter().zip(["a", "b", "c"]) {
        assert_eq!(
            waiter.await.unwrap(),
            Reply::Array(Some(vec![Reply::bulk("fifo"), Reply::bulk(value)]))
        );
    }
    assert_eq!(writer.cmd(&["LLEN", "fifo"]).await, Reply::Int(2));

    let multi_key = tokio::spawn({
        let addr = srv.addr;
        async move {
            let mut client = Client::connect(addr).await;
            client.cmd(&["BLPOP", "first", "second", "1"]).await
        }
    });
    eventually("multi-key waiter registration", || {
        srv.shared.store.blocked_clients() == 1
    })
    .await;
    assert_eq!(
        writer.cmd(&["RPUSH", "second", "value"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        multi_key.await.unwrap(),
        Reply::Array(Some(vec![Reply::bulk("second"), Reply::bulk("value")]))
    );

    let exec_waiter = tokio::spawn({
        let addr = srv.addr;
        async move {
            let mut client = Client::connect(addr).await;
            client.cmd(&["BLPOP", "exec-ready", "1"]).await
        }
    });
    eventually("EXEC waiter registration", || {
        srv.shared.store.blocked_clients() == 1
    })
    .await;
    writer
        .send(&[
            c(&["MULTI"]),
            c(&["RPUSH", "exec-ready", "from-exec"]),
            c(&["EXEC"]),
        ])
        .await;
    assert_eq!(writer.read().await, Some(Reply::ok()));
    assert_eq!(writer.read().await, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(
        writer.read().await,
        Some(Reply::Array(Some(vec![Reply::Int(1)])))
    );
    assert_eq!(
        exec_waiter.await.unwrap(),
        Reply::Array(Some(vec![
            Reply::bulk("exec-ready"),
            Reply::bulk("from-exec")
        ]))
    );

    let move_waiter = tokio::spawn({
        let addr = srv.addr;
        async move {
            let mut client = Client::connect(addr).await;
            client.cmd(&["BLPOP", "move-ready", "1"]).await
        }
    });
    eventually("LMOVE destination waiter registration", || {
        srv.shared.store.blocked_clients() == 1
    })
    .await;
    assert_eq!(
        writer.cmd(&["RPUSH", "move-source", "job"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        writer
            .cmd(&["LMOVE", "move-source", "move-ready", "RIGHT", "LEFT"])
            .await,
        Reply::bulk("job")
    );
    assert_eq!(
        move_waiter.await.unwrap(),
        Reply::Array(Some(vec![Reply::bulk("move-ready"), Reply::bulk("job")]))
    );

    let timeouts_before = srv.shared.store.blocked_timeouts_total();
    assert_eq!(
        writer.cmd(&["BLPOP", "empty", "0.01"]).await,
        Reply::Array(None)
    );
    eventually("blocked timeout cleanup", || {
        srv.shared.store.blocked_clients() == 0
    })
    .await;
    assert_eq!(
        srv.shared.store.blocked_timeouts_total(),
        timeouts_before + 1
    );
    assert_eq!(srv.shared.store.blocked_served_total(), 6);
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn blocking_move_across_shards_preserves_queue_order_and_values() {
    const WAITERS: usize = 8;
    let srv = start(Config { shards: 4, ..cfg() }).await;
    let src = "reliable-source".to_string();
    let dst = (0..100)
        .map(|i| format!("reliable-destination-{i}"))
        .find(|key| {
            srv.shared.store.shard_of(key.as_bytes()) != srv.shared.store.shard_of(src.as_bytes())
        })
        .unwrap();

    let mut waiters = tokio::task::JoinSet::new();
    for id in 0..WAITERS {
        let addr = srv.addr;
        let src = src.clone();
        let dst = dst.clone();
        waiters.spawn(async move {
            let mut client = Client::connect(addr).await;
            let value = match client
                .cmd(&["BLMOVE", &src, &dst, "LEFT", "RIGHT", "0"])
                .await
            {
                Reply::Bulk(Some(value)) => String::from_utf8(value.to_vec()).unwrap(),
                reply => panic!("BLMOVE returned unexpected reply: {reply:?}"),
            };
            (id, value)
        });
        eventually("ordered BLMOVE waiter registration", || {
            srv.shared.store.blocked_clients() == id as u64 + 1
        })
        .await;
    }

    let values: Vec<_> = (0..WAITERS).map(|i| format!("job-{i}")).collect();
    let mut push = vec!["RPUSH".to_string(), src.clone()];
    push.extend(values.clone());
    let push: Vec<_> = push.iter().map(String::as_str).collect();
    let mut writer = Client::connect(srv.addr).await;
    assert_eq!(writer.cmd(&push).await, Reply::Int(WAITERS as i64));

    let mut moved = Vec::with_capacity(WAITERS);
    while let Some(result) = waiters.join_next().await {
        moved.push(result.unwrap());
    }
    moved.sort_unstable_by_key(|(id, _)| *id);
    assert_eq!(
        moved
            .into_iter()
            .map(|(_, value)| value)
            .collect::<Vec<_>>(),
        values
    );
    assert_eq!(writer.cmd(&["LLEN", &src]).await, Reply::Int(0));
    assert_eq!(
        writer.cmd(&["LRANGE", &dst, "0", "-1"]).await,
        Reply::Array(Some(
            values.iter().map(|v| Reply::bulk(v.as_str())).collect()
        ))
    );
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn blocking_list_shutdown_wakes_connection() {
    let srv = start(cfg()).await;
    let blocked = tokio::spawn({
        let addr = srv.addr;
        async move {
            let mut client = Client::connect(addr).await;
            client.send(&[c(&["BLPOP", "shutdown", "0"])]).await;
            client.read().await
        }
    });
    eventually("shutdown waiter registration", || {
        srv.shared.store.blocked_clients() == 1
    })
    .await;
    srv.stop().await;
    assert_eq!(blocked.await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn blocking_list_conservation_32_producers_32_consumers() {
    const CLIENTS: usize = 32;
    const ITEMS_PER_CLIENT: usize = 32;
    let srv = start(Config { shards: 4, ..cfg() }).await;
    let mut consumers = tokio::task::JoinSet::new();
    for consumer in 0..CLIENTS {
        let addr = srv.addr;
        consumers.spawn(async move {
            let mut client = Client::connect(addr).await;
            let mut values = Vec::with_capacity(ITEMS_PER_CLIENT);
            let mut attempt = 0u64;
            while values.len() < ITEMS_PER_CLIENT {
                let mixed = (consumer as u64 + 1)
                    .wrapping_mul(0x9e37_79b9)
                    .wrapping_add(attempt.wrapping_mul(0x85eb_ca6b));
                let timeout = format!("0.00{}", 1 + mixed % 5);
                attempt += 1;
                match client
                    .cmd(&["BLPOP", "k0", "k1", "k2", "k3", &timeout])
                    .await
                {
                    Reply::Array(None) => {}
                    Reply::Array(Some(mut pair)) if pair.len() == 2 => {
                        let Some(Reply::Bulk(Some(value))) = pair.pop() else {
                            panic!("BLPOP returned invalid value: {pair:?}");
                        };
                        values.push(String::from_utf8(value.to_vec()).unwrap());
                    }
                    reply => panic!("BLPOP returned unexpected reply: {reply:?}"),
                }
            }
            values
        });
    }
    eventually("all conservation consumers blocked", || {
        srv.shared.store.blocked_clients() == CLIENTS as u64
    })
    .await;

    let mut producers = tokio::task::JoinSet::new();
    for producer in 0..CLIENTS {
        let addr = srv.addr;
        producers.spawn(async move {
            let mut client = Client::connect(addr).await;
            for item in 0..ITEMS_PER_CLIENT {
                let key = format!("k{}", (producer + item) % 4);
                let value = format!("v{producer}-{item}");
                assert!(matches!(
                    client.cmd(&["RPUSH", &key, &value]).await,
                    Reply::Int(_)
                ));
            }
        });
    }
    while let Some(result) = producers.join_next().await {
        result.unwrap();
    }

    let mut consumed = HashSet::with_capacity(CLIENTS * ITEMS_PER_CLIENT);
    while let Some(result) = consumers.join_next().await {
        for value in result.unwrap() {
            assert!(consumed.insert(value), "value consumed more than once");
        }
    }
    let expected: HashSet<_> = (0..CLIENTS)
        .flat_map(|producer| (0..ITEMS_PER_CLIENT).map(move |item| format!("v{producer}-{item}")))
        .collect();
    assert_eq!(consumed, expected);
    assert_eq!(consumed.len(), 1_024);

    let mut client = Client::connect(srv.addr).await;
    for key in ["k0", "k1", "k2", "k3"] {
        assert_eq!(client.cmd(&["LLEN", key]).await, Reply::Int(0));
    }
    assert_eq!(srv.shared.store.blocked_clients(), 0);
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn blocking_multipop_conservation_32_producers_32_consumers() {
    const CLIENTS: usize = 32;
    const ITEMS_PER_CLIENT: usize = 32;
    let srv = start(Config { shards: 4, ..cfg() }).await;

    let mut list_consumers = tokio::task::JoinSet::new();
    for _ in 0..CLIENTS {
        let addr = srv.addr;
        list_consumers.spawn(async move {
            let mut client = Client::connect(addr).await;
            let mut values = Vec::with_capacity(ITEMS_PER_CLIENT);
            while values.len() < ITEMS_PER_CLIENT {
                match client
                    .cmd(&[
                        "BLMPOP", "5", "4", "list:0", "list:1", "list:2", "list:3", "LEFT",
                        "COUNT", "1",
                    ])
                    .await
                {
                    Reply::Array(Some(mut result)) if result.len() == 2 => {
                        let Reply::Array(Some(mut values_reply)) = result.pop().unwrap() else {
                            panic!("BLMPOP returned invalid values");
                        };
                        let Reply::Bulk(Some(value)) = values_reply.pop().unwrap() else {
                            panic!("BLMPOP returned invalid member");
                        };
                        values.push(String::from_utf8(value.to_vec()).unwrap());
                    }
                    Reply::Array(None) => {}
                    reply => panic!("BLMPOP returned unexpected reply: {reply:?}"),
                }
            }
            values
        });
    }
    eventually("all BLMPOP consumers blocked", || {
        srv.shared.store.blocked_clients() == CLIENTS as u64
    })
    .await;
    let mut list_producers = tokio::task::JoinSet::new();
    for producer in 0..CLIENTS {
        let addr = srv.addr;
        list_producers.spawn(async move {
            let mut client = Client::connect(addr).await;
            for item in 0..ITEMS_PER_CLIENT {
                let key = format!("list:{}", (producer + item) % 4);
                let value = format!("list-{producer}-{item}");
                assert!(matches!(
                    client.cmd(&["RPUSH", &key, &value]).await,
                    Reply::Int(_)
                ));
            }
        });
    }
    while let Some(result) = list_producers.join_next().await {
        result.unwrap();
    }
    let mut list_consumed = HashSet::with_capacity(CLIENTS * ITEMS_PER_CLIENT);
    while let Some(result) = list_consumers.join_next().await {
        for value in result.unwrap() {
            assert!(
                list_consumed.insert(value),
                "list value consumed more than once"
            );
        }
    }
    let list_expected: HashSet<_> = (0..CLIENTS)
        .flat_map(|producer| {
            (0..ITEMS_PER_CLIENT).map(move |item| format!("list-{producer}-{item}"))
        })
        .collect();
    assert_eq!(list_consumed, list_expected);

    let mut zset_consumers = tokio::task::JoinSet::new();
    for _ in 0..CLIENTS {
        let addr = srv.addr;
        zset_consumers.spawn(async move {
            let mut client = Client::connect(addr).await;
            let mut values = Vec::with_capacity(ITEMS_PER_CLIENT);
            while values.len() < ITEMS_PER_CLIENT {
                match client
                    .cmd(&[
                        "BZMPOP", "5", "4", "zset:0", "zset:1", "zset:2", "zset:3", "MIN", "COUNT",
                        "1",
                    ])
                    .await
                {
                    Reply::Array(Some(mut result)) if result.len() == 2 => {
                        let Reply::Array(Some(mut pairs)) = result.pop().unwrap() else {
                            panic!("BZMPOP returned invalid pairs");
                        };
                        let Reply::Array(Some(mut pair)) = pairs.remove(0) else {
                            panic!("BZMPOP returned invalid pair");
                        };
                        let Reply::Bulk(Some(value)) = pair.remove(0) else {
                            panic!("BZMPOP returned invalid member");
                        };
                        values.push(String::from_utf8(value.to_vec()).unwrap());
                    }
                    Reply::Array(None) => {}
                    reply => panic!("BZMPOP returned unexpected reply: {reply:?}"),
                }
            }
            values
        });
    }
    eventually("all BZMPOP consumers blocked", || {
        srv.shared.store.blocked_clients() == CLIENTS as u64
    })
    .await;
    let mut zset_producers = tokio::task::JoinSet::new();
    for producer in 0..CLIENTS {
        let addr = srv.addr;
        zset_producers.spawn(async move {
            let mut client = Client::connect(addr).await;
            for item in 0..ITEMS_PER_CLIENT {
                let key = format!("zset:{}", (producer + item) % 4);
                let value = format!("zset-{producer}-{item}");
                assert_eq!(
                    client.cmd(&["ZADD", &key, &item.to_string(), &value]).await,
                    Reply::Int(1)
                );
            }
        });
    }
    while let Some(result) = zset_producers.join_next().await {
        result.unwrap();
    }
    let mut zset_consumed = HashSet::with_capacity(CLIENTS * ITEMS_PER_CLIENT);
    while let Some(result) = zset_consumers.join_next().await {
        for value in result.unwrap() {
            assert!(
                zset_consumed.insert(value),
                "zset value consumed more than once"
            );
        }
    }
    let zset_expected: HashSet<_> = (0..CLIENTS)
        .flat_map(|producer| {
            (0..ITEMS_PER_CLIENT).map(move |item| format!("zset-{producer}-{item}"))
        })
        .collect();
    assert_eq!(zset_consumed, zset_expected);
    assert_eq!(zset_consumed.len(), CLIENTS * ITEMS_PER_CLIENT);
    assert_eq!(srv.shared.store.blocked_clients(), 0);
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn command_coverage_generic_list_hash_zset_and_sort() {
    let srv = start(cfg()).await;
    let mut client = Client::connect(srv.addr).await;
    assert_eq!(
        client.cmd(&["RENAME", "missing", "destination"]).await,
        Reply::Error("ERR no such key".into())
    );
    assert_eq!(
        client.cmd(&["SET", "rename:src", "value"]).await,
        Reply::ok()
    );
    assert_eq!(
        client.cmd(&["RENAME", "rename:src", "rename:dst"]).await,
        Reply::ok()
    );
    assert_eq!(
        client.cmd(&["RENAMENX", "rename:dst", "rename:dst"]).await,
        Reply::Int(0)
    );
    assert_eq!(
        client.cmd(&["TOUCH", "rename:dst", "missing"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        client.cmd(&["OBJECT", "ENCODING", "rename:dst"]).await,
        Reply::bulk("embstr")
    );
    assert_eq!(
        client.cmd(&["OBJECT", "FREQ", "rename:dst"]).await,
        Reply::Error("ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.".into())
    );
    assert_eq!(
        client.cmd(&["EXPIRETIME", "rename:dst"]).await,
        Reply::Int(-1)
    );
    assert_eq!(
        client.cmd(&["PEXPIRETIME", "rename:dst"]).await,
        Reply::Int(-1)
    );

    assert_eq!(
        client.cmd(&["RPUSH", "list", "a", "c"]).await,
        Reply::Int(2)
    );
    assert_eq!(
        client.cmd(&["LINSERT", "list", "BEFORE", "c", "b"]).await,
        Reply::Int(3)
    );
    assert_eq!(
        client
            .cmd(&["LINSERT", "list", "AFTER", "missing-pivot", "x"])
            .await,
        Reply::Int(-1)
    );
    assert_eq!(
        client
            .cmd(&["LINSERT", "missing", "AFTER", "pivot", "x"])
            .await,
        Reply::Int(0)
    );
    assert_eq!(
        client.cmd(&["LPOS", "list", "b", "COUNT", "2"]).await,
        Reply::Array(Some(vec![Reply::Int(1)]))
    );
    assert_eq!(
        client
            .cmd(&["LMPOP", "1", "list", "LEFT", "COUNT", "2"])
            .await,
        Reply::Array(Some(vec![
            Reply::bulk("list"),
            Reply::Array(Some(vec![Reply::bulk("a"), Reply::bulk("b")]))
        ]))
    );

    assert_eq!(
        client.cmd(&["ZADD", "za", "1", "a", "2", "b"]).await,
        Reply::Int(2)
    );
    assert_eq!(
        client.cmd(&["ZADD", "zb", "2", "a", "3", "c"]).await,
        Reply::Int(2)
    );
    assert_eq!(
        client.cmd(&["ZUNION", "2", "za", "zb", "WITHSCORES"]).await,
        Reply::Array(Some(vec![
            Reply::bulk("b"),
            Reply::bulk("2"),
            Reply::bulk("a"),
            Reply::bulk("3"),
            Reply::bulk("c"),
            Reply::bulk("3"),
        ]))
    );
    assert_eq!(
        client.cmd(&["ZINTERCARD", "2", "za", "zb"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        client
            .cmd(&["ZUNIONSTORE", "zstore", "2", "za", "zb"])
            .await,
        Reply::Int(3)
    );
    assert_eq!(
        client
            .cmd(&["ZRANGESTORE", "zrange", "zstore", "0", "1"])
            .await,
        Reply::Int(2)
    );
    assert_eq!(
        client
            .cmd(&["ZMPOP", "1", "zstore", "MIN", "COUNT", "2"])
            .await,
        Reply::Array(Some(vec![
            Reply::bulk("zstore"),
            Reply::Array(Some(vec![
                Reply::Array(Some(vec![Reply::bulk("b"), Reply::bulk("2")])),
                Reply::Array(Some(vec![Reply::bulk("a"), Reply::bulk("3")])),
            ]))
        ]))
    );

    assert_eq!(
        client
            .cmd(&["HSET", "hash", "a", "value-a", "b", "value-b"])
            .await,
        Reply::Int(2)
    );
    let random_field = client.cmd(&["HRANDFIELD", "hash"]).await;
    assert!(matches!(random_field, Reply::Bulk(Some(field)) if field == "a" || field == "b"));

    assert_eq!(
        client.cmd(&["RPUSH", "sort:list", "3", "1", "2"]).await,
        Reply::Int(3)
    );
    assert_eq!(
        client.cmd(&["SORT", "sort:list"]).await,
        Reply::Array(Some(vec![
            Reply::bulk("1"),
            Reply::bulk("2"),
            Reply::bulk("3"),
        ]))
    );
    assert_eq!(
        client.cmd(&["SORT", "sort:list", "BY", "nosort"]).await,
        Reply::Array(Some(vec![
            Reply::bulk("3"),
            Reply::bulk("1"),
            Reply::bulk("2"),
        ]))
    );
    assert_eq!(
        client.cmd(&["HSET", "hash:1", "name", "first",]).await,
        Reply::Int(1)
    );
    assert_eq!(
        client.cmd(&["HSET", "hash:2", "name", "second",]).await,
        Reply::Int(1)
    );
    assert_eq!(
        client
            .cmd(&["SORT", "sort:list", "BY", "nosort", "GET", "hash:*->name",])
            .await,
        Reply::Array(Some(vec![
            Reply::Bulk(None),
            Reply::bulk("first"),
            Reply::bulk("second"),
        ]))
    );

    assert_eq!(
        client.cmd(&["RPUSH", "multi:list", "a", "c"]).await,
        Reply::Int(2)
    );
    assert_eq!(
        client.cmd(&["ZADD", "multi:z1", "1", "a"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        client.cmd(&["ZADD", "multi:z2", "2", "b"]).await,
        Reply::Int(1)
    );
    assert_eq!(
        client.cmd(&["SET", "multi:rename-src", "value"]).await,
        Reply::ok()
    );
    assert_eq!(client.cmd(&["MULTI"]).await, Reply::ok());
    assert_eq!(
        client
            .cmd(&["LINSERT", "multi:list", "BEFORE", "c", "b"])
            .await,
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        client
            .cmd(&["ZUNIONSTORE", "multi:dst", "2", "multi:z1", "multi:z2"])
            .await,
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        client
            .cmd(&["RENAME", "multi:rename-src", "multi:rename-dst"])
            .await,
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        client.cmd(&["EXEC"]).await,
        Reply::Array(Some(vec![Reply::Int(3), Reply::Int(2), Reply::ok(),]))
    );
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn list_commands_and_blocking_multi_semantics() {
    let srv = start(cfg()).await;
    let mut client = Client::connect(srv.addr).await;
    assert_eq!(
        client.cmd(&["TYPE", "missing"]).await,
        Reply::Simple("none".into())
    );
    assert_eq!(
        client.cmd(&["LPUSH", "list", "a", "b", "c"]).await,
        Reply::Int(3)
    );
    assert_eq!(
        client.cmd(&["LRANGE", "list", "-2", "-1"]).await,
        Reply::Array(Some(vec![Reply::bulk("b"), Reply::bulk("a")]))
    );
    assert_eq!(
        client.cmd(&["LINDEX", "list", "-1"]).await,
        Reply::bulk("a")
    );
    assert_eq!(client.cmd(&["LSET", "list", "-1", "z"]).await, Reply::ok());
    assert_eq!(client.cmd(&["LREM", "list", "1", "b"]).await, Reply::Int(1));
    assert_eq!(
        client.cmd(&["LREM", "list", "-1", "c"]).await,
        Reply::Int(1)
    );
    assert_eq!(client.cmd(&["LPUSHX", "missing", "x"]).await, Reply::Int(0));
    assert_eq!(
        client.cmd(&["RPOP", "list", "2"]).await,
        Reply::Array(Some(vec![Reply::bulk("z")]))
    );
    assert_eq!(
        client.cmd(&["LPOP", "missing", "1"]).await,
        Reply::Array(None)
    );
    assert_eq!(
        client.cmd(&["LSET", "missing", "0", "x"]).await,
        Reply::Error("ERR no such key".into())
    );
    assert_eq!(client.cmd(&["RPUSH", "list", "value"]).await, Reply::Int(1));
    assert_eq!(
        client.cmd(&["LSET", "list", "1", "x"]).await,
        Reply::Error("ERR index out of range".into())
    );

    assert_eq!(
        client.cmd(&["RPUSH", "rotate", "a", "b", "c"]).await,
        Reply::Int(3)
    );
    assert_eq!(
        client
            .cmd(&["LMOVE", "rotate", "rotate", "LEFT", "RIGHT"])
            .await,
        Reply::bulk("a")
    );
    assert_eq!(
        client.cmd(&["LRANGE", "rotate", "0", "-1"]).await,
        Reply::Array(Some(vec![
            Reply::bulk("b"),
            Reply::bulk("c"),
            Reply::bulk("a")
        ]))
    );

    assert_eq!(client.cmd(&["SET", "string", "v"]).await, Reply::ok());
    assert!(matches!(
        client.cmd(&["LLEN", "string"]).await,
        Reply::Error(message) if message.starts_with("WRONGTYPE")
    ));

    client
        .send(&[c(&["MULTI"]), c(&["BLPOP", "empty", "0"]), c(&["EXEC"])])
        .await;
    assert_eq!(client.read().await, Some(Reply::ok()));
    assert_eq!(client.read().await, Some(Reply::Simple("QUEUED".into())));
    assert_eq!(
        client.read().await,
        Some(Reply::Array(Some(vec![Reply::Array(None)])))
    );
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn list_command_edges_and_blocking_moves() {
    let srv = start(cfg()).await;
    let mut client = Client::connect(srv.addr).await;
    assert_eq!(client.cmd(&["RPUSHX", "missing", "x"]).await, Reply::Int(0));
    assert_eq!(
        client.cmd(&["RPUSH", "trim", "a", "b", "c"]).await,
        Reply::Int(3)
    );
    assert_eq!(
        client.cmd(&["TYPE", "trim"]).await,
        Reply::Simple("list".into())
    );
    assert_eq!(
        client.cmd(&["LPUSHX", "trim", "front"]).await,
        Reply::Int(4)
    );
    assert_eq!(
        client.cmd(&["LTRIM", "trim", "-2", "-1"]).await,
        Reply::ok()
    );
    assert_eq!(
        client.cmd(&["LRANGE", "trim", "0", "-1"]).await,
        Reply::Array(Some(vec![Reply::bulk("b"), Reply::bulk("c")]))
    );
    assert_eq!(client.cmd(&["LTRIM", "trim", "2", "1"]).await, Reply::ok());
    assert_eq!(client.cmd(&["LLEN", "trim"]).await, Reply::Int(0));

    assert_eq!(
        client.cmd(&["RPUSH", "right", "a", "b"]).await,
        Reply::Int(2)
    );
    assert_eq!(
        client.cmd(&["BRPOP", "right", "1"]).await,
        Reply::Array(Some(vec![Reply::bulk("right"), Reply::bulk("b")]))
    );
    assert_eq!(client.cmd(&["LPOP", "right"]).await, Reply::bulk("a"));
    assert_eq!(
        client
            .cmd(&["BLMOVE", "empty", "destination", "LEFT", "RIGHT", "0.01"])
            .await,
        Reply::Bulk(None)
    );
    assert_eq!(client.cmd(&["RPUSH", "source", "job"]).await, Reply::Int(1));
    assert_eq!(
        client
            .cmd(&["BLMOVE", "source", "destination", "LEFT", "RIGHT", "0",])
            .await,
        Reply::bulk("job")
    );
    assert_eq!(
        client.cmd(&["LRANGE", "destination", "0", "-1"]).await,
        Reply::Array(Some(vec![Reply::bulk("job")]))
    );
    assert_eq!(
        client.cmd(&["LPUSH", "destination", "wrongtype"]).await,
        Reply::Int(2)
    );
    assert_eq!(
        client.cmd(&["LSET", "destination", "0", "x"]).await,
        Reply::ok()
    );
    assert_eq!(
        client.cmd(&["RPUSHX", "destination", "tail"]).await,
        Reply::Int(3)
    );
    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn acl_revokes_blocked_clients_and_migrate_auth2_authenticates_target() {
    let source = start(cfg()).await;
    let mut target_config = cfg();
    target_config.acl = AclConfig {
        requirepass: Some("target-secret".into()),
        aclfile: None,
    };
    let target = start(target_config).await;

    let mut admin = Client::connect(source.addr).await;
    assert_eq!(
        admin
            .cmd(&[
                "ACL",
                "SETUSER",
                "reader",
                "on",
                ">reader-secret",
                "~blocked:*",
                "+blpop",
            ])
            .await,
        Reply::ok()
    );
    let mut reader = Client::connect(source.addr).await;
    assert_eq!(
        reader.cmd(&["AUTH", "reader", "reader-secret"]).await,
        Reply::ok()
    );
    reader.send(&[c(&["BLPOP", "blocked:key", "0"])]).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        admin.cmd(&["ACL", "SETUSER", "reader", "-blpop"]).await,
        Reply::ok()
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), reader.read())
            .await
            .expect("revoked blocking client was not woken")
            .unwrap(),
        Reply::Error("NOPERM User reader has no permissions to run the 'blpop' command".into())
    );

    let key = "acl:migrate:auth2";
    assert_eq!(admin.cmd(&["SET", key, "value"]).await, Reply::ok());
    assert_eq!(
        admin
            .cmd(&[
                "MIGRATE",
                "127.0.0.1",
                &target.addr.port().to_string(),
                key,
                "0",
                "1000",
                "AUTH2",
                "default",
                "target-secret",
            ])
            .await,
        Reply::ok()
    );
    assert_eq!(admin.cmd(&["GET", key]).await, Reply::Bulk(None));
    let mut target_client = Client::connect(target.addr).await;
    assert_eq!(
        target_client
            .cmd(&["AUTH", "default", "target-secret"])
            .await,
        Reply::ok()
    );
    assert_eq!(target_client.cmd(&["GET", key]).await, Reply::bulk("value"));

    source.stop().await;
    target.stop().await;
}
