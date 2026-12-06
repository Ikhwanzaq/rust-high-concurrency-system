//! End-to-end tests over real TCP against an in-process server.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use rhcs::resp::{encode_command, parse_reply, Limits, Reply};
use rhcs::server::{Config, Server, Shared};
use rhcs::store::Eviction;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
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
}

fn c(args: &[&str]) -> Vec<String> {
    args.iter().map(|s| s.to_string()).collect()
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
        cl.cmd(&["SET", "h", "x"]).await,
        Reply::Error(wrongtype.into())
    );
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
    ] {
        assert!(body.contains(m), "missing {m} in\n{body}");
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
