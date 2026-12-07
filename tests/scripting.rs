use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use rhcs::resp::{encode_command, parse_reply, Reply};
use rhcs::server::{Config, Server};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{oneshot, Mutex};
use tokio::task::JoinHandle;

static SCRIPT_TEST_LOCK: Mutex<()> = Mutex::const_new(());

struct Running {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<std::io::Result<()>>,
    shared: Arc<rhcs::server::Shared>,
}

async fn start_with_limits(time_limit: Duration, memory_limit: usize) -> Running {
    let server = Server::bind(Config {
        addr: ([127, 0, 0, 1], 0).into(),
        shards: 64,
        lua_time_limit: time_limit,
        lua_maxmemory: memory_limit,
        ..Config::default()
    })
    .await
    .unwrap();
    let addr = server.local_addr().unwrap();
    let shared = server.shared();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(server.run(async move {
        let _ = stopped.await;
    }));
    Running {
        addr,
        stop,
        task,
        shared,
    }
}

async fn start() -> Running {
    start_with_limits(Duration::from_secs(5), 64 << 20).await
}

async fn connect(addr: SocketAddr) -> TcpStream {
    TcpStream::connect(addr).await.unwrap()
}

async fn command(stream: &mut TcpStream, args: &[&[u8]]) -> Reply {
    let mut request = BytesMut::new();
    encode_command(&mut request, args);
    stream.write_all(&request).await.unwrap();
    let mut response = BytesMut::new();
    loop {
        let parsed = parse_reply(&mut response)
            .unwrap_or_else(|error| panic!("{error}; response={response:?}"));
        if let Some(reply) = parsed {
            return reply;
        }
        stream.read_buf(&mut response).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scripting_cache_conversions_and_readonly() {
    let _test_guard = SCRIPT_TEST_LOCK.lock().await;
    let server = start().await;
    let mut stream = connect(server.addr).await;
    let eval = command(
        &mut stream,
        &[
            b"EVAL",
            b"return {redis.call('set',KEYS[1],ARGV[1]),redis.call('get',KEYS[1]),3.8,true,false}",
            b"1",
            b"lua:key",
            b"value",
        ],
    )
    .await;
    assert_eq!(
        eval,
        Reply::Array(Some(vec![
            Reply::Simple("OK".into()),
            Reply::Bulk(Some(Bytes::from_static(b"value"))),
            Reply::Int(3),
            Reply::Int(1),
            Reply::Bulk(None),
        ]))
    );

    let source = b"return redis.call('get')";
    let sha = rhcs::scripting::script_sha(source);
    assert_eq!(
        command(&mut stream, &[b"EVAL", source, b"0"]).await,
        Reply::Error(format!(
            "ERR Wrong number of args calling Redis command from script script: {sha}, on @user_script:1."
        ))
    );

    let loaded = command(
        &mut stream,
        &[b"SCRIPT", b"LOAD", b"return redis.call('get',KEYS[1])"],
    )
    .await;
    let Reply::Bulk(Some(sha)) = loaded else {
        panic!("SCRIPT LOAD did not return a SHA");
    };
    assert_eq!(
        command(&mut stream, &[b"SCRIPT", b"EXISTS", sha.as_ref()]).await,
        Reply::Array(Some(vec![Reply::Int(1)]))
    );
    assert!(matches!(
        command(&mut stream, &[b"EVALSHA", sha.as_ref(), b"1", b"lua:key"]).await,
        Reply::Bulk(Some(_)) | Reply::Bulk(None)
    ));
    assert!(matches!(
        command(
            &mut stream,
            &[b"EVAL_RO", b"return redis.call('set',KEYS[1],'x')", b"1", b"lua:key"]
        )
        .await,
        Reply::Error(error) if error.contains("read-only scripts")
    ));
    let global_source = b"global_write=1";
    let global_sha = rhcs::scripting::script_sha(global_source);
    assert_eq!(
        command(&mut stream, &[b"EVAL", global_source, b"0"]).await,
        Reply::Error(format!(
            "ERR user_script:1: Attempt to modify a readonly table script: {global_sha}, on @user_script:1."
        ))
    );
    assert!(matches!(
        command(&mut stream, &[b"EVAL", b"math=nil", b"0"]).await,
        Reply::Error(error) if error.contains("Attempt to modify a readonly table")
    ));
    let missing_sha = vec![b'0'; 40];
    assert!(matches!(
        command(&mut stream, &[b"EVALSHA", &missing_sha, b"0"]).await,
        Reply::Error(error) if error.starts_with("NOSCRIPT")
    ));
    assert_eq!(
        command(&mut stream, &[b"SCRIPT", b"FLUSH"]).await,
        Reply::Simple("OK".into())
    );
    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lua_publish_delivers_pubsub_message() {
    let _test_guard = SCRIPT_TEST_LOCK.lock().await;
    let server = start().await;
    let mut subscriber = connect(server.addr).await;
    assert_eq!(
        command(&mut subscriber, &[b"SUBSCRIBE", b"lua-events"]).await,
        Reply::Array(Some(vec![
            Reply::bulk("subscribe"),
            Reply::bulk("lua-events"),
            Reply::Int(1)
        ]))
    );
    let mut publisher = connect(server.addr).await;
    assert_eq!(
        command(
            &mut publisher,
            &[
                b"EVAL",
                b"return redis.call('publish',ARGV[1],ARGV[2])",
                b"0",
                b"lua-events",
                b"from-lua",
            ],
        )
        .await,
        Reply::Int(1)
    );
    assert_eq!(
        command(&mut subscriber, &[b"PING"]).await,
        Reply::Array(Some(vec![
            Reply::bulk("message"),
            Reply::bulk("lua-events"),
            Reply::bulk("from-lua")
        ]))
    );
    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scripting_acl_checks_nested_commands() {
    let _test_guard = SCRIPT_TEST_LOCK.lock().await;
    let server = start().await;
    let mut admin = connect(server.addr).await;
    assert_eq!(
        command(
            &mut admin,
            &[
                b"ACL",
                b"SETUSER",
                b"lua-reader",
                b"on",
                b">secret",
                b"-@all",
                b"+@scripting",
                b"+get",
                b"~lua:*",
            ],
        )
        .await,
        Reply::Simple("OK".into())
    );

    let mut reader = connect(server.addr).await;
    assert_eq!(
        command(&mut reader, &[b"AUTH", b"lua-reader", b"secret"]).await,
        Reply::Simple("OK".into())
    );
    assert!(
        matches!(
            command(
                &mut reader,
                &[
                    b"EVAL",
                    b"return redis.call('set',KEYS[1],'x')",
                    b"1",
                    b"lua:key",
                ],
            )
            .await,
            Reply::Error(error) if error.contains("NOPERM") && error.contains("'set'")
        ),
        "nested SET should be denied by the script user's ACL"
    );
    assert_eq!(
        command(
            &mut reader,
            &[
                b"EVAL",
                b"return redis.call('get',KEYS[1])",
                b"1",
                b"lua:key"
            ],
        )
        .await,
        Reply::Bulk(None)
    );

    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn script_kill_cancels_busy_readonly_script_after_time_limit() {
    let _test_guard = SCRIPT_TEST_LOCK.lock().await;
    let server = start_with_limits(Duration::from_millis(20), 64 << 20).await;
    let locked_key = Bytes::from_static(b"lua:kill:locked");
    let locked_shard = server.shared.store.shard_of(&locked_key);
    let free_key = (0..10_000)
        .map(|index| format!("lua:kill:free:{index}"))
        .find(|key| server.shared.store.shard_of(key.as_bytes()) != locked_shard)
        .expect("find a key on an unlocked shard");
    let eval_addr = server.addr;
    let eval = tokio::spawn(async move {
        let mut stream = connect(eval_addr).await;
        command(
            &mut stream,
            &[b"EVAL", b"while true do end", b"1", locked_key.as_ref()],
        )
        .await
    });

    let mut control = connect(server.addr).await;
    let mut unrelated = connect(server.addr).await;
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(1),
            command(&mut unrelated, &[b"SET", free_key.as_bytes(), b"available"]),
        )
        .await
        .unwrap(),
        Reply::Simple("OK".into())
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match command(&mut control, &[b"SCRIPT", b"KILL"]).await {
                Reply::Simple(value) if value == "OK" => break,
                Reply::Error(error) if error.starts_with("NOTBUSY") => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                reply => panic!("unexpected SCRIPT KILL reply: {reply:?}"),
            }
        }
    })
    .await
    .expect("SCRIPT KILL did not become available");
    let reply = tokio::time::timeout(Duration::from_secs(5), eval)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        reply,
        Reply::Error(error) if error.contains("Script killed by user with SCRIPT KILL")
    ));

    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn script_kill_is_unkillable_after_a_write() {
    let _test_guard = SCRIPT_TEST_LOCK.lock().await;
    let server = start_with_limits(Duration::from_millis(500), 64 << 20).await;
    let mut control = connect(server.addr).await;
    let eval_addr = server.addr;
    let (eval_done_tx, mut eval_done_rx) = oneshot::channel();
    let kill = tokio::spawn(async move {
        let started = Instant::now();
        let mut replies = Vec::new();
        let result = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                tokio::select! {
                    reply = command(&mut control, &[b"SCRIPT", b"KILL"]) => {
                        let text = match &reply {
                            Reply::Error(error) | Reply::Simple(error) => error.clone(),
                            other => format!("{other:?}"),
                        };
                        replies.push((started.elapsed().as_millis(), text.clone()));
                        match reply {
                            Reply::Error(error) if error.starts_with("UNKILLABLE") => break,
                            Reply::Error(error) if error.starts_with("NOTBUSY") => {
                                tokio::time::sleep(Duration::from_millis(10)).await
                            }
                            reply => panic!("unexpected SCRIPT KILL reply after write: {reply:?}"),
                        }
                    }
                    _ = &mut eval_done_rx => {
                        panic!("EVAL completed before SCRIPT KILL observed UNKILLABLE; replies={replies:?}")
                    }
                }
            }
        })
        .await;
        assert!(
            result.is_ok(),
            "SCRIPT KILL did not observe the script write; replies={replies:?}"
        );
        assert!(
            replies
                .last()
                .is_some_and(|(_, reply)| reply.starts_with("UNKILLABLE"))
                && replies[..replies.len() - 1]
                    .iter()
                    .all(|(_, reply)| reply.starts_with("NOTBUSY")),
            "unexpected SCRIPT KILL reply sequence: {replies:?}"
        );
    });
    let eval = tokio::spawn(async move {
        let mut stream = connect(eval_addr).await;
        let reply = command(
            &mut stream,
            &[
                b"EVAL",
                b"redis.call('set',KEYS[1],'done'); local n=0; for i=1,500000000 do n=n+i end; return 1",
                b"1",
                b"lua:kill:written",
            ],
        )
        .await;
        let _ = eval_done_tx.send(());
        reply
    });
    kill.await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(15), eval)
            .await
            .unwrap()
            .unwrap(),
        Reply::Int(1)
    );
    let mut control = connect(server.addr).await;
    assert_eq!(
        command(&mut control, &[b"GET", b"lua:kill:written"]).await,
        Reply::Bulk(Some(Bytes::from_static(b"done")))
    );

    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn script_locked_shard_does_not_stall_other_clients() {
    let _test_guard = SCRIPT_TEST_LOCK.lock().await;
    const LOCKED_CLIENTS: usize = 16;
    let server = start_with_limits(Duration::from_millis(250), 64 << 20).await;
    let locked_key = Bytes::from_static(b"lua:busy:locked");
    let locked_shard = server.shared.store.shard_of(&locked_key);
    let unrelated_key = (0..10_000)
        .map(|index| Bytes::from(format!("lua:busy:unrelated:{index}")))
        .find(|key| server.shared.store.shard_of(key) != locked_shard)
        .expect("find a key on another shard");
    let mut initializer = connect(server.addr).await;
    assert_eq!(
        command(
            &mut initializer,
            &[b"SET", unrelated_key.as_ref(), b"alive"]
        )
        .await,
        Reply::Simple("OK".into())
    );

    let eval_addr = server.addr;
    let script_finished = Arc::new(AtomicBool::new(false));
    let eval_finished = script_finished.clone();
    let locked_key_for_eval = locked_key.clone();
    let eval = tokio::spawn(async move {
        let mut stream = connect(eval_addr).await;
        let reply = command(
            &mut stream,
            &[
                b"EVAL",
                b"redis.call('set',KEYS[1],'busy'); local n=0; for i=1,400000000 do n=n+i end; return 1",
                b"1",
                locked_key_for_eval.as_ref(),
            ],
        )
        .await;
        eval_finished.store(true, Ordering::Relaxed);
        reply
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.shared.store.script_owner_for_key(&locked_key) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("script did not mark its locked shard");

    let mut locked = Vec::with_capacity(LOCKED_CLIENTS);
    for _ in 0..LOCKED_CLIENTS {
        let addr = server.addr;
        let key = locked_key.clone();
        locked.push(tokio::spawn(async move {
            let mut stream = connect(addr).await;
            command(&mut stream, &[b"GET", key.as_ref()]).await
        }));
    }
    let mut multi_stream = connect(server.addr).await;
    assert_eq!(
        command(&mut multi_stream, &[b"MULTI"]).await,
        Reply::Simple("OK".into())
    );
    assert_eq!(
        command(&mut multi_stream, &[b"DBSIZE"]).await,
        Reply::Simple("QUEUED".into())
    );
    let multi_exec = tokio::spawn(async move {
        let reply = command(&mut multi_stream, &[b"EXEC"]).await;
        (reply, multi_stream)
    });
    let global_addr = server.addr;
    let global = tokio::spawn(async move {
        let mut stream = connect(global_addr).await;
        command(&mut stream, &[b"DBSIZE"]).await
    });

    let ping_done = script_finished.clone();
    let ping_addr = server.addr;
    let pings = tokio::spawn(async move {
        let mut stream = connect(ping_addr).await;
        let mut latencies = Vec::new();
        while !ping_done.load(Ordering::Relaxed) {
            let started = Instant::now();
            assert_eq!(
                command(&mut stream, &[b"PING"]).await,
                Reply::Simple("PONG".into())
            );
            latencies.push(started.elapsed());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        latencies
    });
    let unrelated_done = script_finished.clone();
    let unrelated_addr = server.addr;
    let unrelated_key_for_reads = unrelated_key.clone();
    let unrelated_reads = tokio::spawn(async move {
        let mut stream = connect(unrelated_addr).await;
        let mut latencies = Vec::new();
        while !unrelated_done.load(Ordering::Relaxed) {
            let started = Instant::now();
            assert_eq!(
                command(&mut stream, &[b"GET", unrelated_key_for_reads.as_ref()]).await,
                Reply::Bulk(Some(Bytes::from_static(b"alive")))
            );
            latencies.push(started.elapsed());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        latencies
    });

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(8), eval)
            .await
            .expect("script timed out")
            .unwrap(),
        Reply::Int(1)
    );
    assert_eq!(server.shared.store.script_owner_for_key(&locked_key), 0);
    let mut locked_replies = Vec::with_capacity(LOCKED_CLIENTS);
    for client in locked {
        locked_replies.push(client.await);
    }
    assert_eq!(locked_replies.len(), LOCKED_CLIENTS);
    assert!(locked_replies.into_iter().all(|reply| {
        matches!(reply.unwrap(), Reply::Error(error) if error == "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.")
    }));
    assert!(matches!(
        global.await.unwrap(),
        Reply::Error(error) if error == "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE."
    ));
    let (multi_reply, mut multi_stream) = multi_exec.await.unwrap();
    assert!(matches!(
        multi_reply,
        Reply::Error(error) if error == "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE."
    ));
    assert!(matches!(
        command(&mut multi_stream, &[b"DISCARD"]).await,
        Reply::Simple(value) if value == "OK"
    ));

    let mut ping_latencies = pings.await.unwrap();
    let mut unrelated_latencies = unrelated_reads.await.unwrap();
    assert!(ping_latencies.len() > 10, "too few PING samples");
    assert!(!unrelated_latencies.is_empty(), "no unrelated GET samples");
    ping_latencies.sort_unstable();
    unrelated_latencies.sort_unstable();
    let ping_max = *ping_latencies.last().unwrap();
    let unrelated_p99 = unrelated_latencies[(unrelated_latencies.len() * 99).div_ceil(100) - 1];
    assert!(
        ping_max < Duration::from_millis(50),
        "PING max latency was {ping_max:?}"
    );
    assert!(
        unrelated_p99 < Duration::from_millis(50),
        "unrelated GET p99 latency was {unrelated_p99:?}"
    );
    println!(
        "lua_script_responsiveness pings={} ping_max_ms={:.3} unrelated_reads={} unrelated_p99_ms={:.3} locked_clients={} busy={}",
        ping_latencies.len(),
        ping_max.as_secs_f64() * 1000.0,
        unrelated_latencies.len(),
        unrelated_p99.as_secs_f64() * 1000.0,
        LOCKED_CLIENTS,
        LOCKED_CLIENTS
    );

    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scripting_respects_the_per_vm_memory_limit() {
    let _test_guard = SCRIPT_TEST_LOCK.lock().await;
    let server = start_with_limits(Duration::from_secs(5), 1 << 20).await;
    let mut stream = connect(server.addr).await;
    assert!(matches!(
        command(
            &mut stream,
            &[b"EVAL", b"return string.rep('x',2097152)", b"0"],
        )
        .await,
        Reply::Error(_)
    ));

    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn script_transfer_is_atomic_across_shards() {
    let _test_guard = SCRIPT_TEST_LOCK.lock().await;
    const CLIENTS: usize = 32;
    const TRANSFERS_PER_CLIENT: usize = 10_000;
    let server = start().await;
    let first = Bytes::from_static(b"lua:transfer:0");
    let first_shard = server.shared.store.shard_of(&first);
    let second = (1..10_000)
        .map(|index| Bytes::from(format!("lua:transfer:{index}")))
        .find(|key| server.shared.store.shard_of(key) != first_shard)
        .expect("find keys in different shards");
    let mut initializer = connect(server.addr).await;
    assert_eq!(
        command(&mut initializer, &[b"SET", first.as_ref(), b"10000"]).await,
        Reply::Simple("OK".into())
    );
    assert_eq!(
        command(&mut initializer, &[b"SET", second.as_ref(), b"0"]).await,
        Reply::Simple("OK".into())
    );

    let script = b"redis.call('decr',KEYS[1]); redis.call('incr',KEYS[2]); return 1";
    let complete = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicUsize::new(0));
    let reader_done = complete.clone();
    let reader_count = reads.clone();
    let reader_addr = server.addr;
    let read_first = first.clone();
    let read_second = second.clone();
    let reader = tokio::spawn(async move {
        let mut stream = connect(reader_addr).await;
        while !reader_done.load(Ordering::Relaxed) {
            let reply = command(
                &mut stream,
                &[b"MGET", read_first.as_ref(), read_second.as_ref()],
            )
            .await;
            let Reply::Array(Some(values)) = reply else {
                panic!("MGET failed during concurrent script execution");
            };
            let values: Vec<_> = values
                .into_iter()
                .map(|value| match value {
                    Reply::Bulk(Some(value)) => {
                        std::str::from_utf8(&value).unwrap().parse::<i64>().unwrap()
                    }
                    other => panic!("unexpected MGET value: {other:?}"),
                })
                .collect();
            assert_eq!(values.iter().sum::<i64>(), 10_000);
            reader_count.fetch_add(1, Ordering::Relaxed);
        }
    });

    let mut clients = Vec::with_capacity(CLIENTS);
    for _ in 0..CLIENTS {
        let addr = server.addr;
        let first = first.clone();
        let second = second.clone();
        clients.push(tokio::spawn(async move {
            let mut stream = connect(addr).await;
            for _ in 0..TRANSFERS_PER_CLIENT {
                assert_eq!(
                    command(
                        &mut stream,
                        &[b"EVAL", script, b"2", first.as_ref(), second.as_ref()]
                    )
                    .await,
                    Reply::Int(1)
                );
            }
        }));
    }
    for client in clients {
        client.await.unwrap();
    }
    complete.store(true, Ordering::Relaxed);
    reader.await.unwrap();
    println!(
        "lua_atomicity clients={CLIENTS} transfers={} reads={} violations=0",
        CLIENTS * TRANSFERS_PER_CLIENT,
        reads.load(Ordering::Relaxed)
    );
    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}
