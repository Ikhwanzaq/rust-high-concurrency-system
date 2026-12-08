//! Transaction process tests over real TCP connections.

mod common;

use std::fs;
use std::thread;
use std::time::{Duration, Instant};

use common::{Client, Kvd};
use rhcs::resp::Reply;

fn until(what: &str, mut ready: impl FnMut() -> bool) {
    let start = Instant::now();
    while !ready() {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "timed out: {what}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn value(client: &mut Client, key: &str) -> i64 {
    match client.cmd(&["GET", key]) {
        Reply::Bulk(Some(bytes)) => std::str::from_utf8(&bytes).unwrap().parse().unwrap(),
        reply => panic!("GET {key}: {reply:?}"),
    }
}

fn digest(client: &mut Client) -> String {
    match client.cmd(&["DEBUG", "DIGEST"]) {
        Reply::Simple(value) => value,
        reply => panic!("DEBUG DIGEST: {reply:?}"),
    }
}

fn transfer(client: &mut Client, from: &str, to: &str, amount: &str) {
    assert_eq!(client.cmd(&["MULTI"]), Reply::ok());
    assert_eq!(
        client.cmd(&["DECRBY", from, amount]),
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        client.cmd(&["INCRBY", to, amount]),
        Reply::Simple("QUEUED".into())
    );
    assert!(matches!(
        client.cmd(&["EXEC"]),
        Reply::Array(Some(values))
            if values.len() == 2
                && matches!(values[0], Reply::Int(_))
                && matches!(values[1], Reply::Int(_))
    ));
}

#[test]
fn concurrent_watch_incr_clients_reach_exact_total() {
    let server = Kvd::spawn(None, &[]).expect("kvd exited at start");
    let clients = 16;
    let per_client = 500;
    let workers: Vec<_> = (0..clients)
        .map(|_| {
            let port = server.port;
            thread::spawn(move || {
                let mut client = Client::connect(port).unwrap();
                let mut completed = 0;
                while completed < per_client {
                    assert_eq!(client.cmd(&["WATCH", "counter"]), Reply::ok());
                    assert_eq!(client.cmd(&["MULTI"]), Reply::ok());
                    assert_eq!(
                        client.cmd(&["INCR", "counter"]),
                        Reply::Simple("QUEUED".into())
                    );
                    match client.cmd(&["EXEC"]) {
                        Reply::Array(Some(values)) if values.len() == 1 => {
                            assert!(matches!(values[0], Reply::Int(_)));
                            completed += 1;
                        }
                        Reply::Array(None) => {}
                        reply => panic!("EXEC: {reply:?}"),
                    }
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap();
    }
    let mut client = server.client();
    assert_eq!(value(&mut client, "counter"), (clients * per_client) as i64);
}

#[test]
fn deleting_last_hash_field_aborts_watched_exec() {
    let dir = tempfile::tempdir().unwrap();
    let server = Kvd::start(dir.path(), &[]);
    let mut watched = server.client();
    let mut writer = server.client();
    assert_eq!(
        writer.cmd(&["HSET", "hash", "field", "value"]),
        Reply::Int(1)
    );
    assert_eq!(watched.cmd(&["WATCH", "hash"]), Reply::ok());
    assert_eq!(watched.cmd(&["MULTI"]), Reply::ok());
    assert_eq!(
        watched.cmd(&["INCR", "counter"]),
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(writer.cmd(&["HDEL", "hash", "field"]), Reply::Int(1));
    assert_eq!(watched.cmd(&["EXEC"]), Reply::Array(None));
    assert_eq!(watched.cmd(&["TYPE", "hash"]), Reply::Simple("none".into()));
    assert_eq!(watched.cmd(&["GET", "counter"]), Reply::Bulk(None));
    server.stop();
}

fn assert_watched_write_aborts(server: &Kvd, key: &str, setup: &[&[&str]], write: &[&str]) {
    let mut writer = server.client();
    for command in setup {
        writer.cmd(command);
    }
    let mut watched = server.client();
    assert_eq!(watched.cmd(&["WATCH", key]), Reply::ok());
    assert_eq!(watched.cmd(&["MULTI"]), Reply::ok());
    assert_eq!(watched.cmd(&["GET", key]), Reply::Simple("QUEUED".into()));
    assert!(
        !matches!(writer.cmd(write), Reply::Error(_)),
        "write failed: {write:?}"
    );
    assert_eq!(watched.cmd(&["EXEC"]), Reply::Array(None), "{write:?}");
}

#[test]
fn string_bitmap_and_hll_writes_invalidate_watched_execs() {
    let server = Kvd::spawn(None, &[]).expect("kvd exited at start");
    for (key, setup, write) in [
        (
            "watch:append",
            &[][..],
            &["APPEND", "watch:append", "x"][..],
        ),
        (
            "watch:range",
            &[][..],
            &["SETRANGE", "watch:range", "2", "x"][..],
        ),
        (
            "watch:getset",
            &[&["SET", "watch:getset", "old"][..]][..],
            &["GETSET", "watch:getset", "new"][..],
        ),
        (
            "watch:getdel",
            &[&["SET", "watch:getdel", "old"][..]][..],
            &["GETDEL", "watch:getdel"][..],
        ),
        (
            "watch:getex",
            &[&["SET", "watch:getex", "old", "EX", "3600"][..]][..],
            &["GETEX", "watch:getex", "PERSIST"][..],
        ),
        ("watch:setnx", &[][..], &["SETNX", "watch:setnx", "x"][..]),
        (
            "watch:setex",
            &[][..],
            &["SETEX", "watch:setex", "60", "x"][..],
        ),
        (
            "watch:psetex",
            &[][..],
            &["PSETEX", "watch:psetex", "60000", "x"][..],
        ),
        (
            "watch:msetnx",
            &[][..],
            &["MSETNX", "watch:msetnx", "x", "watch:msetnx:other", "y"][..],
        ),
        (
            "watch:float",
            &[&["SET", "watch:float", "0"][..]][..],
            &["INCRBYFLOAT", "watch:float", "0.5"][..],
        ),
        (
            "watch:setbit",
            &[][..],
            &["SETBIT", "watch:setbit", "7", "1"][..],
        ),
        (
            "watch:bitfield",
            &[][..],
            &["BITFIELD", "watch:bitfield", "SET", "u8", "0", "5"][..],
        ),
        (
            "watch:bitop",
            &[&["SET", "watch:bitop:source", "x"][..]][..],
            &["BITOP", "OR", "watch:bitop", "watch:bitop:source"][..],
        ),
        ("watch:pfadd", &[][..], &["PFADD", "watch:pfadd", "one"][..]),
        (
            "watch:pfmerge",
            &[&["PFADD", "watch:pfmerge:source", "one"][..]][..],
            &["PFMERGE", "watch:pfmerge", "watch:pfmerge:source"][..],
        ),
        (
            "watch:pfcount-cache",
            &[&["PFADD", "watch:pfcount-cache", "one"][..]][..],
            &["PFCOUNT", "watch:pfcount-cache"][..],
        ),
        (
            "watch:pfdebug",
            &[&["PFADD", "watch:pfdebug", "one"][..]][..],
            &["PFDEBUG", "TODENSE", "watch:pfdebug"][..],
        ),
        (
            "watch:pfdebug:getreg",
            &[&["PFADD", "watch:pfdebug:getreg", "one"][..]][..],
            &["PFDEBUG", "GETREG", "watch:pfdebug:getreg"][..],
        ),
    ] {
        assert_watched_write_aborts(&server, key, setup, write);
    }
    server.stop();
}

#[test]
fn aof_always_restart_preserves_transaction_sum() {
    let dir = tempfile::tempdir().unwrap();
    let server = Kvd::start(dir.path(), &["--appendfsync", "always"]);
    let mut client = server.client();
    assert_eq!(client.cmd(&["SET", "source", "9"]), Reply::ok());
    assert_eq!(client.cmd(&["SET", "dest", "1"]), Reply::ok());
    transfer(&mut client, "source", "dest", "3");
    assert_eq!(client.cmd(&["MULTI"]), Reply::ok());
    assert_eq!(
        client.cmd(&["HSET", "account", "balance", "2"]),
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        client.cmd(&["HINCRBY", "account", "balance", "3"]),
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        client.cmd(&["EXEC"]),
        Reply::Array(Some(vec![Reply::Int(1), Reply::Int(5)]))
    );
    assert_eq!(
        value(&mut client, "source") + value(&mut client, "dest"),
        10
    );
    let expected_digest = digest(&mut client);
    drop(client);
    server.kill9();

    let restarted = Kvd::start(dir.path(), &["--appendfsync", "always"]);
    let mut client = restarted.client();
    assert_eq!(value(&mut client, "source"), 6);
    assert_eq!(value(&mut client, "dest"), 4);
    assert_eq!(
        value(&mut client, "source") + value(&mut client, "dest"),
        10
    );
    assert_eq!(
        client.cmd(&["HGET", "account", "balance"]),
        Reply::bulk("5")
    );
    assert_eq!(digest(&mut client), expected_digest);
}

#[test]
fn torn_transaction_record_is_dropped_as_a_whole() {
    let dir = tempfile::tempdir().unwrap();
    let server = Kvd::start(dir.path(), &["--appendfsync", "always"]);
    let mut client = server.client();
    assert_eq!(client.cmd(&["SET", "source", "10"]), Reply::ok());
    assert_eq!(client.cmd(&["SET", "dest", "0"]), Reply::ok());
    transfer(&mut client, "source", "dest", "4");
    drop(client);
    server.kill9();

    let aof = dir.path().join("appendonly.1.aof");
    let bytes = fs::read(&aof).unwrap();
    let marker = bytes
        .windows(b"__TXN".len())
        .position(|window| window == b"__TXN")
        .expect("transaction record");
    fs::write(&aof, &bytes[..marker + 3]).unwrap();

    let restarted = Kvd::start(dir.path(), &["--appendfsync", "always"]);
    let mut client = restarted.client();
    assert_eq!(value(&mut client, "source"), 10);
    assert_eq!(value(&mut client, "dest"), 0);
}

#[test]
fn replication_applies_transfers_atomically_and_converges_after_wait() {
    let leader = Kvd::spawn(None, &[]).expect("leader");
    let mut leader_client = leader.client();
    assert_eq!(leader_client.cmd(&["SET", "source", "100"]), Reply::ok());
    assert_eq!(leader_client.cmd(&["SET", "dest", "0"]), Reply::ok());

    let replicaof = format!("127.0.0.1:{}", leader.port);
    let follower = Kvd::spawn(None, &["--replicaof", &replicaof]).expect("follower");
    let mut follower_client = follower.client();
    until("replication link", || {
        follower_client.info("master_link_status") == "up"
    });

    let port = leader.port;
    let writer = thread::spawn(move || {
        let mut client = Client::connect(port).unwrap();
        for i in 0..1000 {
            if i % 2 == 0 {
                transfer(&mut client, "source", "dest", "1");
            } else {
                transfer(&mut client, "dest", "source", "1");
            }
        }
    });

    let mut samples = 0;
    while !writer.is_finished() || samples == 0 {
        let reply = follower_client.cmd(&["MGET", "source", "dest"]);
        let Reply::Array(Some(values)) = reply else {
            panic!("MGET: {reply:?}");
        };
        let parse = |value: &Reply| match value {
            Reply::Bulk(Some(bytes)) => std::str::from_utf8(bytes).unwrap().parse::<i64>().unwrap(),
            reply => panic!("MGET value: {reply:?}"),
        };
        assert_eq!(parse(&values[0]) + parse(&values[1]), 100);
        samples += 1;
    }
    writer.join().unwrap();

    assert_eq!(leader_client.cmd(&["WAIT", "1", "10000"]), Reply::Int(1));
    assert_eq!(digest(&mut leader_client), digest(&mut follower_client));
    assert!(samples > 0);
}
