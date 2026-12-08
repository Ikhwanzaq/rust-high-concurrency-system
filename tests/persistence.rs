//! Crash and restart tests against the real `kvd` binary: the process is
//! killed with SIGKILL (no destructors, no final flush) and started again on
//! the same data directory.
//!
//! SIGKILL does not drop the page cache, so these prove "acknowledged means
//! written and recoverable", including across interrupted rewrites. That the
//! write was also fsynced before the acknowledgement is asserted in
//! `persist::tests::always_commits_only_after_fsync`; power loss itself is not
//! simulated.

mod common;

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use common::{Client, Kvd};
use rhcs::resp::Reply;

fn files(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    v.sort();
    v
}

/// What one writer knows when the server dies.
#[derive(Default, Clone, Copy)]
struct Seen {
    /// Highest `INCR` result acknowledged.
    acked: i64,
    /// `INCR`s sent, acknowledged or not.
    sent: i64,
}

/// Each writer owns `ctr:<id>`, `a:<id>` and `b:<id>` and pipelines
/// `INCR ctr`, `MSET a n b n`, `SET last:<id> n PX ..` until the server dies.
fn writer(port: u16, id: usize, seen: Seen) -> Seen {
    let mut s = seen;
    let Ok(mut c) = Client::connect(port) else {
        return s;
    };
    let (ctr, a, b, last) = (
        format!("ctr:{id}"),
        format!("a:{id}"),
        format!("b:{id}"),
        format!("last:{id}"),
    );
    loop {
        let depth = 1 + (s.sent as usize % 5);
        let mut cmds: Vec<Vec<String>> = Vec::new();
        for i in 1..=depth as i64 {
            let n = (s.sent + i).to_string();
            cmds.push(vec!["INCR".into(), ctr.clone()]);
            cmds.push(vec![
                "MSET".into(),
                a.clone(),
                n.clone(),
                b.clone(),
                n.clone(),
            ]);
            cmds.push(vec![
                "SET".into(),
                last.clone(),
                n,
                "PX".into(),
                "600000".into(),
            ]);
        }
        let refs: Vec<Vec<&str>> = cmds
            .iter()
            .map(|c| c.iter().map(String::as_str).collect())
            .collect();
        let refs: Vec<&[&str]> = refs.iter().map(Vec::as_slice).collect();
        s.sent += depth as i64;
        if c.send(&refs).is_err() {
            return s;
        }
        for _ in 0..depth {
            match c.read() {
                Some(Reply::Int(n)) => s.acked = n,
                None => return s,
                r => panic!("INCR: {r:?}"),
            }
            for _ in 0..2 {
                match c.read() {
                    Some(r) => assert_eq!(r, Reply::ok()),
                    None => return s,
                }
            }
        }
    }
}

/// Runs writers against `srv`, kills it with SIGKILL after `run_for`, and
/// returns what each writer saw.
fn load_then_kill9(srv: Kvd, seen: Vec<Seen>, run_for: Duration, rewrite: bool) -> Vec<Seen> {
    let port = srv.port;
    let stop = Arc::new(AtomicBool::new(false));
    let saver = rewrite.then(|| {
        let stop = stop.clone();
        thread::spawn(move || {
            let Ok(mut c) = Client::connect(port) else {
                return;
            };
            while !stop.load(Relaxed) {
                if c.send(&[&["BGREWRITEAOF"]]).is_err() || c.read().is_none() {
                    return;
                }
                thread::sleep(Duration::from_millis(3));
            }
        })
    });
    let writers: Vec<_> = seen
        .into_iter()
        .enumerate()
        .map(|(id, s)| thread::spawn(move || writer(port, id, s)))
        .collect();
    thread::sleep(run_for);
    srv.kill9();
    stop.store(true, Relaxed);
    if let Some(s) = saver {
        s.join().unwrap();
    }
    writers.into_iter().map(|w| w.join().unwrap()).collect()
}

fn check(c: &mut Client, seen: &mut [Seen], round: usize) {
    for (id, s) in seen.iter_mut().enumerate() {
        let n = c.get_int(&format!("ctr:{id}"));
        assert!(
            n >= s.acked,
            "round {round}: writer {id} had INCR={} acknowledged, found {n} after the crash",
            s.acked
        );
        assert!(
            n <= s.sent,
            "round {round}: writer {id} sent {} INCRs, found {n}",
            s.sent
        );
        let (a, b) = (c.get_int(&format!("a:{id}")), c.get_int(&format!("b:{id}")));
        assert_eq!(
            a, b,
            "round {round}: MSET of writer {id} was torn by the crash"
        );
        assert!(a >= s.acked && a <= s.sent, "round {round}: MSET lost");
        let last = c.get_int(&format!("last:{id}"));
        assert!(
            last >= s.acked && last <= s.sent,
            "round {round}: SET PX lost"
        );
        if last > 0 {
            match c.cmd(&["PTTL", &format!("last:{id}")]) {
                Reply::Int(ms) => assert!((1..=600_000).contains(&ms), "PTTL {ms}"),
                r => panic!("PTTL: {r:?}"),
            }
        }
        // The next round continues from what is really there.
        *s = Seen { acked: n, sent: n };
    }
}

fn crash_rounds(rounds: usize, rewrite: bool, extra: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let mut seen = vec![Seen::default(); 8];
    for round in 0..rounds {
        let srv = Kvd::start(dir.path(), extra);
        check(&mut srv.client(), &mut seen, round);
        let run_for = Duration::from_millis(150 + 70 * round as u64);
        seen = load_then_kill9(srv, seen, run_for, rewrite);
        assert!(
            seen.iter().map(|s| s.acked).sum::<i64>() > 0,
            "round {round}: no write was acknowledged, the test proved nothing"
        );
    }
    let srv = Kvd::start(dir.path(), extra);
    check(&mut srv.client(), &mut seen, rounds);
    assert!(seen.iter().map(|s| s.acked).sum::<i64>() > 100);
    srv.stop();
}

#[test]
fn kill9_keeps_every_acknowledged_write() {
    crash_rounds(6, false, &["--appendfsync", "always"]);
}

#[test]
fn kill9_during_rewrites_keeps_every_acknowledged_write() {
    crash_rounds(8, true, &["--appendfsync", "always"]);
}

#[test]
fn graceful_restart_keeps_everything_under_everysec() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Kvd::start(dir.path(), &[]);
    let mut c = srv.client();
    for i in 0..2000 {
        c.send(&[&["SET", &format!("k{i}"), &i.to_string()]])
            .unwrap();
    }
    for _ in 0..2000 {
        assert_eq!(c.read(), Some(Reply::ok()));
    }
    assert_eq!(c.cmd(&["SET", "ttl", "v", "EX", "1000"]), Reply::ok());
    assert_eq!(c.cmd(&["SET", "short", "v", "PX", "300"]), Reply::ok());
    assert_eq!(c.cmd(&["INCRBY", "n", "41"]), Reply::Int(41));
    assert_eq!(c.cmd(&["DEL", "k0", "k1"]), Reply::Int(2));
    assert_eq!(c.info("aof_enabled"), "1");
    assert_eq!(c.info("appendfsync"), "everysec");
    // No waiting for the every-second fsync: shutdown must flush.
    srv.stop();
    thread::sleep(Duration::from_millis(350));

    let srv = Kvd::start(dir.path(), &[]);
    let mut c = srv.client();
    assert_eq!(c.info("kv_recovery_aof_records"), "2004");
    assert_eq!(c.cmd(&["GET", "short"]), Reply::Bulk(None));
    assert_eq!(c.cmd(&["DBSIZE"]), Reply::Int(2000));
    assert_eq!(c.cmd(&["GET", "k1999"]), Reply::bulk("1999"));
    assert_eq!(c.cmd(&["EXISTS", "k0", "k1"]), Reply::Int(0));
    assert_eq!(c.cmd(&["INCR", "n"]), Reply::Int(42));
    match c.cmd(&["TTL", "ttl"]) {
        Reply::Int(s) => assert!((990..=1000).contains(&s), "TTL {s}"),
        r => panic!("{r:?}"),
    }
    srv.stop();
}

#[test]
fn lua_effects_are_one_journal_transaction_and_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Kvd::start(dir.path(), &["--appendfsync", "always"]);
    let mut c = srv.client();
    assert_eq!(
        c.cmd(&[
            "EVAL",
            "redis.call('set',KEYS[1],ARGV[1]); return redis.call('incr',KEYS[2])",
            "2",
            "lua:aof:value",
            "lua:aof:count",
            "value",
        ]),
        Reply::Int(1)
    );
    srv.stop();

    let aof = std::fs::read(dir.path().join("appendonly.1.aof")).unwrap();
    assert_eq!(
        aof.windows(b"__TXN".len())
            .filter(|window| *window == b"__TXN")
            .count(),
        1
    );
    assert!(!aof.windows(b"EVAL".len()).any(|window| window == b"EVAL"));

    let srv = Kvd::start(dir.path(), &[]);
    let mut c = srv.client();
    assert_eq!(c.cmd(&["GET", "lua:aof:value"]), Reply::bulk("value"));
    assert_eq!(c.cmd(&["GET", "lua:aof:count"]), Reply::bulk("1"));
    srv.stop();
}

#[test]
fn bgsave_compacts_the_log_and_restart_reads_the_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Kvd::start(dir.path(), &[]);
    let mut c = srv.client();
    assert_eq!(c.cmd(&["LASTSAVE"]), Reply::Int(0));
    for i in 0..5000 {
        c.send(&[&["SET", &format!("k{}", i % 50), "0123456789abcdef"]])
            .unwrap();
    }
    for _ in 0..5000 {
        assert_eq!(c.read(), Some(Reply::ok()));
    }
    assert_eq!(files(dir.path()), ["appendonly.1.aof"]);
    assert!(matches!(c.cmd(&["BGSAVE"]), Reply::Simple(_)));
    let t = Instant::now();
    while c.cmd(&["LASTSAVE"]) == Reply::Int(0) {
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "BGSAVE never finished"
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(files(dir.path()), ["appendonly.2.aof", "snapshot.2.kvs"]);
    let size = |f: &str| std::fs::metadata(dir.path().join(f)).unwrap().len();
    assert_eq!(size("appendonly.2.aof"), 0);
    assert!(size("snapshot.2.kvs") < 4096);
    assert_eq!(c.cmd(&["SET", "tail", "1"]), Reply::ok());
    srv.kill9();

    let srv = Kvd::start(dir.path(), &[]);
    let mut c = srv.client();
    assert_eq!(c.cmd(&["DBSIZE"]), Reply::Int(51));
    assert_eq!(c.info("kv_recovery_snapshot_keys"), "50");
    srv.stop();
}

#[test]
fn automatic_rewrite_bounds_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Kvd::start(dir.path(), &["--aof-rewrite-min-size", "65536"]);
    let mut c = srv.client();
    let t = Instant::now();
    // 100 keys overwritten for ever: without rewrites the log only grows.
    while c.info("kv_rewrites_total") == "0" {
        assert!(
            t.elapsed() < Duration::from_secs(20),
            "no automatic rewrite"
        );
        for i in 0..2000 {
            c.send(&[&["SET", &format!("k{}", i % 100), "0123456789abcdef"]])
                .unwrap();
        }
        for _ in 0..2000 {
            assert_eq!(c.read(), Some(Reply::ok()));
        }
    }
    assert!(!files(dir.path()).contains(&"appendonly.1.aof".to_string()));
    srv.stop();
}

#[test]
fn snapshot_only_mode_survives_a_graceful_restart() {
    let dir = tempfile::tempdir().unwrap();
    let flags = ["--appendonly", "no", "--snapshot-interval", "0"];
    let srv = Kvd::start(dir.path(), &flags);
    let mut c = srv.client();
    assert_eq!(c.cmd(&["MSET", "a", "1", "b", "2"]), Reply::ok());
    assert_eq!(c.info("aof_enabled"), "0");
    srv.stop();
    assert_eq!(files(dir.path()), ["snapshot.2.kvs"]);
    let srv = Kvd::start(dir.path(), &flags);
    assert_eq!(srv.client().cmd(&["DBSIZE"]), Reply::Int(2));
    srv.stop();
}

#[test]
fn refuses_to_start_on_a_corrupt_log() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Kvd::start(dir.path(), &[]);
    assert_eq!(srv.client().cmd(&["SET", "a", "1"]), Reply::ok());
    srv.stop();
    let aof = dir.path().join("appendonly.1.aof");
    let mut bytes = std::fs::read(&aof).unwrap();
    bytes[0] = b'!';
    bytes.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
    std::fs::write(&aof, &bytes).unwrap();

    let status = Kvd::spawn(Some(dir.path()), &[])
        .err()
        .expect("started on a corrupt log");
    assert!(!status.success());
    // Nothing was repaired or deleted behind the operator's back.
    assert_eq!(std::fs::read(&aof).unwrap(), bytes);
}

#[test]
fn memory_only_server_rejects_bgsave() {
    let srv = Kvd::spawn(None, &[]).unwrap();
    assert!(matches!(srv.client().cmd(&["BGSAVE"]), Reply::Error(_)));
    assert_eq!(srv.client().cmd(&["LASTSAVE"]), Reply::Int(0));
    srv.stop();
}

#[test]
fn eviction_effects_survive_aof_restart() {
    let dir = tempfile::tempdir().unwrap();
    let flags = [
        "--maxmemory",
        "64kb",
        "--maxmemory-policy",
        "allkeys-lru",
        "--appendonly",
        "yes",
        "--appendfsync",
        "always",
    ];
    let srv = Kvd::start(dir.path(), &flags);
    let mut c = srv.client();
    let value = "v".repeat(1024);
    let commands: Vec<_> = (0..1024)
        .map(|i| vec!["SET".to_string(), format!("k{i}"), value.clone()])
        .collect();
    let refs: Vec<Vec<&str>> = commands
        .iter()
        .map(|command| command.iter().map(String::as_str).collect())
        .collect();
    let refs: Vec<&[&str]> = refs.iter().map(Vec::as_slice).collect();
    c.send(&refs).unwrap();
    for _ in 0..commands.len() {
        assert_eq!(c.read(), Some(Reply::ok()));
    }
    let digest = match c.cmd(&["DEBUG", "DIGEST"]) {
        Reply::Simple(digest) => digest,
        reply => panic!("DEBUG DIGEST: {reply:?}"),
    };
    assert!(c.info("evicted_keys").parse::<u64>().unwrap() > 0);
    let used_before = c.info("used_memory").parse::<usize>().unwrap();
    let maxmemory = c.info("maxmemory").parse::<usize>().unwrap();
    assert!(used_before <= maxmemory + 1024 + 64);
    drop(c);
    srv.kill9();

    let srv = Kvd::start(dir.path(), &flags);
    let mut c = srv.client();
    assert_eq!(
        c.cmd(&["DEBUG", "DIGEST"]),
        Reply::Simple(digest),
        "recovered keyspace differs after eviction DEL replay"
    );
    let used_after = c.info("used_memory").parse::<usize>().unwrap();
    assert_eq!(used_after, used_before);
    assert!(used_after <= maxmemory + 1024 + 64);
    srv.stop();
}

#[test]
fn hash_aof_restart_preserves_digest() {
    let dir = tempfile::tempdir().unwrap();
    let flags = ["--appendfsync", "always"];
    let server = Kvd::start(dir.path(), &flags);
    let mut client = server.client();
    assert_eq!(
        client.cmd(&["HSET", "hash", "count", "1", "float", "10.5"]),
        Reply::Int(2)
    );
    assert_eq!(
        client.cmd(&["HINCRBY", "hash", "count", "4"]),
        Reply::Int(5)
    );
    assert_eq!(
        client.cmd(&["HINCRBYFLOAT", "hash", "float", "0.1"]),
        Reply::bulk("10.6")
    );
    assert_eq!(client.cmd(&["PEXPIRE", "hash", "600000"]), Reply::Int(1));
    let expected = client.cmd(&["DEBUG", "DIGEST"]);
    drop(client);
    server.kill9();

    let restarted = Kvd::start(dir.path(), &flags);
    let mut client = restarted.client();
    assert_eq!(client.cmd(&["DEBUG", "DIGEST"]), expected);
    assert_eq!(client.cmd(&["HGET", "hash", "count"]), Reply::bulk("5"));
    assert_eq!(client.cmd(&["HLEN", "hash"]), Reply::Int(2));
    restarted.stop();
}

#[test]
fn set_aof_restart_replays_random_removal_and_transactional_moves() {
    let dir = tempfile::tempdir().unwrap();
    let flags = ["--appendfsync", "always"];
    let server = Kvd::start(dir.path(), &flags);
    let mut client = server.client();
    assert_eq!(
        client.cmd(&["SADD", "set:pop", "one", "two"]),
        Reply::Int(2)
    );
    assert!(matches!(
        client.cmd(&["SPOP", "set:pop"]),
        Reply::Bulk(Some(_))
    ));
    assert_eq!(client.cmd(&["SADD", "set:source", "member"]), Reply::Int(1));
    assert_eq!(
        client.cmd(&["SMOVE", "set:source", "set:destination", "member"]),
        Reply::Int(1)
    );
    assert_eq!(client.cmd(&["SADD", "set:left", "overlap"]), Reply::Int(1));
    assert_eq!(client.cmd(&["SADD", "set:right", "overlap"]), Reply::Int(1));
    assert_eq!(
        client.cmd(&["SINTERSTORE", "set:intersection", "set:left", "set:right"]),
        Reply::Int(1)
    );
    assert_eq!(
        client.cmd(&["PEXPIRE", "set:intersection", "600000"]),
        Reply::Int(1)
    );
    let expected = client.cmd(&["DEBUG", "DIGEST"]);
    drop(client);
    server.kill9();

    let aof = std::fs::read(dir.path().join("appendonly.1.aof")).unwrap();
    assert!(!aof.windows(b"SPOP".len()).any(|window| window == b"SPOP"));
    assert!(aof.windows(b"SREM".len()).any(|window| window == b"SREM"));
    assert!(aof.windows(b"__TXN".len()).any(|window| window == b"__TXN"));

    let restarted = Kvd::start(dir.path(), &flags);
    let mut client = restarted.client();
    assert_eq!(client.cmd(&["DEBUG", "DIGEST"]), expected);
    assert_eq!(client.cmd(&["SCARD", "set:pop"]), Reply::Int(1));
    assert_eq!(
        client.cmd(&["SMISMEMBER", "set:source", "member"]),
        Reply::Array(Some(vec![Reply::Int(0)]))
    );
    assert_eq!(
        client.cmd(&["SMISMEMBER", "set:destination", "member"]),
        Reply::Array(Some(vec![Reply::Int(1)]))
    );
    assert_eq!(
        client.cmd(&["SMEMBERS", "set:intersection"]),
        Reply::Array(Some(vec![Reply::bulk("overlap")]))
    );
    assert!(matches!(
        client.cmd(&["PTTL", "set:intersection"]),
        Reply::Int(ms) if ms > 0
    ));
    restarted.stop();
}

#[test]
fn sorted_set_aof_restart_preserves_digest() {
    let dir = tempfile::tempdir().unwrap();
    let flags = ["--appendfsync", "always"];
    let server = Kvd::start(dir.path(), &flags);
    let mut client = server.client();
    assert_eq!(
        client.cmd(&["ZADD", "scores", "0.1", "a", "1e20", "b"]),
        Reply::Int(2)
    );
    assert_eq!(
        client.cmd(&["ZINCRBY", "scores", "0.2", "a"]),
        Reply::bulk("0.30000000000000004")
    );
    assert_eq!(client.cmd(&["PEXPIRE", "scores", "600000"]), Reply::Int(1));
    let expected = client.cmd(&["DEBUG", "DIGEST"]);
    drop(client);
    server.kill9();

    let restarted = Kvd::start(dir.path(), &flags);
    let mut client = restarted.client();
    assert_eq!(client.cmd(&["DEBUG", "DIGEST"]), expected);
    assert_eq!(client.cmd(&["ZCARD", "scores"]), Reply::Int(2));
    assert_eq!(
        client.cmd(&["ZSCORE", "scores", "a"]),
        Reply::bulk("0.30000000000000004")
    );
    restarted.stop();
}

#[test]
fn command_coverage_aof_restart_preserves_effects() {
    let dir = tempfile::tempdir().unwrap();
    let flags = ["--appendfsync", "always"];
    let server = Kvd::start(dir.path(), &flags);
    let mut client = server.client();
    assert_eq!(
        client.cmd(&["RPUSH", "coverage:list", "a", "c"]),
        Reply::Int(2)
    );
    assert_eq!(
        client.cmd(&["LINSERT", "coverage:list", "BEFORE", "c", "b"]),
        Reply::Int(3)
    );
    assert_eq!(
        client.cmd(&["LMPOP", "1", "coverage:list", "LEFT", "COUNT", "1"]),
        Reply::Array(Some(vec![
            Reply::bulk("coverage:list"),
            Reply::Array(Some(vec![Reply::bulk("a")]))
        ]))
    );
    assert_eq!(
        client.cmd(&["ZADD", "coverage:z1", "1", "a", "2", "b"]),
        Reply::Int(2)
    );
    assert_eq!(
        client.cmd(&["ZADD", "coverage:z2", "3", "c"]),
        Reply::Int(1)
    );
    assert_eq!(
        client.cmd(&[
            "ZUNIONSTORE",
            "coverage:union",
            "2",
            "coverage:z1",
            "coverage:z2"
        ]),
        Reply::Int(3)
    );
    assert_eq!(
        client.cmd(&["PEXPIRE", "coverage:union", "600000"]),
        Reply::Int(1)
    );
    assert_eq!(
        client.cmd(&["RENAME", "coverage:union", "coverage:renamed"]),
        Reply::ok()
    );
    let expected = client.cmd(&["DEBUG", "DIGEST"]);
    drop(client);
    server.kill9();

    let restarted = Kvd::start(dir.path(), &flags);
    let mut client = restarted.client();
    assert_eq!(client.cmd(&["DEBUG", "DIGEST"]), expected);
    assert_eq!(
        client.cmd(&["LRANGE", "coverage:list", "0", "-1"]),
        Reply::Array(Some(vec![Reply::bulk("b"), Reply::bulk("c")]))
    );
    assert_eq!(
        client.cmd(&["ZRANGE", "coverage:renamed", "0", "-1", "WITHSCORES"]),
        Reply::Array(Some(vec![
            Reply::bulk("a"),
            Reply::bulk("1"),
            Reply::bulk("b"),
            Reply::bulk("2"),
            Reply::bulk("c"),
            Reply::bulk("3"),
        ]))
    );
    assert!(matches!(
        client.cmd(&["PTTL", "coverage:renamed"]),
        Reply::Int(ms) if ms > 0
    ));
    assert_eq!(client.cmd(&["EXISTS", "coverage:union"]), Reply::Int(0));
    restarted.stop();
}

#[test]
fn stream_aof_restart_preserves_group_pel_and_last_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let flags = ["--appendfsync", "always"];
    let server = Kvd::start(dir.path(), &flags);
    let mut client = server.client();
    assert_eq!(
        client.cmd(&["XADD", "orders", "1-0", "id", "one"]),
        Reply::bulk("1-0")
    );
    assert_eq!(
        client.cmd(&["XADD", "orders", "2-0", "id", "two"]),
        Reply::bulk("2-0")
    );
    assert_eq!(
        client.cmd(&["XGROUP", "CREATE", "orders", "workers", "0-0"]),
        Reply::ok()
    );
    assert!(matches!(
        client.cmd(&[
            "XREADGROUP",
            "GROUP",
            "workers",
            "consumer",
            "COUNT",
            "2",
            "STREAMS",
            "orders",
            ">"
        ]),
        Reply::Array(Some(_))
    ));
    let expected_digest = client.cmd(&["DEBUG", "DIGEST"]);
    let expected_pending = client.cmd(&["XPENDING", "orders", "workers"]);
    let expected_groups = client.cmd(&["XINFO", "GROUPS", "orders"]);
    drop(client);
    server.kill9();

    let restarted = Kvd::start(dir.path(), &flags);
    let mut client = restarted.client();
    assert_eq!(client.cmd(&["DEBUG", "DIGEST"]), expected_digest);
    assert_eq!(
        client.cmd(&["XPENDING", "orders", "workers"]),
        expected_pending
    );
    assert_eq!(client.cmd(&["XINFO", "GROUPS", "orders"]), expected_groups);
    restarted.stop();
}

#[test]
fn blocking_list_conservation_aof_always_restart_digest() {
    const CLIENTS: usize = 32;
    const ITEMS_PER_CLIENT: usize = 32;
    let dir = tempfile::tempdir().unwrap();
    let flags = ["--appendfsync", "always"];
    let server = Kvd::start(dir.path(), &flags);
    let mut consumers = Vec::new();
    for consumer in 0..CLIENTS {
        let port = server.port;
        consumers.push(thread::spawn(move || {
            let mut client = Client::connect(port).unwrap();
            let mut values = Vec::with_capacity(ITEMS_PER_CLIENT);
            let mut attempt = 0usize;
            while values.len() < ITEMS_PER_CLIENT {
                let timeout = format!("0.00{}", 1 + (consumer * 31 + attempt * 17) % 5);
                attempt += 1;
                match client.cmd(&["BLPOP", "a", "b", "c", "d", &timeout]) {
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
        }));
    }

    let mut producers = Vec::new();
    for producer in 0..CLIENTS {
        let port = server.port;
        producers.push(thread::spawn(move || {
            let mut client = Client::connect(port).unwrap();
            for item in 0..ITEMS_PER_CLIENT {
                let key = ["a", "b", "c", "d"][(producer + item) % 4];
                let value = format!("v{producer}-{item}");
                assert!(matches!(client.cmd(&["RPUSH", key, &value]), Reply::Int(_)));
            }
        }));
    }
    for producer in producers {
        producer.join().unwrap();
    }
    let mut consumed = std::collections::HashSet::with_capacity(CLIENTS * ITEMS_PER_CLIENT);
    for consumer in consumers {
        for value in consumer.join().unwrap() {
            assert!(consumed.insert(value), "value consumed more than once");
        }
    }
    let expected: std::collections::HashSet<_> = (0..CLIENTS)
        .flat_map(|producer| (0..ITEMS_PER_CLIENT).map(move |item| format!("v{producer}-{item}")))
        .collect();
    assert_eq!(consumed, expected);
    assert_eq!(consumed.len(), 1_024);

    let mut client = server.client();
    for key in ["a", "b", "c", "d"] {
        assert_eq!(client.cmd(&["LLEN", key]), Reply::Int(0));
    }
    assert_eq!(
        client.cmd(&["RPUSH", "persist-check", "survives"]),
        Reply::Int(1)
    );
    let expected_digest = client.cmd(&["DEBUG", "DIGEST"]);
    server.stop();

    let restarted = Kvd::start(dir.path(), &flags);
    let mut client = restarted.client();
    assert_eq!(client.cmd(&["DEBUG", "DIGEST"]), expected_digest);
    assert_eq!(
        client.cmd(&["LRANGE", "persist-check", "0", "-1"]),
        Reply::Array(Some(vec![Reply::bulk("survives")]))
    );
    restarted.stop();
}
