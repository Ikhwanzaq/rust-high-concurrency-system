//! Replication tests against real `kvd` processes: convergence under load
//! (including a follower that joins midway and a link that is cut), full
//! resync after falling out of the backlog, and manual failover after the
//! leader is killed with SIGKILL.
//!
//! "Converged" means equal `DEBUG DIGEST`: the same keys, values and
//! deadlines on every node.

mod common;

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use common::{Client, Kvd};
use rhcs::resp::{encode_command, parse_command, Limits, Reply};

fn node(extra: &[&str]) -> Kvd {
    Kvd::spawn(None, extra).expect("kvd exited at start")
}

fn digest(c: &mut Client) -> String {
    match c.cmd(&["DEBUG", "DIGEST"]) {
        Reply::Simple(s) => s,
        r => panic!("DEBUG DIGEST: {r:?}"),
    }
}

fn until(what: &str, mut ok: impl FnMut() -> bool) {
    let start = Instant::now();
    while !ok() {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "timed out: {what}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn link_up(c: &mut Client) -> bool {
    c.info("master_link_status") == "up"
}

/// Waits until every follower acknowledged everything the leader journalled,
/// then requires identical contents. The leader's digest is taken on both
/// sides of the `WAIT` so that a late expiry cannot slip in between.
fn assert_converged(leader: &mut Client, followers: &mut [Client]) -> String {
    let n = followers.len().to_string();
    for _ in 0..50 {
        let before = digest(leader);
        let acked = leader.cmd(&["WAIT", &n, "10000"]);
        assert_eq!(acked, Reply::Int(followers.len() as i64), "WAIT");
        if digest(leader) != before {
            continue;
        }
        for (i, f) in followers.iter_mut().enumerate() {
            assert_eq!(digest(f), before, "follower {i} differs from the leader");
        }
        return before;
    }
    panic!("leader keeps changing");
}

/// A TCP relay the test can cut, so a follower loses its link without
/// either process restarting.
struct Proxy {
    port: u16,
    blocked: Arc<AtomicBool>,
    socks: Arc<Mutex<Vec<TcpStream>>>,
}

impl Proxy {
    fn to(upstream: u16) -> Proxy {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let blocked = Arc::new(AtomicBool::new(false));
        let socks = Arc::new(Mutex::new(Vec::new()));
        let (b, s) = (blocked.clone(), socks.clone());
        thread::spawn(move || {
            for down in l.incoming().flatten() {
                if b.load(Relaxed) {
                    continue;
                }
                let Ok(up) = TcpStream::connect(("127.0.0.1", upstream)) else {
                    continue;
                };
                for (mut from, mut to) in [
                    (down.try_clone().unwrap(), up.try_clone().unwrap()),
                    (up.try_clone().unwrap(), down.try_clone().unwrap()),
                ] {
                    thread::spawn(move || {
                        let mut buf = [0u8; 16 << 10];
                        while let Ok(n) = from.read(&mut buf) {
                            if n == 0 || to.write_all(&buf[..n]).is_err() {
                                break;
                            }
                        }
                        let _ = to.shutdown(Shutdown::Both);
                    });
                }
                s.lock().unwrap().extend([down, up]);
            }
        });
        Proxy {
            port,
            blocked,
            socks,
        }
    }

    fn cut(&self) {
        self.blocked.store(true, Relaxed);
        for s in self.socks.lock().unwrap().drain(..) {
            let _ = s.shutdown(Shutdown::Both);
        }
    }

    fn heal(&self) {
        self.blocked.store(false, Relaxed);
    }
}

/// Mixed writes over a small keyspace, so keys are overwritten, deleted,
/// expired and flushed while they replicate.
fn load(port: u16, id: u64, stop: Arc<AtomicBool>) -> thread::JoinHandle<u64> {
    thread::spawn(move || {
        let mut c = Client::connect(port).unwrap();
        let mut x = 0x9e37_79b9_7f4a_7c15u64.wrapping_mul(id + 1);
        let mut sent = 0;
        while !stop.load(Relaxed) {
            let mut batch: Vec<Vec<String>> = Vec::new();
            for _ in 0..8 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let k = format!("k{}", x % 300);
                let k2 = format!("k{}", (x >> 12) % 300);
                let v = format!("v{}", x >> 40);
                let ttl = (20 + (x >> 20) % 250).to_string();
                let s = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();
                batch.push(match (x >> 32) % 100 {
                    0..=29 => s(&["SET", &k, &v]),
                    30..=49 => s(&["SET", &k, &v, "PX", &ttl]),
                    50..=59 => s(&["INCR", &format!("n{}", x % 20)]),
                    60..=69 => s(&["MSET", &k, &v, &k2, &v]),
                    70..=79 => s(&["DEL", &k, &k2]),
                    80..=89 => s(&["PEXPIRE", &k, &ttl]),
                    90..=95 => s(&["PERSIST", &k]),
                    96..=98 => s(&["SET", &k, &v, "KEEPTTL"]),
                    _ if x % 50 == 0 => s(&["FLUSHALL"]),
                    _ => s(&["GET", &k]),
                });
            }
            let refs: Vec<Vec<&str>> = batch
                .iter()
                .map(|c| c.iter().map(String::as_str).collect())
                .collect();
            let refs: Vec<&[&str]> = refs.iter().map(Vec::as_slice).collect();
            c.send(&refs).unwrap();
            for _ in 0..refs.len() {
                c.read().expect("leader closed");
            }
            sent += refs.len() as u64;
        }
        sent
    })
}

#[test]
fn followers_converge_under_load_with_a_late_joiner_and_a_cut_link() {
    let leader = node(&[]);
    let proxy = Proxy::to(leader.port);
    let f1 = node(&["--replicaof", &format!("127.0.0.1:{}", proxy.port)]);
    let (mut lc, mut c1) = (leader.client(), f1.client());
    until("f1 link", || link_up(&mut c1));

    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..4).map(|i| load(leader.port, i, stop.clone())).collect();
    thread::sleep(Duration::from_millis(300));

    // Joins while the leader is being written: full resync under load.
    let f2 = node(&["--replicaof", &format!("127.0.0.1:{}", leader.port)]);
    let mut c2 = f2.client();
    thread::sleep(Duration::from_millis(300));

    // f1 loses its link, misses writes, and continues from the backlog.
    proxy.cut();
    until("f1 notices", || !link_up(&mut c1));
    thread::sleep(Duration::from_millis(300));
    proxy.heal();
    until("f1 back", || link_up(&mut c1));
    thread::sleep(Duration::from_millis(300));

    stop.store(true, Relaxed);
    let sent: u64 = writers.into_iter().map(|w| w.join().unwrap()).sum();
    assert!(sent > 5_000, "only {sent} commands were sent");
    // Let the remaining TTLs run out: expiry replicates as the leader's DEL.
    thread::sleep(Duration::from_millis(600));
    until("f2 link", || link_up(&mut c2));
    assert_converged(&mut lc, &mut [c1, c2]);
    assert_eq!(lc.info("sync_full"), "2", "f1 and f2 each copied once");
    assert_eq!(
        lc.info("sync_partial_ok"),
        "1",
        "f1 continued after the cut"
    );
    assert_eq!(lc.info("connected_slaves"), "2");
}

#[test]
fn scripts_replicate_effects_and_reject_writes_on_followers() {
    let leader = node(&[]);
    let replicaof = format!("127.0.0.1:{}", leader.port);
    let follower = node(&["--replicaof", &replicaof]);
    let (mut lc, mut fc) = (leader.client(), follower.client());
    until("follower link", || link_up(&mut fc));

    assert_eq!(
        lc.cmd(&[
            "EVAL",
            "redis.call('set',KEYS[1],ARGV[1]); return redis.call('incr',KEYS[2])",
            "2",
            "lua:replica:value",
            "lua:replica:count",
            "value",
        ]),
        Reply::Int(1)
    );
    assert_eq!(lc.cmd(&["WAIT", "1", "5000"]), Reply::Int(1));
    assert_eq!(fc.cmd(&["GET", "lua:replica:value"]), Reply::bulk("value"));
    assert_eq!(fc.cmd(&["GET", "lua:replica:count"]), Reply::bulk("1"));
    assert_eq!(
        fc.cmd(&[
            "EVAL_RO",
            "return redis.call('get',KEYS[1])",
            "1",
            "lua:replica:value",
        ]),
        Reply::bulk("value")
    );
    assert!(matches!(
        fc.cmd(&[
            "EVAL",
            "return redis.call('set',KEYS[1],'forbidden')",
            "1",
            "lua:replica:value",
        ]),
        Reply::Error(error) if error.contains("READONLY")
    ));
    assert_eq!(fc.cmd(&["GET", "lua:replica:value"]), Reply::bulk("value"));
    assert_converged(&mut lc, std::slice::from_mut(&mut fc));
    leader.stop();
    follower.stop();
}

#[test]
fn leader_evictions_replicate_without_follower_eviction() {
    let leader = node(&["--maxmemory", "64kb", "--maxmemory-policy", "allkeys-lru"]);
    let replicaof = format!("127.0.0.1:{}", leader.port);
    let follower = node(&["--replicaof", &replicaof]);
    let (mut lc, mut fc) = (leader.client(), follower.client());
    until("follower link", || link_up(&mut fc));

    let value = "v".repeat(1024);
    let commands: Vec<_> = (0..1024)
        .map(|i| vec!["SET".to_string(), format!("k{i}"), value.clone()])
        .collect();
    let refs: Vec<Vec<&str>> = commands
        .iter()
        .map(|command| command.iter().map(String::as_str).collect())
        .collect();
    let refs: Vec<&[&str]> = refs.iter().map(Vec::as_slice).collect();
    lc.send(&refs).unwrap();
    for _ in 0..commands.len() {
        assert_eq!(lc.read(), Some(Reply::ok()));
    }
    assert!(lc.info("evicted_keys").parse::<u64>().unwrap() > 0);
    let converged = assert_converged(&mut lc, std::slice::from_mut(&mut fc));
    assert_eq!(digest(&mut fc), converged);
    assert_eq!(fc.info("evicted_keys"), "0");
}

#[test]
fn falling_out_of_the_backlog_forces_a_full_resync() {
    let leader = node(&["--repl-backlog-size", "4096"]);
    let proxy = Proxy::to(leader.port);
    let f = node(&["--replicaof", &format!("127.0.0.1:{}", proxy.port)]);
    let (mut lc, mut fc) = (leader.client(), f.client());
    lc.cmd(&["SET", "before", "1"]);
    until("link", || link_up(&mut fc));

    proxy.cut();
    until("cut noticed", || !link_up(&mut fc));
    for i in 0..500 {
        lc.cmd(&["SET", &format!("key{i}"), "a value that fills the backlog"]);
    }
    lc.cmd(&["DEL", "before"]);
    assert_eq!(
        lc.cmd(&["WAIT", "1", "100"]),
        Reply::Int(0),
        "nobody to ack"
    );
    proxy.heal();
    until("link again", || link_up(&mut fc));
    assert_converged(&mut lc, std::slice::from_mut(&mut fc));
    assert_eq!(fc.cmd(&["DBSIZE"]), Reply::Int(500));
    assert_eq!(lc.info("sync_full"), "2");
    assert_eq!(lc.info("sync_partial_ok"), "0");
}

#[test]
fn failover_keeps_every_write_a_follower_acknowledged() {
    let (ldir, fdir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let leader = Kvd::start(ldir.path(), &["--appendfsync", "always"]);
    let replicaof = format!("127.0.0.1:{}", leader.port);
    let follower = Kvd::start(fdir.path(), &["--replicaof", &replicaof]);
    let mut fc = follower.client();
    until("link", || link_up(&mut fc));
    assert!(
        matches!(fc.cmd(&["SET", "x", "1"]), Reply::Error(e) if e.starts_with("READONLY")),
        "a follower must refuse writes"
    );

    // Each writer counts up and records the highest value for which
    // `WAIT 1` confirmed the follower had it.
    let writers: Vec<_> = (0..4)
        .map(|id| {
            let port = leader.port;
            thread::spawn(move || {
                let mut c = Client::connect(port).unwrap();
                let key = format!("c{id}");
                let mut acked = 0;
                loop {
                    if c.send(&[&["INCR", &key], &["WAIT", "1", "5000"]]).is_err() {
                        return acked;
                    }
                    match (c.read(), c.read()) {
                        (Some(Reply::Int(v)), Some(Reply::Int(n))) if n >= 1 => acked = v,
                        _ => return acked,
                    }
                }
            })
        })
        .collect();
    thread::sleep(Duration::from_millis(700));
    leader.kill9();
    let acked: Vec<i64> = writers.into_iter().map(|w| w.join().unwrap()).collect();
    assert!(acked.iter().all(|&a| a > 20), "too little load: {acked:?}");

    // Manual failover: promote the follower.
    assert_eq!(fc.cmd(&["REPLICAOF", "NO", "ONE"]), Reply::ok());
    assert_eq!(fc.info("role"), "master");
    for (id, &acked) in acked.iter().enumerate() {
        let have = fc.get_int(&format!("c{id}"));
        // At most the one INCR whose WAIT never returned is beyond `acked`.
        assert!(
            (acked..=acked + 1).contains(&have),
            "c{id}: follower acknowledged {acked}, promoted node has {have}"
        );
    }
    assert_eq!(fc.cmd(&["SET", "promoted", "yes"]), Reply::ok());

    // The old leader comes back from its own log, possibly with writes the
    // follower never saw, and must end up identical to the new leader.
    let replicaof = format!("127.0.0.1:{}", follower.port);
    let old = Kvd::start(ldir.path(), &["--replicaof", &replicaof]);
    let mut oc = old.client();
    until("old leader follows", || link_up(&mut oc));
    assert_converged(&mut fc, std::slice::from_mut(&mut oc));
    assert_eq!(oc.info("role"), "slave");

    // A follower that is killed and restarted catches up again, and what it
    // recovers from its own log does not survive the resync.
    drop(oc);
    old.kill9();
    fc.cmd(&["DEL", "promoted"]);
    fc.cmd(&["SET", "while-down", "1", "PX", "600000"]);
    let old = Kvd::start(ldir.path(), &["--replicaof", &replicaof]);
    let mut oc = old.client();
    until("restarted follower", || link_up(&mut oc));
    let d = assert_converged(&mut fc, std::slice::from_mut(&mut oc));
    assert_eq!(oc.cmd(&["EXISTS", "promoted", "while-down"]), Reply::Int(1));

    // Its log holds the resynced state: restart it alone and compare.
    drop(oc);
    old.stop();
    let alone = Kvd::start(ldir.path(), &[]);
    assert_eq!(digest(&mut alone.client()), d);
}

#[test]
fn replicaof_at_runtime_replaces_the_keyspace_and_expiry_follows_the_leader() {
    let (a, b) = (node(&[]), node(&[]));
    let (mut ac, mut bc) = (a.client(), b.client());
    ac.cmd(&["MSET", "shared", "from-a", "only-a", "1"]);
    ac.cmd(&["SET", "short", "1", "PX", "150"]);
    bc.cmd(&["MSET", "shared", "from-b", "only-b", "1"]);
    assert_eq!(ac.cmd(&["WAIT", "0", "0"]), Reply::Int(0));

    let port = a.port.to_string();
    assert_eq!(bc.cmd(&["REPLICAOF", "127.0.0.1", &port]), Reply::ok());
    until("link", || link_up(&mut bc));
    assert_converged(&mut ac, std::slice::from_mut(&mut bc));
    assert_eq!(bc.cmd(&["GET", "shared"]), Reply::bulk("from-a"));
    assert_eq!(bc.cmd(&["EXISTS", "only-b"]), Reply::Int(0));

    // The follower hides the expired key at once and drops it when the
    // leader's DEL arrives; nobody touches the key on the leader.
    thread::sleep(Duration::from_millis(200));
    assert_eq!(bc.cmd(&["GET", "short"]), Reply::Bulk(None));
    until("leader's sweep replicates", || {
        bc.cmd(&["DBSIZE"]) == Reply::Int(2)
    });
    assert_converged(&mut ac, std::slice::from_mut(&mut bc));

    // Promotion makes it writable again; the old leader does not follow.
    assert_eq!(bc.cmd(&["REPLICAOF", "NO", "ONE"]), Reply::ok());
    assert_eq!(bc.cmd(&["SET", "only-b", "2"]), Reply::ok());
    assert_eq!(ac.cmd(&["EXISTS", "only-b"]), Reply::Int(0));
}

fn str_args(c: &[bytes::Bytes]) -> Vec<String> {
    c.iter()
        .map(|a| String::from_utf8(a.to_vec()).unwrap())
        .collect()
}

/// The next command a peer sent, as strings.
fn next_command(s: &mut TcpStream, buf: &mut BytesMut) -> Vec<String> {
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(c) = parse_command(buf, &Limits::default()).unwrap() {
            return str_args(&c);
        }
        let n = s.read(&mut chunk).expect("peer is silent");
        assert!(n > 0, "peer closed");
        buf.extend_from_slice(&chunk[..n]);
    }
}

const SET_A: &[u8] = b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n";
const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

/// The test plays the leader, so every byte the follower sends is checked:
/// it acknowledges exactly the journal bytes it applied, and resumes from
/// that offset after the link drops.
#[test]
fn follower_acknowledges_exactly_what_it_applied_and_resumes_from_there() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let f = node(&["--replicaof", &format!("127.0.0.1:{port}")]);
    let mut fc = f.client();
    let timeout = Some(Duration::from_secs(10));

    let (mut s, _) = l.accept().unwrap();
    s.set_read_timeout(timeout).unwrap();
    let mut buf = BytesMut::new();
    assert_eq!(next_command(&mut s, &mut buf), ["PSYNC", "?", "-1"]);
    s.write_all(b"+FULLRESYNC leader-1 1000\r\n*1\r\n$8\r\nFLUSHALL\r\n")
        .unwrap();
    s.write_all(b"*3\r\n$3\r\nSET\r\n$4\r\nfull\r\n$1\r\n1\r\n")
        .unwrap();
    let mut markers = BytesMut::new();
    for shard in 0..16 {
        let shard = shard.to_string();
        encode_command(&mut markers, &["SYNCSHARD", "16", &shard, "1000"]);
    }
    s.write_all(&markers).unwrap();
    // The copy is not finished: reads are refused, not answered from half
    // a keyspace.
    until("loading", || fc.info("master_sync_in_progress") == "1");
    assert!(matches!(fc.cmd(&["GET", "full"]), Reply::Error(e) if e.starts_with("LOADING")));
    s.write_all(b"*1\r\n$7\r\nSYNCEND\r\n").unwrap();
    assert_eq!(
        next_command(&mut s, &mut buf),
        ["REPLCONF", "listening-port", &f.port.to_string()]
    );
    assert_eq!(next_command(&mut s, &mut buf), ["REPLCONF", "ACK", "1000"]);
    assert_eq!(fc.cmd(&["GET", "full"]), Reply::bulk("1"));

    // A keepalive is not part of the journal.
    s.write_all(PING).unwrap();
    assert_eq!(next_command(&mut s, &mut buf), ["REPLCONF", "ACK", "1000"]);
    // Half a record is neither applied nor acknowledged.
    s.write_all(&SET_A[..10]).unwrap();
    assert_eq!(next_command(&mut s, &mut buf), ["REPLCONF", "ACK", "1000"]);
    assert_eq!(fc.cmd(&["EXISTS", "a"]), Reply::Int(0));
    drop(s);

    // The link dropped mid-record: it asks to continue from what it applied.
    let (mut s, _) = l.accept().unwrap();
    s.set_read_timeout(timeout).unwrap();
    let mut buf = BytesMut::new();
    assert_eq!(
        next_command(&mut s, &mut buf),
        ["PSYNC", "leader-1", "1000"]
    );
    s.write_all(b"+CONTINUE\r\n").unwrap();
    assert_eq!(
        next_command(&mut s, &mut buf),
        ["REPLCONF", "listening-port", &f.port.to_string()]
    );
    assert_eq!(next_command(&mut s, &mut buf), ["REPLCONF", "ACK", "1000"]);
    s.write_all(SET_A).unwrap();
    s.write_all(SET_A).unwrap();
    let want = (1000 + 2 * SET_A.len()).to_string();
    loop {
        let ack = next_command(&mut s, &mut buf);
        if ack[2] == want {
            break;
        }
        assert_eq!(ack[2], (1000 + SET_A.len()).to_string());
    }
    assert_eq!(fc.cmd(&["GET", "a"]), Reply::bulk("1"));
    assert_eq!(fc.info("slave_repl_offset"), want);

    // Anything that is not a journal record ends the link, and the follower
    // no longer trusts its position.
    s.write_all(b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n").unwrap();
    let (mut s, _) = l.accept().unwrap();
    s.set_read_timeout(timeout).unwrap();
    assert_eq!(
        next_command(&mut s, &mut BytesMut::new()),
        ["PSYNC", "?", "-1"]
    );
}

/// The test plays a follower: `WAIT` counts a follower only once it
/// acknowledged the offset of the waiting client's write.
#[test]
fn wait_counts_only_followers_that_acknowledged_the_write() {
    let leader = node(&[]);
    let mut lc = leader.client();
    lc.cmd(&["SET", "old", "1"]);
    let mut f = Client::connect(leader.port).unwrap();
    f.send(&[&["PSYNC", "?", "-1"]]).unwrap();
    let Some(Reply::Simple(line)) = f.read() else {
        panic!("no PSYNC reply")
    };
    let start: u64 = match line.split(' ').collect::<Vec<_>>()[..] {
        ["FULLRESYNC", _, off] => off.parse().unwrap(),
        _ => panic!("{line}"),
    };
    let limits = Limits::default();
    let next = |f: &mut Client| loop {
        if let Some(c) = parse_command(&mut f.buf, &limits).unwrap() {
            return str_args(&c);
        }
        let mut chunk = [0u8; 4096];
        let n = f.s.read(&mut chunk).unwrap();
        assert!(n > 0);
        f.buf.extend_from_slice(&chunk[..n]);
    };
    assert_eq!(next(&mut f), ["FLUSHALL"]);
    let mut old_set = false;
    let mut markers = Vec::new();
    loop {
        let command = next(&mut f);
        match command.first().map(String::as_str) {
            Some("SET") => {
                assert_eq!(command, ["SET", "old", "1"]);
                old_set = true;
            }
            Some("SYNCSHARD") => markers.push(command),
            Some("SYNCEND") => break,
            _ => panic!("unexpected full-resync command: {command:?}"),
        }
    }
    assert!(old_set);
    assert_eq!(markers.len(), 16);
    for (index, marker) in markers.iter().enumerate() {
        assert_eq!(marker[1], "16");
        assert_eq!(marker[2], index.to_string());
    }
    until("registered", || lc.info("connected_slaves") == "1");

    assert_eq!(lc.cmd(&["SET", "k", "v"]), Reply::ok());
    assert_eq!(next(&mut f), ["SET", "k", "v"]);
    let end: u64 = lc.info("master_repl_offset").parse().unwrap();
    assert!(end > start);
    assert_eq!(
        lc.cmd(&["WAIT", "1", "100"]),
        Reply::Int(0),
        "nothing acked"
    );
    f.send(&[&["REPLCONF", "ACK", &(end - 1).to_string()]])
        .unwrap();
    assert_eq!(
        lc.cmd(&["WAIT", "1", "100"]),
        Reply::Int(0),
        "one byte short"
    );

    // A WAIT that is already blocked is released by the acknowledgement.
    lc.send(&[&["WAIT", "1", "10000"]]).unwrap();
    thread::sleep(Duration::from_millis(100));
    let t = Instant::now();
    f.send(&[&["REPLCONF", "ACK", &end.to_string()]]).unwrap();
    assert_eq!(lc.read(), Some(Reply::Int(1)));
    assert!(
        t.elapsed() < Duration::from_secs(5),
        "WAIT ran to its timeout"
    );
    assert_eq!(
        lc.cmd(&["WAIT", "2", "100"]),
        Reply::Int(1),
        "only one follower"
    );

    // Written and waited for in one pipeline: the write is not yet acked.
    lc.send(&[&["SET", "k", "v2"], &["WAIT", "1", "100"]])
        .unwrap();
    assert_eq!(lc.read(), Some(Reply::ok()));
    assert_eq!(lc.read(), Some(Reply::Int(0)));

    assert!(matches!(lc.cmd(&["WAIT", "1"]), Reply::Error(_)));
    assert!(matches!(lc.cmd(&["WAIT", "x", "1"]), Reply::Error(_)));
    drop(f);
    until("deregistered", || lc.info("connected_slaves") == "0");
}

#[test]
fn min_replicas_write_gate_tracks_recent_replica_acknowledgements() {
    let leader = node(&[
        "--min-replicas-to-write",
        "1",
        "--min-replicas-max-lag",
        "2",
    ]);
    let mut lc = leader.client();
    let no_replicas = "NOREPLICAS Not enough good replicas to write.";
    assert_eq!(
        lc.cmd(&["SET", "guarded", "initial"]),
        Reply::Error(no_replicas.into())
    );
    assert_eq!(lc.cmd(&["MULTI"]), Reply::ok());
    assert_eq!(
        lc.cmd(&["SET", "guarded", "transaction"]),
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(lc.cmd(&["EXEC"]), Reply::Error(no_replicas.into()));

    let follower = node(&["--replicaof", &format!("127.0.0.1:{}", leader.port)]);
    until("guarded follower connected", || {
        lc.info("connected_slaves") == "1"
    });
    assert_eq!(lc.cmd(&["WAIT", "1", "5000"]), Reply::Int(1));
    assert_eq!(lc.cmd(&["SET", "guarded", "replicated"]), Reply::ok());
    drop(lc);
    follower.kill9();

    let mut lc = leader.client();
    until("guarded follower disconnected", || {
        lc.info("connected_slaves") == "0"
    });
    thread::sleep(Duration::from_millis(2_100));
    assert_eq!(
        lc.cmd(&["SET", "guarded", "isolated"]),
        Reply::Error(no_replicas.into())
    );
}

#[test]
fn full_resync_transfers_large_ttl_hash_in_hset_chunks() {
    let leader = node(&[]);
    let mut lc = leader.client();
    let mut args = vec!["HSET".to_string(), "large-hash".to_string()];
    for i in 0..1100 {
        args.push(format!("field-{i}"));
        args.push(format!("value-{i}"));
    }
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    assert_eq!(lc.cmd(&args), Reply::Int(1100));
    assert_eq!(lc.cmd(&["PEXPIRE", "large-hash", "600000"]), Reply::Int(1));

    let follower = node(&["--replicaof", &format!("127.0.0.1:{}", leader.port)]);
    let mut fc = follower.client();
    until("large hash full resync", || {
        fc.info("master_link_status") == "up" && fc.info("master_sync_in_progress") == "0"
    });
    let leader_digest = assert_converged(&mut lc, std::slice::from_mut(&mut fc));
    assert_eq!(fc.cmd(&["HLEN", "large-hash"]), Reply::Int(1100));
    assert!(matches!(fc.cmd(&["PTTL", "large-hash"]), Reply::Int(ms) if ms > 0));
    assert_eq!(digest(&mut fc), leader_digest);
}

#[test]
fn full_resync_transfers_large_ttl_list_in_rpush_chunks() {
    let leader = node(&[]);
    let mut lc = leader.client();
    let mut args = vec!["RPUSH".to_string(), "large-list".to_string()];
    args.extend((0..1_100).map(|i| format!("value-{i}")));
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    assert_eq!(lc.cmd(&args), Reply::Int(1_100));
    assert_eq!(lc.cmd(&["PEXPIRE", "large-list", "600000"]), Reply::Int(1));

    let follower = node(&["--replicaof", &format!("127.0.0.1:{}", leader.port)]);
    let mut fc = follower.client();
    until("large list full resync", || {
        fc.info("master_link_status") == "up" && fc.info("master_sync_in_progress") == "0"
    });
    let leader_digest = assert_converged(&mut lc, std::slice::from_mut(&mut fc));
    assert_eq!(fc.cmd(&["LLEN", "large-list"]), Reply::Int(1_100));
    assert!(matches!(
        fc.cmd(&["PTTL", "large-list"]),
        Reply::Int(ms) if ms > 0
    ));
    assert_eq!(
        fc.cmd(&["LINDEX", "large-list", "-1"]),
        Reply::bulk("value-1099")
    );
    assert_eq!(digest(&mut fc), leader_digest);
}

#[test]
fn full_resync_transfers_large_ttl_sorted_set_in_zadd_chunks() {
    let leader = node(&[]);
    let mut lc = leader.client();
    for start in (0..5_000).step_by(500) {
        let mut args = vec!["ZADD".to_string(), "large-zset".to_string()];
        for i in start..(start + 500) {
            args.push((i as f64 / 10.0).to_string());
            args.push(format!("member-{i:05}"));
        }
        let refs: Vec<_> = args.iter().map(String::as_str).collect();
        assert!(matches!(lc.cmd(&refs), Reply::Int(_)));
    }
    assert_eq!(lc.cmd(&["PEXPIRE", "large-zset", "600000"]), Reply::Int(1));

    let follower = node(&["--replicaof", &format!("127.0.0.1:{}", leader.port)]);
    let mut fc = follower.client();
    until("large zset full resync", || {
        fc.info("master_link_status") == "up" && fc.info("master_sync_in_progress") == "0"
    });
    let leader_digest = assert_converged(&mut lc, std::slice::from_mut(&mut fc));
    assert_eq!(fc.cmd(&["ZCARD", "large-zset"]), Reply::Int(5_000));
    assert!(matches!(fc.cmd(&["PTTL", "large-zset"]), Reply::Int(ms) if ms > 0));
    assert_eq!(digest(&mut fc), leader_digest);
}

#[test]
fn set_replication_converges_under_concurrent_spop_and_sadd() {
    let leader = node(&[]);
    let mut lc = leader.client();
    let initial = (0..1_000)
        .map(|index| format!("initial-{index:04}"))
        .collect::<Vec<_>>();
    let mut args = vec!["SADD".to_string(), "replication-set".to_string()];
    args.extend(initial);
    let refs: Vec<_> = args.iter().map(String::as_str).collect();
    assert_eq!(lc.cmd(&refs), Reply::Int(1_000));

    let follower = node(&["--replicaof", &format!("127.0.0.1:{}", leader.port)]);
    let mut fc = follower.client();
    until("set initial full resync", || {
        fc.info("master_link_status") == "up" && fc.info("master_sync_in_progress") == "0"
    });

    let start = Arc::new(std::sync::Barrier::new(3));
    let add_start = start.clone();
    let add_port = leader.port;
    let add = thread::spawn(move || {
        let mut client = Client::connect(add_port).unwrap();
        add_start.wait();
        for index in 0..2_000 {
            assert_eq!(
                client.cmd(&["SADD", "replication-set", &format!("added-{index:04}")]),
                Reply::Int(1)
            );
        }
    });
    let pop_start = start.clone();
    let pop_port = leader.port;
    let pop = thread::spawn(move || {
        let mut client = Client::connect(pop_port).unwrap();
        pop_start.wait();
        for _ in 0..2_000 {
            assert!(matches!(
                client.cmd(&["SPOP", "replication-set"]),
                Reply::Bulk(Some(_)) | Reply::Bulk(None)
            ));
        }
    });
    start.wait();
    add.join().unwrap();
    pop.join().unwrap();

    let leader_digest = assert_converged(&mut lc, std::slice::from_mut(&mut fc));
    assert_eq!(
        fc.cmd(&["SCARD", "replication-set"]),
        lc.cmd(&["SCARD", "replication-set"])
    );
    assert_eq!(digest(&mut fc), leader_digest);
}

#[test]
fn full_resync_transfers_one_million_set_members_in_idempotent_chunks() {
    const MEMBERS: usize = 1_000_000;
    let leader = node(&[]);
    let mut lc = leader.client();
    for start in (0..MEMBERS).step_by(1024) {
        let end = (start + 1024).min(MEMBERS);
        let mut args = Vec::with_capacity(2 + end - start);
        args.push("SADD".to_string());
        args.push("large-set".to_string());
        args.extend((start..end).map(|index| format!("member-{index:07}")));
        let refs: Vec<_> = args.iter().map(String::as_str).collect();
        assert_eq!(lc.cmd(&refs), Reply::Int((end - start) as i64));
    }
    assert_eq!(lc.cmd(&["PEXPIRE", "large-set", "600000"]), Reply::Int(1));

    let follower = node(&["--replicaof", &format!("127.0.0.1:{}", leader.port)]);
    let mut fc = follower.client();
    until("one million member set full resync", || {
        fc.info("master_link_status") == "up" && fc.info("master_sync_in_progress") == "0"
    });
    let leader_digest = assert_converged(&mut lc, std::slice::from_mut(&mut fc));
    assert_eq!(fc.cmd(&["SCARD", "large-set"]), Reply::Int(MEMBERS as i64));
    assert_eq!(
        fc.cmd(&["SISMEMBER", "large-set", "member-0000000"]),
        Reply::Int(1)
    );
    assert_eq!(
        fc.cmd(&["SISMEMBER", "large-set", "member-0999999"]),
        Reply::Int(1)
    );
    assert!(matches!(fc.cmd(&["PTTL", "large-set"]), Reply::Int(ms) if ms > 0));
    assert_eq!(digest(&mut fc), leader_digest);
}

#[test]
fn full_resync_transfers_command_coverage_effects() {
    let leader = node(&[]);
    let mut lc = leader.client();
    assert_eq!(lc.cmd(&["RPUSH", "coverage:list", "a", "c"]), Reply::Int(2));
    assert_eq!(
        lc.cmd(&["LINSERT", "coverage:list", "BEFORE", "c", "b"]),
        Reply::Int(3)
    );
    assert_eq!(
        lc.cmd(&["LMPOP", "1", "coverage:list", "LEFT", "COUNT", "1"]),
        Reply::Array(Some(vec![
            Reply::bulk("coverage:list"),
            Reply::Array(Some(vec![Reply::bulk("a")]))
        ]))
    );
    assert_eq!(
        lc.cmd(&["ZADD", "coverage:z1", "1", "a", "2", "b"]),
        Reply::Int(2)
    );
    assert_eq!(lc.cmd(&["ZADD", "coverage:z2", "3", "c"]), Reply::Int(1));
    assert_eq!(
        lc.cmd(&[
            "ZUNIONSTORE",
            "coverage:union",
            "2",
            "coverage:z1",
            "coverage:z2"
        ]),
        Reply::Int(3)
    );
    assert_eq!(
        lc.cmd(&["PEXPIRE", "coverage:union", "600000"]),
        Reply::Int(1)
    );
    assert_eq!(
        lc.cmd(&["RENAME", "coverage:union", "coverage:renamed"]),
        Reply::ok()
    );

    let follower = node(&["--replicaof", &format!("127.0.0.1:{}", leader.port)]);
    let mut fc = follower.client();
    until("command coverage full resync", || link_up(&mut fc));
    assert_converged(&mut lc, std::slice::from_mut(&mut fc));
    assert_eq!(lc.info("sync_full"), "1");
    assert_eq!(
        fc.cmd(&["LRANGE", "coverage:list", "0", "-1"]),
        Reply::Array(Some(vec![Reply::bulk("b"), Reply::bulk("c")]))
    );
    assert_eq!(
        fc.cmd(&["ZRANGE", "coverage:renamed", "0", "-1", "WITHSCORES"]),
        Reply::Array(Some(vec![
            Reply::bulk("a"),
            Reply::bulk("1"),
            Reply::bulk("b"),
            Reply::bulk("2"),
            Reply::bulk("c"),
            Reply::bulk("3"),
        ]))
    );
    assert_eq!(fc.cmd(&["EXISTS", "coverage:union"]), Reply::Int(0));
}

#[test]
fn full_resync_preserves_stream_group_and_pending_entries() {
    let leader = node(&[]);
    let mut lc = leader.client();
    for (id, value) in [("1-0", "one"), ("2-0", "two"), ("3-0", "three")] {
        assert_eq!(
            lc.cmd(&["XADD", "orders", id, "id", value]),
            Reply::bulk(id)
        );
    }
    assert_eq!(
        lc.cmd(&["XGROUP", "CREATE", "orders", "workers", "0-0"]),
        Reply::ok()
    );
    assert!(matches!(
        lc.cmd(&[
            "XREADGROUP",
            "GROUP",
            "workers",
            "consumer-a",
            "COUNT",
            "2",
            "STREAMS",
            "orders",
            ">"
        ]),
        Reply::Array(Some(_))
    ));

    let follower = node(&["--replicaof", &format!("127.0.0.1:{}", leader.port)]);
    let mut fc = follower.client();
    until("stream group full resync", || {
        fc.info("master_link_status") == "up" && fc.info("master_sync_in_progress") == "0"
    });
    let leader_digest = assert_converged(&mut lc, std::slice::from_mut(&mut fc));
    assert_eq!(
        fc.cmd(&["XINFO", "GROUPS", "orders"]),
        lc.cmd(&["XINFO", "GROUPS", "orders"])
    );
    assert_eq!(
        fc.cmd(&["XPENDING", "orders", "workers"]),
        lc.cmd(&["XPENDING", "orders", "workers"])
    );
    assert_eq!(digest(&mut fc), leader_digest);
}

#[test]
fn full_resync_converges_during_concurrent_list_push_pop_traffic() {
    let leader = node(&[]);
    let mut lc = leader.client();
    let mut keys = Vec::new();
    for k in 0..128 {
        let key = format!("dump-list-{k}");
        let mut command = vec!["RPUSH".to_string(), key.clone()];
        command.extend((0..128).map(|v| format!("base-{k}-{v}")));
        let refs: Vec<_> = command.iter().map(String::as_str).collect();
        assert!(matches!(lc.cmd(&refs), Reply::Int(128)));
        keys.push(key);
    }

    let stop = Arc::new(AtomicBool::new(false));
    let writes = Arc::new(AtomicU64::new(0));
    let port = leader.port;
    let writer_stop = stop.clone();
    let writer_writes = writes.clone();
    let writer_keys = keys.clone();
    let writer = thread::spawn(move || {
        let mut client = Client::connect(port).unwrap();
        let mut i = 0u64;
        while !writer_stop.load(Relaxed) {
            let key = &writer_keys[i as usize % writer_keys.len()];
            let value = format!("live-{i}");
            assert!(matches!(client.cmd(&["RPUSH", key, &value]), Reply::Int(_)));
            assert!(matches!(client.cmd(&["LPOP", key]), Reply::Bulk(Some(_))));
            writer_writes.fetch_add(1, Relaxed);
            i += 1;
        }
        i
    });
    thread::sleep(Duration::from_millis(50));
    let writes_before_resync = writes.load(Relaxed);
    let follower = node(&["--replicaof", &format!("127.0.0.1:{}", leader.port)]);
    let mut fc = follower.client();
    until("list full resync", || link_up(&mut fc));
    assert!(writes.load(Relaxed) > writes_before_resync);
    stop.store(true, Relaxed);
    assert!(writer.join().unwrap() > 0);

    assert_converged(&mut lc, std::slice::from_mut(&mut fc));
    assert_eq!(lc.info("sync_full"), "1");
}

#[test]
fn blocked_list_pop_effects_replicate_before_wait_returns() {
    let leader = node(&[]);
    let follower = node(&["--replicaof", &format!("127.0.0.1:{}", leader.port)]);
    let (mut lc, mut fc) = (leader.client(), follower.client());
    until("list follower link", || link_up(&mut fc));

    let readonly = "READONLY You can't write against a read only replica.";
    assert_eq!(
        fc.cmd(&["RPUSH", "readonly-list", "value"]),
        Reply::Error(readonly.into())
    );
    assert_eq!(
        fc.cmd(&["BLPOP", "readonly-list", "0.01"]),
        Reply::Error(readonly.into())
    );

    let port = leader.port;
    let consumer = thread::spawn(move || {
        let mut client = Client::connect(port).unwrap();
        client.send(&[&["BLPOP", "jobs", "5"]]).unwrap();
        client.read().unwrap()
    });
    until("blocked list consumer", || {
        lc.info("blocked_clients") == "1"
    });
    assert_eq!(lc.cmd(&["RPUSH", "jobs", "job-1"]), Reply::Int(1));
    assert_eq!(
        consumer.join().unwrap(),
        Reply::Array(Some(vec![Reply::bulk("jobs"), Reply::bulk("job-1")]))
    );
    assert_converged(&mut lc, std::slice::from_mut(&mut fc));
    assert_eq!(fc.cmd(&["LLEN", "jobs"]), Reply::Int(0));
}

#[test]
fn follower_authenticates_to_leader_before_psync() {
    let leader = node(&["--requirepass", "leader-secret"]);
    let mut admin = leader.client();
    assert_eq!(
        admin.cmd(&["AUTH", "default", "leader-secret"]),
        Reply::ok()
    );
    assert_eq!(
        admin.cmd(&[
            "ACL",
            "SETUSER",
            "replica",
            "on",
            ">replica-secret",
            "+psync",
        ]),
        Reply::ok()
    );
    let leader_addr = format!("127.0.0.1:{}", leader.port);
    let follower = node(&[
        "--replicaof",
        &leader_addr,
        "--masteruser",
        "replica",
        "--masterauth",
        "replica-secret",
    ]);
    let mut fc = follower.client();
    until("authenticated follower link", || link_up(&mut fc));
    assert_eq!(admin.cmd(&["SET", "masterauth:key", "value"]), Reply::ok());
    until("masterauth replicated key", || {
        fc.cmd(&["GET", "masterauth:key"]) == Reply::bulk("value")
    });
    assert_converged(&mut admin, std::slice::from_mut(&mut fc));
}
