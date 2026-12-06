//! Crash and restart tests against the real `kvd` binary: the process is
//! killed with SIGKILL (no destructors, no final flush) and started again on
//! the same data directory.
//!
//! SIGKILL does not drop the page cache, so these prove "acknowledged means
//! written and recoverable", including across interrupted rewrites. That the
//! write was also fsynced before the acknowledgement is asserted in
//! `persist::tests::always_commits_only_after_fsync`; power loss itself is not
//! simulated.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use rhcs::resp::{encode_command, parse_reply, Reply};

struct Kvd {
    child: Child,
    port: u16,
}

impl Kvd {
    /// Starts `kvd` on a port the kernel picks and waits until it listens.
    /// `Err` carries the exit status if it stopped before listening.
    fn spawn(dir: Option<&Path>, extra: &[&str]) -> Result<Kvd, std::process::ExitStatus> {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_kvd"));
        cmd.args(["--bind", "127.0.0.1:0", "--metrics", "", "--shards", "16"]);
        if let Some(dir) = dir {
            cmd.arg("--dir").arg(dir);
        }
        let mut child = cmd
            .args(extra)
            .env("NO_COLOR", "1")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut log = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        let port = loop {
            line.clear();
            if log.read_line(&mut line).unwrap() == 0 {
                return Err(child.wait().unwrap());
            }
            if let Some(addr) = line.split("listening addr=127.0.0.1:").nth(1) {
                break addr.split_whitespace().next().unwrap().parse().unwrap();
            }
        };
        // Keep the pipe drained so logging never blocks the server.
        thread::spawn(move || std::io::copy(&mut log, &mut std::io::sink()));
        Ok(Kvd { child, port })
    }

    fn start(dir: &Path, extra: &[&str]) -> Kvd {
        Kvd::spawn(Some(dir), extra).expect("kvd exited at start")
    }

    fn client(&self) -> Client {
        Client::connect(self.port).expect("connect")
    }

    fn kill9(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    /// SIGTERM, then waits for a clean exit.
    fn stop(mut self) {
        let ok = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(ok.success());
        assert!(self.child.wait().unwrap().success(), "unclean shutdown");
    }
}

impl Drop for Kvd {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Client {
    s: TcpStream,
    buf: BytesMut,
}

impl Client {
    fn connect(port: u16) -> std::io::Result<Client> {
        let s = TcpStream::connect(("127.0.0.1", port))?;
        s.set_nodelay(true)?;
        s.set_read_timeout(Some(Duration::from_secs(30)))?;
        Ok(Client {
            s,
            buf: BytesMut::new(),
        })
    }

    fn send(&mut self, cmds: &[&[&str]]) -> std::io::Result<()> {
        let mut out = BytesMut::new();
        for c in cmds {
            encode_command(&mut out, c);
        }
        self.s.write_all(&out)
    }

    /// Next reply; `None` once the server is gone.
    fn read(&mut self) -> Option<Reply> {
        let mut chunk = [0u8; 4096];
        loop {
            if let Some(r) = parse_reply(&mut self.buf).unwrap() {
                return Some(r);
            }
            match self.s.read(&mut chunk) {
                Ok(0) | Err(_) => return None,
                Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
            }
        }
    }

    fn cmd(&mut self, args: &[&str]) -> Reply {
        self.send(&[args]).unwrap();
        self.read().expect("connection closed")
    }

    fn get_int(&mut self, key: &str) -> i64 {
        match self.cmd(&["GET", key]) {
            Reply::Bulk(Some(b)) => std::str::from_utf8(&b).unwrap().parse().unwrap(),
            Reply::Bulk(None) => 0,
            r => panic!("GET {key}: {r:?}"),
        }
    }

    fn info(&mut self, field: &str) -> String {
        let Reply::Bulk(Some(b)) = self.cmd(&["INFO"]) else {
            panic!("INFO")
        };
        let text = String::from_utf8(b.to_vec()).unwrap();
        let line = text
            .lines()
            .find_map(|l| l.strip_prefix(field)?.strip_prefix([':', ' ']))
            .unwrap_or_else(|| panic!("no {field} in INFO:\n{text}"));
        line.to_string()
    }
}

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
