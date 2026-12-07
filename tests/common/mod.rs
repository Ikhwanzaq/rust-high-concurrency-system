//! Shared by the integration tests: a real `kvd` child process on a
//! kernel-chosen port and a blocking RESP client.
#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::Duration;

use bytes::BytesMut;
use rhcs::resp::{encode_command, parse_reply, Reply};

pub struct Kvd {
    pub child: Child,
    pub port: u16,
}

impl Kvd {
    /// Starts `kvd` on a port the kernel picks and waits until it listens.
    /// `Err` carries the exit status if it stopped before listening.
    pub fn spawn(dir: Option<&Path>, extra: &[&str]) -> Result<Kvd, std::process::ExitStatus> {
        Self::spawn_with_bind(dir, "127.0.0.1:0", extra)
    }

    /// Starts `kvd` on a specific port.
    pub fn spawn_at(
        dir: Option<&Path>,
        port: u16,
        extra: &[&str],
    ) -> Result<Kvd, std::process::ExitStatus> {
        Self::spawn_with_bind(dir, &format!("127.0.0.1:{port}"), extra)
    }

    fn spawn_with_bind(
        dir: Option<&Path>,
        bind: &str,
        extra: &[&str],
    ) -> Result<Kvd, std::process::ExitStatus> {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_kvd"));
        cmd.args(["--bind", bind, "--metrics", "", "--shards", "16"]);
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

    pub fn start(dir: &Path, extra: &[&str]) -> Kvd {
        Kvd::spawn(Some(dir), extra).expect("kvd exited at start")
    }

    pub fn client(&self) -> Client {
        Client::connect(self.port).expect("connect")
    }

    pub fn kill9(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    /// SIGTERM, then waits for a clean exit.
    pub fn stop(mut self) {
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

pub struct Client {
    pub s: TcpStream,
    pub buf: BytesMut,
}

impl Client {
    pub fn connect(port: u16) -> std::io::Result<Client> {
        let s = TcpStream::connect(("127.0.0.1", port))?;
        s.set_nodelay(true)?;
        s.set_read_timeout(Some(Duration::from_secs(30)))?;
        Ok(Client {
            s,
            buf: BytesMut::new(),
        })
    }

    pub fn send(&mut self, cmds: &[&[&str]]) -> std::io::Result<()> {
        let mut out = BytesMut::new();
        for c in cmds {
            encode_command(&mut out, c);
        }
        self.s.write_all(&out)
    }

    /// Next reply; `None` once the server is gone.
    pub fn read(&mut self) -> Option<Reply> {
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

    pub fn cmd(&mut self, args: &[&str]) -> Reply {
        self.send(&[args]).unwrap();
        self.read().expect("connection closed")
    }

    pub fn get_int(&mut self, key: &str) -> i64 {
        match self.cmd(&["GET", key]) {
            Reply::Bulk(Some(b)) => std::str::from_utf8(&b).unwrap().parse().unwrap(),
            Reply::Bulk(None) => 0,
            r => panic!("GET {key}: {r:?}"),
        }
    }

    pub fn info(&mut self, field: &str) -> String {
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
