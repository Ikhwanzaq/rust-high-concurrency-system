//! Closed-loop pipelined load generator for any RESP server.

use std::time::{Duration, Instant};

use bytes::BytesMut;
use clap::Parser;
use hdrhistogram::Histogram;
use rhcs::resp::{encode_command, parse_reply, Reply};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Parser, Debug, Clone)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:6379")]
    addr: String,
    #[arg(long, default_value_t = 50)]
    conns: usize,
    /// Commands in flight per connection.
    #[arg(long, default_value_t = 16)]
    pipeline: usize,
    #[arg(long, default_value_t = 1_000_000)]
    requests: usize,
    #[arg(long, default_value_t = 100_000)]
    keyspace: u64,
    #[arg(long, default_value = "key:")]
    key_prefix: String,
    /// Percent of commands that are SET (rest are GET).
    #[arg(long, default_value_t = 20)]
    set_pct: u64,
    #[arg(long, default_value_t = 32)]
    value_size: usize,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    #[arg(long)]
    user: Option<String>,
    #[arg(long)]
    password: Option<String>,
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
}

struct Out {
    hist: Histogram<u64>,
    errors: u64,
}

async fn worker(a: Args, id: usize, n: usize) -> std::io::Result<Out> {
    let mut s = TcpStream::connect(&a.addr).await?;
    s.set_nodelay(true)?;
    let mut rng = Rng(a.seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (id as u64 + 1));
    let value = vec![b'x'; a.value_size];
    let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).expect("histogram");
    let (mut wbuf, mut rbuf) = (BytesMut::new(), BytesMut::with_capacity(64 << 10));
    if let Some(password) = &a.password {
        if let Some(user) = &a.user {
            encode_command(&mut wbuf, &[b"AUTH", user.as_bytes(), password.as_bytes()]);
        } else {
            encode_command(&mut wbuf, &[b"AUTH", password.as_bytes()]);
        }
        s.write_all(&wbuf).await?;
        wbuf.clear();
        let reply = loop {
            if let Some(reply) = parse_reply(&mut rbuf).map_err(std::io::Error::other)? {
                break reply;
            }
            if s.read_buf(&mut rbuf).await? == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
        };
        if !matches!(reply, Reply::Simple(ref value) if value == "OK") {
            return Err(std::io::Error::other("AUTH failed"));
        }
    } else if a.user.is_some() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "--user requires --password",
        ));
    }
    let mut errors = 0;
    let mut done = 0;
    while done < n {
        let batch = a.pipeline.min(n - done);
        for _ in 0..batch {
            let key = format!("{}{:012}", a.key_prefix, rng.next() % a.keyspace);
            if rng.next() % 100 < a.set_pct {
                encode_command(&mut wbuf, &[&b"SET"[..], key.as_bytes(), &value]);
            } else {
                encode_command(&mut wbuf, &[&b"GET"[..], key.as_bytes()]);
            }
        }
        let t = Instant::now();
        s.write_all(&wbuf).await?;
        wbuf.clear();
        let mut got = 0;
        while got < batch {
            match parse_reply(&mut rbuf).map_err(std::io::Error::other)? {
                Some(Reply::Error(_)) => {
                    errors += 1;
                    got += 1
                }
                Some(_) => got += 1,
                None => {
                    if s.read_buf(&mut rbuf).await? == 0 {
                        return Err(std::io::ErrorKind::UnexpectedEof.into());
                    }
                }
            }
        }
        let us = t.elapsed().as_micros().max(1) as u64;
        hist.record_n(us, batch as u64).ok();
        done += batch;
    }
    Ok(Out { hist, errors })
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let a = Args::parse();
    let per = a.requests / a.conns;
    let start = Instant::now();
    let tasks: Vec<_> = (0..a.conns)
        .map(|i| tokio::spawn(worker(a.clone(), i, per)))
        .collect();
    let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).expect("histogram");
    let mut errors = 0;
    for t in tasks {
        let o = t.await.map_err(std::io::Error::other)??;
        hist.add(&o.hist).ok();
        errors += o.errors;
    }
    let el = start.elapsed();
    let total = per * a.conns;
    let q = |p: f64| Duration::from_micros(hist.value_at_quantile(p));
    println!(
        "requests={total} conns={} pipeline={} elapsed={:.2?} throughput={:.0}/s errors={errors} p50={:?} p99={:?} p99.9={:?} max={:?}",
        a.conns,
        a.pipeline,
        el,
        total as f64 / el.as_secs_f64(),
        q(0.5),
        q(0.99),
        q(0.999),
        Duration::from_micros(hist.max()),
    );
    Ok(())
}
