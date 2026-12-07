mod common;

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use common::{Client, Kvd};
use rhcs::resp::Reply;

const OPERATIONS: usize = 1_000;
const MIDPOINT: usize = OPERATIONS / 2;

struct Seeded(u64);

impl Seeded {
    fn next(&mut self) -> u64 {
        let mut value = self.0;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        self.0 = value;
        value
    }

    fn range(&mut self, end: usize) -> usize {
        (self.next() as usize) % end
    }
}

fn get(client: &mut Client, key: &str) -> Option<Vec<u8>> {
    match client.cmd(&["GET", key]) {
        Reply::Bulk(value) => value.map(|value| value.to_vec()),
        reply => panic!("GET {key}: {reply:?}"),
    }
}

fn normalize(value: &[u8]) -> Vec<u8> {
    if value.starts_with(b"HYLL") && value.len() >= 16 {
        let mut normalized = value.to_vec();
        normalized[8..16].fill(0);
        normalized
    } else {
        value.to_vec()
    }
}

fn assert_model(client: &mut Client, model: &HashMap<String, Vec<u8>>) {
    for key in (0..32)
        .map(|index| format!("property:string:{index}"))
        .chain((0..16).map(|index| format!("property:bitmap:{index}")))
        .chain((0..16).map(|index| format!("property:hll:{index}")))
    {
        match (model.get(&key), get(client, &key)) {
            (Some(expected), Some(actual)) => {
                assert_eq!(normalize(&actual), normalize(expected), "key {key}");
            }
            (None, None) => {}
            (Some(_), None) => panic!("missing model key {key}"),
            (None, Some(actual)) => panic!("unexpected key {key}: {actual:?}"),
        }
    }
}

fn read_bits(value: &[u8], offset: usize, width: usize) -> u64 {
    (0..width).fold(0, |result, bit| {
        let position = offset + bit;
        let byte = value.get(position / 8).copied().unwrap_or(0);
        (result << 1) | u64::from(u8::from(byte & (0x80 >> (position % 8)) != 0))
    })
}

fn apply_operation(
    client: &mut Client,
    model: &mut HashMap<String, Vec<u8>>,
    rng: &mut Seeded,
    step: usize,
) {
    match rng.range(12) {
        0 => {
            let key = format!("property:string:{}", rng.range(32));
            let value = format!("value:{step}:{}", rng.range(10_000));
            assert_eq!(client.cmd(&["SET", &key, &value]), Reply::ok());
            model.insert(key, value.into_bytes());
        }
        1 => {
            let key = format!("property:string:{}", rng.range(32));
            let value = format!("append:{step}");
            let mut expected = model.get(&key).cloned().unwrap_or_default();
            expected.extend_from_slice(value.as_bytes());
            assert_eq!(
                client.cmd(&["APPEND", &key, &value]),
                Reply::Int(expected.len() as i64)
            );
            model.insert(key, expected);
        }
        2 => {
            let key = format!("property:string:{}", rng.range(32));
            let offset = rng.range(96);
            let value = format!("r{step}");
            let mut expected = model.get(&key).cloned().unwrap_or_default();
            if expected.len() < offset + value.len() {
                expected.resize(offset + value.len(), 0);
            }
            expected[offset..offset + value.len()].copy_from_slice(value.as_bytes());
            assert_eq!(
                client.cmd(&["SETRANGE", &key, &offset.to_string(), &value]),
                Reply::Int(expected.len() as i64)
            );
            model.insert(key, expected);
        }
        3 => {
            let key = format!("property:bitmap:{}", rng.range(16));
            let offset = rng.range(256);
            let bit = rng.range(2) as u8;
            let mut expected = model.get(&key).cloned().unwrap_or_default();
            let byte = offset / 8;
            if expected.len() <= byte {
                expected.resize(byte + 1, 0);
            }
            let mask = 0x80 >> (offset % 8);
            let old = u8::from(expected[byte] & mask != 0);
            if bit == 0 {
                expected[byte] &= !mask;
            } else {
                expected[byte] |= mask;
            }
            assert_eq!(
                client.cmd(&["SETBIT", &key, &offset.to_string(), &bit.to_string()]),
                Reply::Int(i64::from(old))
            );
            model.insert(key, expected);
        }
        4 => {
            let key = format!("property:bitmap:{}", rng.range(16));
            let offset = rng.range(128);
            let field = rng.range(256) as u64;
            let mut expected = model.get(&key).cloned().unwrap_or_default();
            let old = read_bits(&expected, offset, 8);
            for bit in 0..8 {
                let position = offset + bit;
                let byte = position / 8;
                if expected.len() <= byte {
                    expected.resize(byte + 1, 0);
                }
                let mask = 0x80 >> (position % 8);
                if field & (1 << (7 - bit)) == 0 {
                    expected[byte] &= !mask;
                } else {
                    expected[byte] |= mask;
                }
            }
            assert_eq!(
                client.cmd(&[
                    "BITFIELD",
                    &key,
                    "SET",
                    "u8",
                    &offset.to_string(),
                    &field.to_string(),
                ]),
                Reply::Array(Some(vec![Reply::Int(old as i64)]))
            );
            model.insert(key, expected);
        }
        5 => {
            let key = format!("property:hll:{}", rng.range(16));
            let member = format!("member:{}", rng.range(128));
            assert!(matches!(
                client.cmd(&["PFADD", &key, &member]),
                Reply::Int(0) | Reply::Int(1)
            ));
            model.insert(key.clone(), get(client, &key).unwrap());
        }
        6 => {
            let key = format!("property:hll:{}", rng.range(16));
            assert!(matches!(client.cmd(&["PFCOUNT", &key]), Reply::Int(_)));
        }
        7 => {
            let destination = format!("property:hll:{}", rng.range(16));
            let source = format!("property:hll:{}", rng.range(16));
            assert_eq!(
                client.cmd(&["PFMERGE", &destination, &source]),
                Reply::Simple("OK".into())
            );
            model.insert(destination.clone(), get(client, &destination).unwrap());
        }
        8 => {
            let key = format!("property:string:{}", rng.range(32));
            let actual = client.cmd(&["GETDEL", &key]);
            let expected = model.remove(&key);
            assert_eq!(actual, Reply::Bulk(expected.map(Into::into)));
        }
        9 => {
            let key = format!("property:string:{}", rng.range(32));
            let value = format!("ttl:{step}");
            assert_eq!(
                client.cmd(&["SET", &key, &value, "EX", "3600"]),
                Reply::ok()
            );
            model.insert(key.clone(), value.as_bytes().to_vec());
            assert_eq!(client.cmd(&["GETEX", &key, "PERSIST"]), Reply::bulk(&value));
        }
        10 => {
            let first = format!("property:string:{}", rng.range(16));
            let second = format!("property:string:{}", rng.range(16) + 16);
            let first_value = format!("nx:{step}:first");
            let second_value = format!("nx:{step}:second");
            let succeeds = !model.contains_key(&first) && !model.contains_key(&second);
            assert_eq!(
                client.cmd(&["MSETNX", &first, &first_value, &second, &second_value,]),
                Reply::Int(if succeeds { 1 } else { 0 })
            );
            if succeeds {
                model.insert(first, first_value.into_bytes());
                model.insert(second, second_value.into_bytes());
            }
        }
        _ => {
            let destination = format!("property:bitmap:{}", rng.range(6));
            let first = format!("property:bitmap:{}", 6 + rng.range(5));
            let second = format!("property:bitmap:{}", 11 + rng.range(5));
            let first_value = model.get(&first).cloned().unwrap_or_default();
            let second_value = model.get(&second).cloned().unwrap_or_default();
            let operation = ["AND", "OR", "XOR"][rng.range(3)];
            let length = first_value.len().max(second_value.len());
            let mut expected = Vec::with_capacity(length);
            for index in 0..length {
                let first_byte = first_value.get(index).copied().unwrap_or(0);
                let second_byte = second_value.get(index).copied().unwrap_or(0);
                expected.push(match operation {
                    "AND" => first_byte & second_byte,
                    "OR" => first_byte | second_byte,
                    _ => first_byte ^ second_byte,
                });
            }
            assert_eq!(
                client.cmd(&["BITOP", operation, &destination, &first, &second,]),
                Reply::Int(length as i64)
            );
            if expected.is_empty() {
                model.remove(&destination);
            } else {
                model.insert(destination, expected);
            }
        }
    }
}

fn aof_file(dir: &Path) -> std::path::PathBuf {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("appendonly.") && name.ends_with(".aof"))
        })
        .expect("append-only file")
}

#[test]
fn seeded_string_bitmap_hll_operations_survive_restart_and_double_aof_replay() {
    let dir = tempfile::tempdir().unwrap();
    let mut model = HashMap::new();
    let mut rng = Seeded(0x5354_5249_4e47_5342);
    let mut server = Some(Kvd::start(dir.path(), &[]));
    {
        let mut client = server.as_ref().unwrap().client();
        for step in 0..MIDPOINT {
            apply_operation(&mut client, &mut model, &mut rng, step);
        }
        assert_model(&mut client, &model);
    }
    server.take().unwrap().stop();
    let aof = aof_file(dir.path());
    let prefix_len = fs::metadata(&aof).unwrap().len() as usize;
    server = Some(Kvd::start(dir.path(), &[]));
    {
        let mut client = server.as_ref().unwrap().client();
        assert_model(&mut client, &model);
        for step in MIDPOINT..OPERATIONS {
            apply_operation(&mut client, &mut model, &mut rng, step);
        }
        assert_model(&mut client, &model);
    }
    server.take().unwrap().stop();

    let aof = aof_file(dir.path());
    let full = fs::read(&aof).unwrap();
    assert!(
        full.len() > prefix_len,
        "second-half AOF tail must be non-empty"
    );
    let tail = full[prefix_len..].to_vec();
    assert!(
        tail.windows(b"PFADD".len())
            .any(|window| window == b"PFADD"),
        "duplicated AOF tail must include command-form PFADD records"
    );
    OpenOptions::new()
        .append(true)
        .open(&aof)
        .unwrap()
        .write_all(&tail)
        .unwrap();
    server = Some(Kvd::start(dir.path(), &[]));
    {
        let mut client = server.as_ref().unwrap().client();
        assert_model(&mut client, &model);
    }
    server.take().unwrap().stop();
}

#[test]
fn huge_bitmap_and_string_offsets_oom_before_allocating() {
    let dir = tempfile::tempdir().unwrap();
    let server = Kvd::start(
        dir.path(),
        &["--maxmemory", "1mb", "--maxmemory-policy", "noeviction"],
    );
    let mut client = server.client();
    for reply in [
        client.cmd(&["SETBIT", "huge:bit", "800000000", "1"]),
        client.cmd(&["SETRANGE", "huge:string", "100000000", "x"]),
    ] {
        assert!(
            matches!(&reply, Reply::Error(message) if message.starts_with("OOM")),
            "unexpected large-offset reply: {reply:?}"
        );
    }
    assert_eq!(client.cmd(&["GET", "huge:bit"]), Reply::Bulk(None));
    assert_eq!(client.cmd(&["GET", "huge:string"]), Reply::Bulk(None));
    assert_eq!(client.cmd(&["PING"]), Reply::Simple("PONG".into()));
}

#[test]
fn pfcount_cache_update_does_not_append_to_the_aof() {
    let dir = tempfile::tempdir().unwrap();
    let server = Kvd::start(dir.path(), &["--appendfsync", "always"]);
    let mut client = server.client();
    assert_eq!(client.cmd(&["PFADD", "cache:hll", "one"]), Reply::Int(1));
    let aof = aof_file(dir.path());
    let before = fs::metadata(&aof).unwrap().len();
    assert!(matches!(
        client.cmd(&["PFCOUNT", "cache:hll"]),
        Reply::Int(_)
    ));
    let after = fs::metadata(&aof).unwrap().len();
    assert_eq!(before, after);
    let Some(value) = get(&mut client, "cache:hll") else {
        panic!("PFADD did not create an HLL");
    };
    assert_eq!(value[15] & 0x80, 0);
}
