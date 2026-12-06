use std::fs;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use rhcs::persist::Persistence;
use rhcs::store::{SetOpts, Store};

#[tokio::test]
#[ignore = "manual release-mode 1M-key snapshot measurement"]
async fn save_one_million_keys() {
    let dir = std::env::temp_dir().join(format!(
        "rhcs-snapshot-bench-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(Store::new(64));
    let now = Instant::now();
    for i in 0..1_000_000u64 {
        let mut key = [0u8; 16];
        key[..8].copy_from_slice(&i.to_be_bytes());
        key[8..].copy_from_slice(b"kv-snap!");
        let mut value = vec![b'v'; 100];
        value[..8].copy_from_slice(&i.to_be_bytes());
        store
            .set(
                Bytes::copy_from_slice(&key),
                Bytes::from(value),
                SetOpts::default(),
                now,
            )
            .unwrap();
    }

    let persistence = Arc::new(Persistence::open(&dir, &store, false).unwrap());
    let started = Instant::now();
    persistence.begin(store).unwrap().await.unwrap().unwrap();
    let total = started.elapsed();
    println!(
        "snapshot keys=1000000 pause_us={} total_save_ms={:.3} bytes={}",
        persistence.last_pause_us(),
        total.as_secs_f64() * 1000.0,
        persistence.last_bytes()
    );
    fs::remove_dir_all(dir).unwrap();
}
