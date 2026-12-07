mod common;

use std::thread;
use std::time::{Duration, Instant};

use common::{Client, Kvd};
use rhcs::resp::Reply;
use rhcs::sentinel::{Endpoint, MonitorConfig, Sentinel, SentinelConfig};
use tokio::sync::watch;

fn text(reply: &Reply) -> Option<String> {
    match reply {
        Reply::Bulk(Some(value)) => Some(String::from_utf8_lossy(value).into_owned()),
        Reply::Simple(value) => Some(value.clone()),
        _ => None,
    }
}

fn master_addr(client: &mut Client) -> Option<(String, u16)> {
    let Reply::Array(Some(values)) =
        client.cmd(&["SENTINEL", "get-master-addr-by-name", "mymaster"])
    else {
        return None;
    };
    let host = text(values.first()?)?;
    let port = text(values.get(1)?)?.parse().ok()?;
    Some((host, port))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_forced_failover_promotes_and_reconfigures_replicas() {
    let leader = Kvd::spawn(None, &[]).expect("leader exited at start");
    let replica_a = Kvd::spawn(
        None,
        &["--replicaof", &format!("127.0.0.1:{}", leader.port)],
    )
    .expect("replica A exited at start");
    let replica_b = Kvd::spawn(
        None,
        &["--replicaof", &format!("127.0.0.1:{}", leader.port)],
    )
    .expect("replica B exited at start");

    let mut config = SentinelConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        ..SentinelConfig::default()
    };
    let mut monitor = MonitorConfig::new("mymaster", Endpoint::new("127.0.0.1", leader.port), 1);
    monitor.down_after_ms = 500;
    monitor.failover_timeout_ms = 5_000;
    config.monitors.push(monitor);
    let sentinel = Sentinel::bind(config).await.unwrap();
    let sentinel_port = sentinel.local_addr().unwrap().port();
    let (stop, stop_rx) = watch::channel(false);
    let task = tokio::spawn(sentinel.run(stop_rx));
    let mut client = Client::connect(sentinel_port).unwrap();
    let initial = ("127.0.0.1".to_string(), leader.port);
    let mut replica_a_client = Kvd::client(&replica_a);
    let mut replica_b_client = Kvd::client(&replica_b);

    let start = Instant::now();
    loop {
        let replicas = client.cmd(&["SENTINEL", "REPLICAS", "mymaster"]);
        if matches!(replicas, Reply::Array(Some(ref values)) if values.len() == 2)
            && replica_a_client.info("master_link_status") == "up"
            && replica_a_client.info("master_sync_in_progress") == "0"
            && replica_b_client.info("master_link_status") == "up"
            && replica_b_client.info("master_sync_in_progress") == "0"
        {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "replicas not discovered"
        );
        thread::sleep(Duration::from_millis(50));
    }

    assert_eq!(master_addr(&mut client), Some(initial.clone()));
    assert_eq!(
        client.cmd(&["SENTINEL", "FAILOVER", "mymaster"]),
        Reply::ok()
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let promoted = loop {
        if let Some(address) = master_addr(&mut client) {
            if address != initial {
                break address;
            }
        }
        assert!(
            Instant::now() < deadline,
            "forced failover did not promote a replica"
        );
        thread::sleep(Duration::from_millis(50));
    };
    assert!(promoted.1 == replica_a.port || promoted.1 == replica_b.port);

    let mut follower = if promoted.1 == replica_a.port {
        Kvd::client(&replica_b)
    } else {
        Kvd::client(&replica_a)
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if follower.info("master_link_status") == "up"
            && follower.info("master_port") == promoted.1.to_string()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "remaining replica did not follow the promoted master"
        );
        thread::sleep(Duration::from_millis(50));
    }

    stop.send(true).unwrap();
    task.await.unwrap().unwrap();
}
