mod common;

use std::thread;
use std::time::{Duration, Instant};
use std::{collections::BTreeMap, net::TcpListener as StdTcpListener, path::PathBuf};

use common::{Client, Kvd};
use rhcs::resp::Reply;
use rhcs::sentinel::{Endpoint, MonitorConfig, Sentinel, SentinelConfig};
use tokio::sync::watch;
use tokio::task::JoinHandle;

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

fn master_fields(client: &mut Client) -> BTreeMap<String, String> {
    let Reply::Array(Some(values)) = client.cmd(&["SENTINEL", "MASTER", "mymaster"]) else {
        panic!("SENTINEL MASTER did not return an array");
    };
    values
        .chunks_exact(2)
        .filter_map(|pair| Some((text(&pair[0])?, text(&pair[1])?)))
        .collect()
}

fn reserve_ports(count: usize) -> Vec<u16> {
    let listeners = (0..count)
        .map(|_| StdTcpListener::bind(("127.0.0.1", 0)).unwrap())
        .collect::<Vec<_>>();
    listeners
        .iter()
        .map(|listener| listener.local_addr().unwrap().port())
        .collect()
}

struct RunningSentinel {
    port: u16,
    config_path: PathBuf,
    stop: Option<watch::Sender<bool>>,
    task: Option<JoinHandle<std::io::Result<()>>>,
}

struct RunningSentinels {
    nodes: Vec<RunningSentinel>,
    _directories: Vec<tempfile::TempDir>,
}

impl RunningSentinels {
    async fn start(
        masters: [Endpoint; 3],
        quorum: usize,
        down_after_ms: u64,
        failover_timeout_ms: u64,
    ) -> RunningSentinels {
        let ports = reserve_ports(3);
        let peer_endpoints = ports
            .iter()
            .map(|port| Endpoint::new("127.0.0.1", *port))
            .collect::<Vec<_>>();
        let directories = (0..3)
            .map(|_| tempfile::tempdir().unwrap())
            .collect::<Vec<_>>();
        let mut nodes = Vec::with_capacity(3);
        for index in 0..3 {
            let config_path = directories[index].path().join("sentinel.conf");
            let peers = peer_endpoints
                .iter()
                .enumerate()
                .filter(|(peer_index, _)| *peer_index != index)
                .map(|(_, endpoint)| endpoint.clone())
                .collect();
            let mut config = SentinelConfig {
                bind: format!("127.0.0.1:{}", ports[index]).parse().unwrap(),
                announce_ip: Some("127.0.0.1".into()),
                config_file: Some(config_path.clone()),
                peers,
                ..SentinelConfig::default()
            };
            let mut monitor = MonitorConfig::new("mymaster", masters[index].clone(), quorum);
            monitor.down_after_ms = down_after_ms;
            monitor.failover_timeout_ms = failover_timeout_ms;
            config.monitors.push(monitor);
            let sentinel = Sentinel::bind(config).await.unwrap();
            let (stop, stop_rx) = watch::channel(false);
            let task = tokio::spawn(sentinel.run(stop_rx));
            nodes.push(RunningSentinel {
                port: ports[index],
                config_path,
                stop: Some(stop),
                task: Some(task),
            });
        }
        RunningSentinels {
            nodes,
            _directories: directories,
        }
    }

    fn master_addr(&self, index: usize) -> Option<(String, u16)> {
        let mut client = Client::connect(self.nodes[index].port).ok()?;
        master_addr(&mut client)
    }

    fn current_epoch(&self, index: usize) -> u64 {
        SentinelConfig::load(&self.nodes[index].config_path)
            .unwrap()
            .current_epoch
    }

    fn vote_states(&self) -> Vec<(u64, u64, String)> {
        self.nodes
            .iter()
            .map(|node| {
                let config = SentinelConfig::load(&node.config_path).unwrap();
                let monitor = &config.monitors[0];
                (
                    config.current_epoch,
                    monitor.last_vote_epoch,
                    monitor.last_vote_run_id.clone(),
                )
            })
            .collect()
    }

    async fn stop_node(&mut self, index: usize) {
        let node = &mut self.nodes[index];
        if let Some(stop) = node.stop.take() {
            let _ = stop.send(true);
        }
        if let Some(task) = node.task.take() {
            task.await.unwrap().unwrap();
        }
    }

    async fn stop_all(&mut self) {
        for index in 0..self.nodes.len() {
            self.stop_node(index).await;
        }
    }
}

fn sentinel_flags(node: &RunningSentinel) -> Vec<String> {
    let mut client = Client::connect(node.port).expect("connect to sentinel");
    master_fields(&mut client)["flags"]
        .split(',')
        .map(str::to_string)
        .collect()
}

fn wait_for_sentinel_replicas(sentinels: &RunningSentinels, expected: [usize; 3]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let ready = sentinels.nodes.iter().enumerate().all(|(index, node)| {
            let Ok(mut client) = Client::connect(node.port) else {
                return false;
            };
            let fields = master_fields(&mut client);
            let expected_sentinels = "2";
            if fields.get("num-other-sentinels").map(String::as_str) != Some(expected_sentinels) {
                return false;
            }
            matches!(
                client.cmd(&["SENTINEL", "REPLICAS", "mymaster"]),
                Reply::Array(Some(ref replicas)) if replicas.len() == expected[index]
            )
        });
        if ready {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "sentinels did not discover peers and expected replicas"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn wait_for_replica_links(replicas: [&Kvd; 2], master_port: u16) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let ready = replicas.iter().all(|replica| {
            let mut client = replica.client();
            client.info("master_link_status") == "up"
                && client.info("master_sync_in_progress") == "0"
                && client.info("master_port") == master_port.to_string()
        });
        if ready {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "replicas did not synchronize with master"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn replica_state(replica: &Kvd) -> String {
    let mut client = replica.client();
    let role = client.info("role");
    if role == "slave" {
        format!(
            "{}:slave->{}:{}",
            replica.port,
            client.info("master_port"),
            client.info("master_link_status")
        )
    } else {
        format!("{}:{role}", replica.port)
    }
}

fn wait_for_flag(node: &RunningSentinel, flag: &str, timeout: Duration) -> Vec<String> {
    let deadline = Instant::now() + timeout;
    loop {
        let flags = sentinel_flags(node);
        if flags.iter().any(|value| value == flag) {
            return flags;
        }
        assert!(
            Instant::now() < deadline,
            "Sentinel did not report {flag}; flags={flags:?}"
        );
        thread::sleep(Duration::from_millis(50));
    }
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn minority_sentinel_down_report_does_not_trigger_failover() {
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
    let master = Endpoint::new("127.0.0.1", leader.port);
    let dead_proxy = Endpoint::new("127.0.0.1", reserve_ports(1)[0]);
    let mut sentinels =
        RunningSentinels::start([dead_proxy, master.clone(), master.clone()], 2, 300, 5_000).await;
    wait_for_sentinel_replicas(&sentinels, [0, 2, 2]);
    wait_for_replica_links([&replica_a, &replica_b], leader.port);

    let initial_addrs = (0..3)
        .map(|index| sentinels.master_addr(index).unwrap())
        .collect::<Vec<_>>();
    let initial_epochs = (0..3)
        .map(|index| sentinels.current_epoch(index))
        .collect::<Vec<_>>();

    wait_for_flag(&sentinels.nodes[0], "s_down", Duration::from_secs(5));
    thread::sleep(Duration::from_millis(2_200));
    let isolated_flags = sentinel_flags(&sentinels.nodes[0]);
    assert!(isolated_flags.iter().any(|flag| flag == "s_down"));
    assert!(!isolated_flags.iter().any(|flag| flag == "o_down"));
    for index in 0..3 {
        assert_eq!(
            sentinels.master_addr(index),
            Some(initial_addrs[index].clone())
        );
        assert_eq!(sentinels.current_epoch(index), initial_epochs[index]);
    }
    for node in &sentinels.nodes[1..] {
        let flags = sentinel_flags(node);
        assert!(!flags
            .iter()
            .any(|flag| flag == "s_down" || flag == "o_down"));
    }

    sentinels.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_live_sentinel_cannot_failover_without_vote_majority() {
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
    let master = Endpoint::new("127.0.0.1", leader.port);
    let mut sentinels = RunningSentinels::start(
        [master.clone(), master.clone(), master.clone()],
        1,
        300,
        10_000,
    )
    .await;
    wait_for_sentinel_replicas(&sentinels, [2, 2, 2]);
    wait_for_replica_links([&replica_a, &replica_b], leader.port);
    let initial_addr = sentinels.master_addr(0).unwrap();

    let down_at = Instant::now();
    leader.kill9();
    sentinels.stop_node(1).await;
    sentinels.stop_node(2).await;
    let flags = wait_for_flag(&sentinels.nodes[0], "o_down", Duration::from_secs(6));
    assert!(flags.iter().any(|flag| flag == "s_down"));
    let deadline = down_at + Duration::from_millis(2_500);
    if Instant::now() < deadline {
        thread::sleep(deadline - Instant::now());
    }

    assert_eq!(sentinels.master_addr(0), Some(initial_addr));
    assert_eq!(replica_a.client().info("role"), "slave");
    assert_eq!(replica_b.client().info("role"), "slave");
    sentinels.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn automatic_failover_increments_epoch_once_reconfigures_replicas_and_demotes_old_master() {
    let master_dir = tempfile::tempdir().unwrap();
    let leader = Kvd::spawn(Some(master_dir.path()), &[]).expect("leader exited at start");
    let old_master_port = leader.port;
    let replica_a = Kvd::spawn(
        None,
        &["--replicaof", &format!("127.0.0.1:{old_master_port}")],
    )
    .expect("replica A exited at start");
    let replica_b = Kvd::spawn(
        None,
        &["--replicaof", &format!("127.0.0.1:{old_master_port}")],
    )
    .expect("replica B exited at start");
    let master = Endpoint::new("127.0.0.1", old_master_port);
    let mut sentinels =
        RunningSentinels::start([master.clone(), master.clone(), master], 2, 300, 60_000).await;
    wait_for_sentinel_replicas(&sentinels, [2, 2, 2]);
    wait_for_replica_links([&replica_a, &replica_b], old_master_port);
    let initial_epochs = (0..3)
        .map(|index| sentinels.current_epoch(index))
        .collect::<Vec<_>>();
    let initial_addrs = (0..3)
        .map(|index| sentinels.master_addr(index).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(initial_epochs, [0; 3]);
    assert!(initial_addrs
        .iter()
        .all(|address| *address == initial_addrs[0]));

    let failure_started = Instant::now();
    leader.kill9();
    let expected_epoch = initial_epochs[0] + 1;
    let deadline = failure_started + Duration::from_secs(10);
    let promoted = loop {
        let addresses = (0..3)
            .map(|index| sentinels.master_addr(index))
            .collect::<Vec<_>>();
        let epochs = (0..3)
            .map(|index| sentinels.current_epoch(index))
            .collect::<Vec<_>>();
        assert!(
            epochs.iter().all(|epoch| *epoch <= expected_epoch),
            "automatic failover advanced beyond one epoch: addresses={addresses:?}, epochs={epochs:?}"
        );
        if let [Some(first), Some(second), Some(third)] = addresses.as_slice() {
            if first == second
                && second == third
                && (first.1 == replica_a.port || first.1 == replica_b.port)
                && epochs.iter().all(|epoch| *epoch == expected_epoch)
            {
                let replica_a_role = replica_a.client().info("role");
                let replica_b_role = replica_b.client().info("role");
                let roles = [replica_a_role.as_str(), replica_b_role.as_str()];
                if roles.iter().filter(|role| **role == "master").count() == 1 {
                    let follower = if first.1 == replica_a.port {
                        &replica_b
                    } else {
                        &replica_a
                    };
                    if follower.client().info("role") == "slave"
                        && follower.client().info("master_port") == first.1.to_string()
                    {
                        break first.clone();
                    }
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "automatic failover did not converge: addresses={addresses:?}, epochs={epochs:?}, votes={:?}, flags={:?}, old_master_port={old_master_port}, replica_states=[{}, {}]",
            sentinels.vote_states(),
            sentinels
                .nodes
                .iter()
                .map(sentinel_flags)
                .collect::<Vec<_>>(),
            replica_state(&replica_a),
            replica_state(&replica_b)
        );
        thread::sleep(Duration::from_millis(50));
    };
    assert!(
        failure_started.elapsed() <= Duration::from_millis(2_300),
        "automatic failover took more than down-after plus about two seconds"
    );
    assert_ne!(promoted, initial_addrs[0]);
    assert_eq!(
        (0..3)
            .map(|index| sentinels.current_epoch(index))
            .collect::<Vec<_>>(),
        initial_epochs
            .iter()
            .map(|epoch| epoch + 1)
            .collect::<Vec<_>>()
    );

    let old_master = Kvd::spawn_at(Some(master_dir.path()), old_master_port, &[])
        .expect("old master did not restart");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut client = old_master.client();
        if client.info("role") == "slave"
            && client.info("master_host") == promoted.0
            && client.info("master_port") == promoted.1.to_string()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "restarted old master did not rejoin as a replica"
        );
        thread::sleep(Duration::from_millis(50));
    }

    let master_roles = [
        replica_a.client().info("role"),
        replica_b.client().info("role"),
        old_master.client().info("role"),
    ]
    .iter()
    .filter(|role| role.as_str() == "master")
    .count();
    assert_eq!(master_roles, 1, "expected exactly one promoted master");
    assert!((0..3).all(|index| sentinels.master_addr(index) == Some(promoted.clone())));
    sentinels.stop_all().await;
}
