mod common;

use std::thread;
use std::time::{Duration, Instant};

use common::{Client, Kvd};
use rhcs::resp::Reply;
use tempfile::tempdir;

const PATTERN: &str = "__key*__:*";

fn subscribe(client: &mut Client, resp3: bool) {
    if resp3 {
        assert!(matches!(client.cmd(&["HELLO", "3"]), Reply::Map(_)));
    }
    let reply = client.cmd(&["PSUBSCRIBE", PATTERN]);
    let expected = vec![
        Reply::bulk("psubscribe"),
        Reply::bulk(PATTERN),
        Reply::Int(1),
    ];
    assert_eq!(
        reply,
        if resp3 {
            Reply::Push(expected)
        } else {
            Reply::Array(Some(expected))
        }
    );
}

fn event(key: &str, name: &str, keyspace: bool, resp3: bool) -> Reply {
    let channel = if keyspace {
        format!("__keyspace@0__:{key}")
    } else {
        format!("__keyevent@0__:{name}")
    };
    let parts = vec![
        Reply::bulk("pmessage"),
        Reply::bulk(PATTERN),
        Reply::bulk(&channel),
        Reply::bulk(if keyspace { name } else { key }),
    ];
    if resp3 {
        Reply::Push(parts)
    } else {
        Reply::Array(Some(parts))
    }
}

fn expect_event(client: &mut Client, key: &str, name: &str, resp3: bool) {
    assert_eq!(client.read(), Some(event(key, name, true, resp3)));
    assert_eq!(client.read(), Some(event(key, name, false, resp3)));
}

fn expect_no_event(client: &mut Client) {
    client
        .s
        .set_read_timeout(Some(Duration::from_millis(30)))
        .unwrap();
    assert_eq!(client.read(), None, "unexpected keyspace notification");
    client
        .s
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
}

#[test]
fn notifications_preserve_command_transaction_and_lua_order() {
    let server = Kvd::spawn(None, &["--notify-keyspace-events", "KEAmn"]).unwrap();
    let mut subscriber = server.client();
    let mut client = server.client();
    subscribe(&mut subscriber, false);

    assert_eq!(client.cmd(&["SET", "notify:string", "one"]), Reply::ok());
    expect_event(&mut subscriber, "notify:string", "new", false);
    expect_event(&mut subscriber, "notify:string", "set", false);

    assert_eq!(
        client.cmd(&["SET", "notify:string", "ignored", "NX"]),
        Reply::Bulk(None)
    );
    expect_no_event(&mut subscriber);

    assert_eq!(client.cmd(&["GET", "notify:missing"]), Reply::Bulk(None));
    expect_event(&mut subscriber, "notify:missing", "keymiss", false);

    assert_eq!(client.cmd(&["MULTI"]), Reply::ok());
    assert_eq!(
        client.cmd(&["SET", "notify:txn", "one"]),
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        client.cmd(&["INCR", "notify:txn-counter"]),
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        client.cmd(&["EXEC"]),
        Reply::Array(Some(vec![Reply::ok(), Reply::Int(1)]))
    );
    expect_event(&mut subscriber, "notify:txn", "new", false);
    expect_event(&mut subscriber, "notify:txn", "set", false);
    expect_event(&mut subscriber, "notify:txn-counter", "new", false);
    expect_event(&mut subscriber, "notify:txn-counter", "incrby", false);

    let script = "redis.call('SET', KEYS[1], ARGV[1]); redis.call('INCR', KEYS[2]); return 1";
    assert_eq!(
        client.cmd(&[
            "EVAL",
            script,
            "2",
            "notify:lua-string",
            "notify:lua-counter",
            "value",
        ]),
        Reply::Int(1)
    );
    expect_event(&mut subscriber, "notify:lua-string", "new", false);
    expect_event(&mut subscriber, "notify:lua-string", "set", false);
    expect_event(&mut subscriber, "notify:lua-counter", "new", false);
    expect_event(&mut subscriber, "notify:lua-counter", "incrby", false);

    let Reply::Bulk(Some(info)) = client.cmd(&["INFO"]) else {
        panic!("INFO did not return a bulk reply");
    };
    assert!(
        String::from_utf8_lossy(&info).contains("keyspace_notifications_total:11\r\n"),
        "INFO omitted the notification counter"
    );
}

#[test]
fn notifications_are_resp3_push_frames() {
    let server = Kvd::spawn(None, &["--notify-keyspace-events", "KEA"]).unwrap();
    let mut subscriber = server.client();
    let mut client = server.client();
    subscribe(&mut subscriber, true);

    assert_eq!(client.cmd(&["SET", "notify:resp3", "value"]), Reply::ok());
    expect_event(&mut subscriber, "notify:resp3", "set", true);
}

#[test]
fn replica_and_aof_recovery_emit_no_notifications() {
    let leader = Kvd::spawn(None, &[]).unwrap();
    let replicaof = format!("127.0.0.1:{}", leader.port);
    let replica = Kvd::spawn(
        None,
        &["--notify-keyspace-events", "KEA", "--replicaof", &replicaof],
    )
    .unwrap();
    let mut leader_client = leader.client();
    let mut replica_client = replica.client();
    let deadline = Instant::now() + Duration::from_secs(10);
    while replica_client.info("master_link_status") != "up" {
        assert!(Instant::now() < deadline, "replica link did not come up");
        thread::sleep(Duration::from_millis(10));
    }
    let mut subscriber = replica.client();
    subscribe(&mut subscriber, false);

    assert_eq!(
        leader_client.cmd(&["SET", "notify:replicated", "value"]),
        Reply::ok()
    );
    assert_eq!(leader_client.cmd(&["WAIT", "1", "5000"]), Reply::Int(1));
    assert_eq!(
        replica_client.cmd(&["GET", "notify:replicated"]),
        Reply::bulk("value")
    );
    expect_no_event(&mut subscriber);

    drop(subscriber);
    drop(replica_client);
    drop(leader_client);
    drop(replica);
    drop(leader);

    let dir = tempdir().unwrap();
    let server = Kvd::start(
        dir.path(),
        &["--appendonly", "yes", "--notify-keyspace-events", "KEA"],
    );
    let mut client = server.client();
    assert_eq!(
        client.cmd(&["SET", "notify:recovered", "value"]),
        Reply::ok()
    );
    drop(client);
    server.stop();

    let restarted = Kvd::start(
        dir.path(),
        &["--appendonly", "yes", "--notify-keyspace-events", "KEA"],
    );
    let mut subscriber = restarted.client();
    let mut client = restarted.client();
    subscribe(&mut subscriber, false);
    assert_eq!(
        client.cmd(&["GET", "notify:recovered"]),
        Reply::bulk("value")
    );
    expect_no_event(&mut subscriber);
}

#[test]
fn slow_notification_subscriber_does_not_stall_writers() {
    let server = Kvd::spawn(None, &["--notify-keyspace-events", "KEA"]).unwrap();
    let mut subscriber = server.client();
    subscribe(&mut subscriber, false);
    let mut publisher = server.client();

    let commands = (0..20_000)
        .map(|index| {
            vec![
                "SET".to_string(),
                format!("notify:slow:{index}"),
                "value".to_string(),
            ]
        })
        .collect::<Vec<_>>();
    let borrowed = commands
        .iter()
        .map(|command| command.iter().map(String::as_str).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let refs = borrowed.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let start = Instant::now();
    publisher.send(&refs).unwrap();
    for _ in &commands {
        assert_eq!(publisher.read(), Some(Reply::ok()));
    }
    assert!(
        start.elapsed() < Duration::from_secs(10),
        "slow subscriber stalled the writer for {:?}",
        start.elapsed()
    );

    assert_eq!(publisher.cmd(&["PUBSUB", "NUMPAT"]), Reply::Int(0));
}
