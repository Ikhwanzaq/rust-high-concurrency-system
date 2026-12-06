mod common;

use std::time::Duration;

use common::Kvd;
use rhcs::resp::Reply;
use tempfile::tempdir;

fn subscribed(kind: &str, name: Option<&str>, count: i64) -> Reply {
    Reply::Array(Some(vec![
        Reply::bulk(kind),
        name.map_or(Reply::Bulk(None), Reply::bulk),
        Reply::Int(count),
    ]))
}

fn message(channel: &str, value: &str) -> Reply {
    Reply::Array(Some(vec![
        Reply::bulk("message"),
        Reply::bulk(channel),
        Reply::bulk(value),
    ]))
}

#[test]
fn subscribe_publish_preserves_per_publisher_order() {
    let server = Kvd::spawn(None, &[]).unwrap();
    let mut subscriber = server.client();
    let mut publisher = server.client();

    subscriber.send(&[&["SUBSCRIBE", "orders"]]).unwrap();
    assert_eq!(
        subscriber.read(),
        Some(subscribed("subscribe", Some("orders"), 1))
    );
    for value in ["one", "two", "three"] {
        assert_eq!(publisher.cmd(&["PUBLISH", "orders", value]), Reply::Int(1));
        assert_eq!(subscriber.read(), Some(message("orders", value)));
    }
}

#[test]
fn channel_and_pattern_subscriptions_receive_both_events() {
    let server = Kvd::spawn(None, &[]).unwrap();
    let mut subscriber = server.client();
    let mut publisher = server.client();

    subscriber.send(&[&["SUBSCRIBE", "orders"]]).unwrap();
    assert_eq!(
        subscriber.read(),
        Some(subscribed("subscribe", Some("orders"), 1))
    );
    subscriber.send(&[&["PSUBSCRIBE", "ord*"]]).unwrap();
    assert_eq!(
        subscriber.read(),
        Some(subscribed("psubscribe", Some("ord*"), 2))
    );
    assert_eq!(
        publisher.cmd(&["PUBLISH", "orders", "filled"]),
        Reply::Int(2)
    );
    assert_eq!(subscriber.read(), Some(message("orders", "filled")));
    assert_eq!(
        subscriber.read(),
        Some(Reply::Array(Some(vec![
            Reply::bulk("pmessage"),
            Reply::bulk("ord*"),
            Reply::bulk("orders"),
            Reply::bulk("filled"),
        ])))
    );
}

#[test]
fn unsubscribe_all_returns_to_normal_command_mode() {
    let server = Kvd::spawn(None, &[]).unwrap();
    let mut client = server.client();

    client.send(&[&["SUBSCRIBE", "a", "b"]]).unwrap();
    assert_eq!(client.read(), Some(subscribed("subscribe", Some("a"), 1)));
    assert_eq!(client.read(), Some(subscribed("subscribe", Some("b"), 2)));
    client.send(&[&["UNSUBSCRIBE"]]).unwrap();
    assert_eq!(client.read(), Some(subscribed("unsubscribe", Some("a"), 1)));
    assert_eq!(client.read(), Some(subscribed("unsubscribe", Some("b"), 0)));
    assert_eq!(client.cmd(&["GET", "missing"]), Reply::Bulk(None));

    assert_eq!(
        client.cmd(&["UNSUBSCRIBE"]),
        subscribed("unsubscribe", None, 0)
    );
}

#[test]
fn subscribed_mode_restricts_commands_and_supports_ping_reset() {
    let server = Kvd::spawn(None, &[]).unwrap();
    let mut client = server.client();

    client.send(&[&["SUBSCRIBE", "events"]]).unwrap();
    assert_eq!(
        client.read(),
        Some(subscribed("subscribe", Some("events"), 1))
    );
    assert_eq!(
        client.cmd(&["GET", "key"]),
        Reply::Error("ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context".into())
    );
    assert_eq!(
        client.cmd(&["PING", "hello"]),
        Reply::Array(Some(vec![Reply::bulk("pong"), Reply::bulk("hello")]))
    );
    assert_eq!(client.cmd(&["RESET"]), Reply::Simple("RESET".into()));
    assert_eq!(client.cmd(&["PING"]), Reply::Simple("PONG".into()));
}

#[test]
fn subscribe_inside_multi_enters_subscribed_mode_after_exec() {
    let server = Kvd::spawn(None, &[]).unwrap();
    let mut subscriber = server.client();
    let mut publisher = server.client();

    assert_eq!(subscriber.cmd(&["MULTI"]), Reply::ok());
    assert_eq!(
        subscriber.cmd(&["SUBSCRIBE", "multi"]),
        Reply::Simple("QUEUED".into())
    );
    assert_eq!(
        subscriber.cmd(&["EXEC"]),
        Reply::Array(Some(vec![subscribed("subscribe", Some("multi"), 1)]))
    );
    assert_eq!(
        subscriber.cmd(&["GET", "key"]),
        Reply::Error("ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context".into())
    );
    assert_eq!(
        publisher.cmd(&["PUBLISH", "multi", "delivered"]),
        Reply::Int(1)
    );
    assert_eq!(subscriber.read(), Some(message("multi", "delivered")));
}

#[test]
fn blocking_commands_are_restricted_while_subscribed() {
    let server = Kvd::spawn(None, &[]).unwrap();
    let mut client = server.client();
    client.send(&[&["SUBSCRIBE", "blocked"]]).unwrap();
    assert_eq!(
        client.read(),
        Some(subscribed("subscribe", Some("blocked"), 1))
    );

    for command in [
        &["BLPOP", "list", "0"][..],
        &["BZPOPMIN", "zset", "0"][..],
        &["XREAD", "BLOCK", "0", "STREAMS", "stream", "$"][..],
    ] {
        let name = command[0].to_ascii_lowercase();
        assert_eq!(
            client.cmd(command),
            Reply::Error(format!(
                "ERR Can't execute '{name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
            ))
        );
    }
}

#[test]
fn cluster_pubsub_is_node_local() {
    let dir_a = tempdir().unwrap();
    let dir_b = tempdir().unwrap();
    let node_a = Kvd::spawn(Some(dir_a.path()), &["--cluster-enabled"]).unwrap();
    let node_b = Kvd::spawn(Some(dir_b.path()), &["--cluster-enabled"]).unwrap();
    let mut subscriber_a = node_a.client();
    let mut subscriber_b = node_b.client();
    let mut publisher = node_a.client();

    for subscriber in [&mut subscriber_a, &mut subscriber_b] {
        subscriber.send(&[&["SUBSCRIBE", "cluster-local"]]).unwrap();
        assert_eq!(
            subscriber.read(),
            Some(subscribed("subscribe", Some("cluster-local"), 1))
        );
    }

    assert_eq!(
        publisher.cmd(&["PUBLISH", "cluster-local", "local"]),
        Reply::Int(1)
    );
    assert_eq!(subscriber_a.read(), Some(message("cluster-local", "local")));
    subscriber_b
        .s
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    assert_eq!(subscriber_b.read(), None);
}

#[test]
fn pubsub_metadata_counts_active_subscriptions() {
    let server = Kvd::spawn(None, &[]).unwrap();
    let mut subscriber = server.client();
    let mut observer = server.client();

    subscriber.send(&[&["SUBSCRIBE", "a", "b"]]).unwrap();
    assert_eq!(
        subscriber.read(),
        Some(subscribed("subscribe", Some("a"), 1))
    );
    assert_eq!(
        subscriber.read(),
        Some(subscribed("subscribe", Some("b"), 2))
    );
    subscriber.send(&[&["PSUBSCRIBE", "a*"]]).unwrap();
    assert_eq!(
        subscriber.read(),
        Some(subscribed("psubscribe", Some("a*"), 3))
    );

    assert_eq!(
        observer.cmd(&["PUBSUB", "CHANNELS", "a*"]),
        Reply::Array(Some(vec![Reply::bulk("a")]))
    );
    assert_eq!(
        observer.cmd(&["PUBSUB", "NUMSUB", "a", "missing"]),
        Reply::Array(Some(vec![
            Reply::bulk("a"),
            Reply::Int(1),
            Reply::bulk("missing"),
            Reply::Int(0),
        ]))
    );
    assert_eq!(observer.cmd(&["PUBSUB", "NUMPAT"]), Reply::Int(1));
}

#[test]
fn publish_on_a_follower_is_local_and_allowed() {
    let leader = Kvd::spawn(None, &[]).unwrap();
    let address = format!("127.0.0.1:{}", leader.port);
    let follower = Kvd::spawn(None, &["--replicaof", &address]).unwrap();
    let mut leader_subscriber = leader.client();
    let mut follower_subscriber = follower.client();
    let mut publisher = follower.client();

    leader_subscriber.send(&[&["SUBSCRIBE", "local"]]).unwrap();
    assert_eq!(
        leader_subscriber.read(),
        Some(subscribed("subscribe", Some("local"), 1))
    );
    follower_subscriber
        .send(&[&["SUBSCRIBE", "local"]])
        .unwrap();
    assert_eq!(
        follower_subscriber.read(),
        Some(subscribed("subscribe", Some("local"), 1))
    );
    assert_eq!(
        publisher.cmd(&["PUBLISH", "local", "follower"]),
        Reply::Int(1)
    );
    assert_eq!(
        follower_subscriber.read(),
        Some(message("local", "follower"))
    );

    leader_subscriber
        .s
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    assert_eq!(leader_subscriber.read(), None);
}
