use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::OnceLock;

use bytes::{Bytes, BytesMut};

use crate::pubsub::PubSub;

const GENERIC: u32 = 1 << 0;
const STRING: u32 = 1 << 1;
const LIST: u32 = 1 << 2;
const SET: u32 = 1 << 3;
const HASH: u32 = 1 << 4;
const ZSET: u32 = 1 << 5;
const EXPIRED: u32 = 1 << 6;
const EVICTED: u32 = 1 << 7;
const STREAM: u32 = 1 << 8;
const MODULE: u32 = 1 << 9;
const KEYMISS: u32 = 1 << 10;
const NEW: u32 = 1 << 11;
const KEYSPACE: u32 = 1 << 12;
const KEYEVENT: u32 = 1 << 13;

const ALL_CLASSES: u32 =
    GENERIC | STRING | LIST | SET | HASH | ZSET | EXPIRED | EVICTED | STREAM | MODULE;

pub const CLASS_GENERIC: u32 = GENERIC;
pub const CLASS_STRING: u32 = STRING;
pub const CLASS_LIST: u32 = LIST;
pub const CLASS_SET: u32 = SET;
pub const CLASS_HASH: u32 = HASH;
pub const CLASS_ZSET: u32 = ZSET;
pub const CLASS_EXPIRED: u32 = EXPIRED;
pub const CLASS_EVICTED: u32 = EVICTED;
pub const CLASS_STREAM: u32 = STREAM;
pub const CLASS_KEYMISS: u32 = KEYMISS;
pub const CLASS_NEW: u32 = NEW;

const INVALID_FLAGS: &str = "Invalid event class character. Use 'Ag$lshzxeKEtmdn'.";

#[derive(Default)]
pub struct KeyspaceEvents {
    flags: AtomicU32,
    pub pubsub: OnceLock<PubSub>,
    total: AtomicU64,
}

impl KeyspaceEvents {
    pub fn parse_flags(value: &[u8]) -> Result<u32, &'static str> {
        let mut flags = 0;
        for byte in value {
            flags |= match byte {
                b'A' => ALL_CLASSES,
                b'g' => GENERIC,
                b'$' => STRING,
                b'l' => LIST,
                b's' => SET,
                b'h' => HASH,
                b'z' => ZSET,
                b'x' => EXPIRED,
                b'e' => EVICTED,
                b't' => STREAM,
                b'm' => KEYMISS,
                b'd' => MODULE,
                b'n' => NEW,
                b'K' => KEYSPACE,
                b'E' => KEYEVENT,
                _ => return Err(INVALID_FLAGS),
            };
        }
        Ok(flags)
    }

    pub fn set_flags(&self, flags: u32) {
        self.flags.store(flags, Relaxed);
    }

    pub fn canonical_flags(&self) -> String {
        let flags = self.flags.load(Relaxed);
        let all_classes = flags & ALL_CLASSES == ALL_CLASSES;
        let mut value = String::new();
        if all_classes {
            value.push('A');
        }
        for (flag, bit) in [
            ('g', GENERIC),
            ('$', STRING),
            ('l', LIST),
            ('s', SET),
            ('h', HASH),
            ('z', ZSET),
            ('x', EXPIRED),
            ('e', EVICTED),
            ('K', KEYSPACE),
            ('E', KEYEVENT),
            ('t', STREAM),
            ('m', KEYMISS),
            ('d', MODULE),
            ('n', NEW),
        ] {
            if flags & bit != 0
                && !(all_classes
                    && matches!(
                        flag,
                        'g' | '$' | 'l' | 's' | 'h' | 'z' | 'x' | 'e' | 't' | 'd' | 'n'
                    ))
            {
                value.push(flag);
            }
        }
        value
    }

    pub fn attach_pubsub(&self, pubsub: PubSub) {
        let _ = self.pubsub.set(pubsub);
    }

    pub fn enabled(&self, class: u32) -> bool {
        self.flags.load(Relaxed) & class != 0
    }

    pub fn emit(&self, class: u32, event: &[u8], key: &[u8]) {
        let flags = self.flags.load(Relaxed);
        if flags & class == 0 {
            return;
        }
        if flags & (KEYSPACE | KEYEVENT) == 0 {
            return;
        }
        let Some(pubsub) = self.pubsub.get() else {
            return;
        };
        if !pubsub.has_active_subscriptions() {
            return;
        }

        if flags & KEYSPACE != 0 {
            publish(pubsub, b"__keyspace@0__:", key, event);
        }
        if flags & KEYEVENT != 0 {
            publish(pubsub, b"__keyevent@0__:", event, key);
        }
        self.total.fetch_add(1, Relaxed);
    }

    pub fn total(&self) -> u64 {
        self.total.load(Relaxed)
    }

    pub fn reset_total(&self) {
        self.total.store(0, Relaxed);
    }
}

fn publish(pubsub: &PubSub, prefix: &[u8], channel_suffix: &[u8], message: &[u8]) {
    let mut channel = BytesMut::with_capacity(prefix.len() + channel_suffix.len());
    channel.extend_from_slice(prefix);
    channel.extend_from_slice(channel_suffix);
    pubsub.publish(&channel.freeze(), &Bytes::copy_from_slice(message));
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use bytes::{Bytes, BytesMut};

    use super::*;
    use crate::resp::{parse_reply, Reply};
    use crate::store::{Eviction, SetOpts, Store};

    fn subscribe(store: &Store, flags: &[u8]) -> (PubSub, crate::pubsub::Session) {
        let pubsub = PubSub::new(256);
        store
            .keyspace_events()
            .set_flags(KeyspaceEvents::parse_flags(flags).unwrap());
        store.keyspace_events().attach_pubsub(pubsub.clone());
        let mut session = pubsub.session();
        session.subscribe_patterns(&[Bytes::from_static(b"__key*__:*")], &mut BytesMut::new());
        (pubsub, session)
    }

    async fn event(session: &mut crate::pubsub::Session) -> Reply {
        let frame = session.recv().await.expect("notification frame");
        let mut input = BytesMut::from(frame.as_ref());
        parse_reply(&mut input).unwrap().expect("complete frame")
    }

    fn notification(key: &str, name: &str, keyspace: bool) -> Reply {
        let channel = if keyspace {
            format!("__keyspace@0__:{key}")
        } else {
            format!("__keyevent@0__:{name}")
        };
        Reply::Array(Some(vec![
            Reply::bulk("pmessage"),
            Reply::bulk("__key*__:*"),
            Reply::bulk(&channel),
            Reply::bulk(if keyspace { name } else { key }),
        ]))
    }

    #[tokio::test]
    async fn lazy_and_active_expiry_each_emit_once() {
        let store = Store::new(2);
        let (_, mut session) = subscribe(&store, b"KEx");
        let now = Instant::now();
        let deadline = now + Duration::from_millis(10);

        store
            .set(
                Bytes::from_static(b"lazy"),
                Bytes::from_static(b"value"),
                SetOpts::default(),
                now,
            )
            .unwrap();
        assert!(store.expire_at(b"lazy", deadline, now));
        assert_eq!(
            store.get_checked(b"lazy", deadline + Duration::from_millis(1)),
            Ok(None)
        );
        assert_eq!(
            event(&mut session).await,
            notification("lazy", "expired", true)
        );
        assert_eq!(
            event(&mut session).await,
            notification("lazy", "expired", false)
        );

        store
            .set(
                Bytes::from_static(b"active"),
                Bytes::from_static(b"value"),
                SetOpts::default(),
                now,
            )
            .unwrap();
        assert!(store.expire_at(b"active", deadline, now));
        assert_eq!(store.sweep(deadline + Duration::from_millis(1), 16), 1);
        assert_eq!(
            store.get_checked(b"active", deadline + Duration::from_millis(1)),
            Ok(None)
        );
        assert_eq!(
            event(&mut session).await,
            notification("active", "expired", true)
        );
        assert_eq!(
            event(&mut session).await,
            notification("active", "expired", false)
        );
        assert_eq!(store.expired_total(), 2);
        assert!(crate::metrics::Metrics::default()
            .render(&store)
            .contains("kv_keyspace_notifications_total 2\n"));
        assert!(
            tokio::time::timeout(Duration::from_millis(10), session.recv())
                .await
                .is_err(),
            "expiry generated a duplicate notification"
        );
    }

    #[tokio::test]
    async fn eviction_notification_count_matches_evicted_keys() {
        let store = Store::with_limits(1, 256, Eviction::AllKeysLru);
        let (_, mut session) = subscribe(&store, b"KEe");
        let now = Instant::now();
        for index in 0..20 {
            let key = Bytes::from(format!("evicted:{index}"));
            store
                .set(key, Bytes::from(vec![b'x'; 64]), SetOpts::default(), now)
                .unwrap();
        }

        let expected = store.evicted_total() as usize;
        assert!(expected > 0, "test workload did not evict any keys");
        for _ in 0..expected {
            let keyspace = event(&mut session).await;
            let keyevent = event(&mut session).await;
            let Reply::Array(Some(parts)) = keyspace else {
                panic!("unexpected keyspace frame: {keyspace:?}");
            };
            assert_eq!(parts[0], Reply::bulk("pmessage"));
            assert_eq!(parts[1], Reply::bulk("__key*__:*"));
            assert!(
                matches!(&parts[2], Reply::Bulk(Some(channel)) if channel.starts_with(b"__keyspace@0__:"))
            );
            assert_eq!(parts[3], Reply::bulk("evicted"));

            let Reply::Array(Some(parts)) = keyevent else {
                panic!("unexpected keyevent frame: {keyevent:?}");
            };
            assert_eq!(parts[0], Reply::bulk("pmessage"));
            assert_eq!(parts[1], Reply::bulk("__key*__:*"));
            assert_eq!(parts[2], Reply::bulk("__keyevent@0__:evicted"));
            assert!(matches!(&parts[3], Reply::Bulk(Some(key)) if key.starts_with(b"evicted:")));
        }
        assert_eq!(store.keyspace_notifications_total(), expected as u64);
    }
}
