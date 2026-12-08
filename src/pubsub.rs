//! Node-local Redis Pub/Sub with bounded per-connection delivery queues.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use parking_lot::RwLock;
use tokio::sync::{mpsc, watch};

use crate::resp;

#[derive(Clone)]
pub struct PubSub {
    inner: Arc<Inner>,
}

struct Inner {
    buffer_size: usize,
    next_id: AtomicU64,
    active_subscriptions: AtomicUsize,
    channel_count: AtomicUsize,
    pattern_count: AtomicUsize,
    messages: AtomicU64,
    dropped_clients: AtomicU64,
    channels: RwLock<HashMap<Bytes, HashMap<u64, Arc<Endpoint>>>>,
    patterns: RwLock<Vec<(Bytes, u64, Arc<Endpoint>)>>,
}

struct Endpoint {
    id: u64,
    tx: mpsc::Sender<Bytes>,
    disconnect: watch::Sender<bool>,
    closed: AtomicBool,
    protocol: AtomicU8,
}

pub struct Session {
    inner: Arc<Inner>,
    id: u64,
    endpoint: Option<Arc<Endpoint>>,
    rx: Option<mpsc::Receiver<Bytes>>,
    disconnect: Option<watch::Receiver<bool>>,
    channels: Vec<Bytes>,
    patterns: Vec<Bytes>,
    protocol: resp::Protocol,
}

impl PubSub {
    pub fn new(buffer_size: usize) -> PubSub {
        assert!(buffer_size > 0, "pubsub buffer must be nonzero");
        PubSub {
            inner: Arc::new(Inner {
                buffer_size,
                next_id: AtomicU64::new(1),
                active_subscriptions: AtomicUsize::new(0),
                channel_count: AtomicUsize::new(0),
                pattern_count: AtomicUsize::new(0),
                messages: AtomicU64::new(0),
                dropped_clients: AtomicU64::new(0),
                channels: RwLock::new(HashMap::new()),
                patterns: RwLock::new(Vec::new()),
            }),
        }
    }

    pub fn session(&self) -> Session {
        self.session_with_id(self.inner.next_id.fetch_add(1, Relaxed))
    }

    pub fn session_with_id(&self, id: u64) -> Session {
        Session {
            inner: self.inner.clone(),
            id,
            endpoint: None,
            rx: None,
            disconnect: None,
            channels: Vec::new(),
            patterns: Vec::new(),
            protocol: resp::Protocol::Resp2,
        }
    }

    pub fn publish_invalidation_to(&self, client_id: u64, keys: &[Bytes], all: bool) {
        let endpoint = self
            .inner
            .channels
            .read()
            .get(b"__redis__:invalidate".as_slice())
            .and_then(|subscribers| subscribers.get(&client_id))
            .cloned();
        let Some(endpoint) = endpoint else {
            return;
        };
        let mut frame = BytesMut::new();
        resp::array_len(&mut frame, 3);
        resp::bulk(&mut frame, b"message");
        resp::bulk(&mut frame, b"__redis__:invalidate");
        if all {
            resp::null_array(&mut frame);
        } else {
            resp::array_len(&mut frame, keys.len());
            for key in keys {
                resp::bulk(&mut frame, key);
            }
        }
        self.deliver(&endpoint, frame.freeze());
    }

    pub fn publish(&self, channel: &Bytes, message: &Bytes) -> usize {
        if self.inner.active_subscriptions.load(Relaxed) == 0 {
            return 0;
        }

        let (direct, patterns) = {
            let channels = self.inner.channels.read();
            let patterns = self.inner.patterns.read();
            let direct = channels
                .get(channel)
                .map(|subscribers| subscribers.values().cloned().collect::<Vec<_>>())
                .unwrap_or_default();
            let patterns = patterns
                .iter()
                .filter(|(pattern, _, _)| glob_match(pattern, channel))
                .map(|(pattern, _, endpoint)| (pattern.clone(), endpoint.clone()))
                .collect::<Vec<_>>();
            (direct, patterns)
        };

        let direct_message = (!direct.is_empty()).then(|| event(b"message", &[channel, message]));
        let mut accepted = 0;
        if let Some(event) = direct_message {
            for endpoint in direct {
                accepted += self.deliver(&endpoint, event.clone()) as usize;
            }
        }
        for (pattern, endpoint) in patterns {
            let event = event(b"pmessage", &[&pattern, channel, message]);
            accepted += self.deliver(&endpoint, event) as usize;
        }
        self.inner.messages.fetch_add(accepted as u64, Relaxed);
        accepted
    }

    pub fn has_active_subscriptions(&self) -> bool {
        self.inner.active_subscriptions.load(Relaxed) != 0
    }

    pub fn channels(&self, pattern: Option<&Bytes>) -> Vec<Bytes> {
        if self.inner.active_subscriptions.load(Relaxed) == 0 {
            return Vec::new();
        }
        let mut channels = self
            .inner
            .channels
            .read()
            .keys()
            .filter(|channel| pattern.map_or(true, |p| glob_match(p, channel)))
            .cloned()
            .collect::<Vec<_>>();
        channels.sort();
        channels
    }

    pub fn numsub(&self, channels: &[Bytes]) -> Vec<(Bytes, usize)> {
        if self.inner.active_subscriptions.load(Relaxed) == 0 {
            return channels.iter().cloned().map(|c| (c, 0)).collect();
        }
        let registry = self.inner.channels.read();
        channels
            .iter()
            .map(|channel| {
                (
                    channel.clone(),
                    registry.get(channel).map_or(0, HashMap::len),
                )
            })
            .collect()
    }

    pub fn numpat(&self) -> usize {
        self.inner.pattern_count.load(Relaxed)
    }

    pub fn counts(&self) -> (usize, usize) {
        (
            self.inner.channel_count.load(Relaxed),
            self.inner.pattern_count.load(Relaxed),
        )
    }

    pub fn render_metrics(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "# HELP kv_pubsub_channels Active exact-channel subscriptions.\n# TYPE kv_pubsub_channels gauge\nkv_pubsub_channels {}",
            self.inner.channel_count.load(Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP kv_pubsub_patterns Active pattern subscriptions.\n# TYPE kv_pubsub_patterns gauge\nkv_pubsub_patterns {}",
            self.inner.pattern_count.load(Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP kv_pubsub_messages_total Messages accepted by subscriber queues.\n# TYPE kv_pubsub_messages_total counter\nkv_pubsub_messages_total {}",
            self.inner.messages.load(Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP kv_pubsub_dropped_clients_total Subscribers disconnected after their queue filled.\n# TYPE kv_pubsub_dropped_clients_total counter\nkv_pubsub_dropped_clients_total {}",
            self.inner.dropped_clients.load(Relaxed)
        );
        out
    }

    pub fn info(&self) -> String {
        format!(
            "# Pub/Sub\r\npubsub_channels:{}\r\npubsub_patterns:{}\r\n",
            self.inner.channel_count.load(Relaxed),
            self.inner.pattern_count.load(Relaxed)
        )
    }

    fn deliver(&self, endpoint: &Arc<Endpoint>, message: Bytes) -> bool {
        if endpoint.closed.load(Relaxed) {
            return false;
        }
        let message = if endpoint.protocol.load(Relaxed) == 3 && !message.is_empty() {
            let mut frame = message.to_vec();
            frame[0] = b'>';
            Bytes::from(frame)
        } else {
            message
        };
        match endpoint.tx.try_send(message) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.inner.disconnect(endpoint);
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.inner.unregister(endpoint.id);
                false
            }
        }
    }
}

impl Session {
    pub fn protocol(&self) -> resp::Protocol {
        self.protocol
    }

    pub fn set_protocol(&mut self, protocol: resp::Protocol) {
        self.protocol = protocol;
        if let Some(endpoint) = &self.endpoint {
            endpoint
                .protocol
                .store(u8::from(protocol == resp::Protocol::Resp3) * 3, Relaxed);
        }
    }

    pub async fn recv(&mut self) -> Option<Bytes> {
        match &mut self.rx {
            Some(receiver) => receiver.recv().await,
            None => std::future::pending().await,
        }
    }

    pub fn is_subscribed(&self) -> bool {
        !self.channels.is_empty() || !self.patterns.is_empty()
    }

    pub fn subscription_counts(&self) -> (usize, usize) {
        (self.channels.len(), self.patterns.len())
    }

    pub fn subscribe_channels(&mut self, values: &[Bytes], out: &mut dyn resp::ReplyOutput) {
        for channel in values {
            if !self.channels.contains(channel) {
                let endpoint = self.ensure_endpoint();
                let mut channels = self.inner.channels.write();
                let is_new = !channels.contains_key(channel);
                channels
                    .entry(channel.clone())
                    .or_default()
                    .insert(self.id, endpoint);
                if is_new {
                    self.inner.channel_count.fetch_add(1, Relaxed);
                }
                self.inner.active_subscriptions.fetch_add(1, Relaxed);
                self.channels.push(channel.clone());
            }
            subscription_reply(
                out,
                b"subscribe",
                Some(channel),
                self.count(),
                self.protocol,
            );
        }
    }

    pub fn subscribe_patterns(&mut self, values: &[Bytes], out: &mut dyn resp::ReplyOutput) {
        for pattern in values {
            if !self.patterns.contains(pattern) {
                let endpoint = self.ensure_endpoint();
                self.inner
                    .patterns
                    .write()
                    .push((pattern.clone(), self.id, endpoint));
                self.inner.pattern_count.fetch_add(1, Relaxed);
                self.inner.active_subscriptions.fetch_add(1, Relaxed);
                self.patterns.push(pattern.clone());
            }
            subscription_reply(
                out,
                b"psubscribe",
                Some(pattern),
                self.count(),
                self.protocol,
            );
        }
    }

    pub fn unsubscribe_channels(&mut self, values: &[Bytes], out: &mut dyn resp::ReplyOutput) {
        let names = if values.is_empty() {
            self.channels.clone()
        } else {
            values.to_vec()
        };
        if names.is_empty() {
            subscription_reply(out, b"unsubscribe", None, self.count(), self.protocol);
        } else {
            for channel in names {
                self.remove_channel(&channel);
                subscription_reply(
                    out,
                    b"unsubscribe",
                    Some(&channel),
                    self.count(),
                    self.protocol,
                );
            }
        }
    }

    pub fn unsubscribe_patterns(&mut self, values: &[Bytes], out: &mut dyn resp::ReplyOutput) {
        let names = if values.is_empty() {
            self.patterns.clone()
        } else {
            values.to_vec()
        };
        if names.is_empty() {
            subscription_reply(out, b"punsubscribe", None, self.count(), self.protocol);
        } else {
            for pattern in names {
                self.remove_pattern(&pattern);
                subscription_reply(
                    out,
                    b"punsubscribe",
                    Some(&pattern),
                    self.count(),
                    self.protocol,
                );
            }
        }
    }

    pub fn reset(&mut self) {
        for channel in self.channels.clone() {
            self.remove_channel(&channel);
        }
        for pattern in self.patterns.clone() {
            self.remove_pattern(&pattern);
        }
    }

    pub fn receiver_mut(&mut self) -> &mut mpsc::Receiver<Bytes> {
        self.rx.as_mut().expect("subscribed session has a receiver")
    }

    pub fn disconnect_receiver_mut(&mut self) -> &mut watch::Receiver<bool> {
        self.disconnect
            .as_mut()
            .expect("subscribed session has a disconnect receiver")
    }

    pub fn receivers_mut(&mut self) -> (&mut mpsc::Receiver<Bytes>, &mut watch::Receiver<bool>) {
        (
            self.rx.as_mut().expect("subscribed session has a receiver"),
            self.disconnect
                .as_mut()
                .expect("subscribed session has a disconnect receiver"),
        )
    }

    pub fn discard_pending(&mut self) {
        if let Some(rx) = &mut self.rx {
            while rx.try_recv().is_ok() {}
        }
    }

    fn ensure_endpoint(&mut self) -> Arc<Endpoint> {
        if let Some(endpoint) = &self.endpoint {
            return endpoint.clone();
        }
        let (tx, rx) = mpsc::channel(self.inner.buffer_size);
        let (disconnect, disconnect_rx) = watch::channel(false);
        let endpoint = Arc::new(Endpoint {
            id: self.id,
            tx,
            disconnect,
            closed: AtomicBool::new(false),
            protocol: AtomicU8::new(u8::from(self.protocol == resp::Protocol::Resp3) * 3),
        });
        self.rx = Some(rx);
        self.disconnect = Some(disconnect_rx);
        self.endpoint = Some(endpoint.clone());
        endpoint
    }

    fn count(&self) -> usize {
        self.channels.len() + self.patterns.len()
    }

    fn remove_channel(&mut self, channel: &Bytes) {
        let Some(pos) = self.channels.iter().position(|c| c == channel) else {
            return;
        };
        self.channels.remove(pos);
        let mut registry = self.inner.channels.write();
        let removed = registry
            .get_mut(channel)
            .is_some_and(|subscribers| subscribers.remove(&self.id).is_some());
        let empty = registry.get(channel).is_some_and(HashMap::is_empty);
        if empty {
            registry.remove(channel);
            self.inner.channel_count.fetch_sub(1, Relaxed);
        }
        if removed {
            self.inner.active_subscriptions.fetch_sub(1, Relaxed);
        }
    }

    fn remove_pattern(&mut self, pattern: &Bytes) {
        let Some(pos) = self.patterns.iter().position(|p| p == pattern) else {
            return;
        };
        self.patterns.remove(pos);
        let mut registry = self.inner.patterns.write();
        if let Some(pos) = registry
            .iter()
            .position(|(p, id, _)| p == pattern && *id == self.id)
        {
            registry.remove(pos);
            self.inner.pattern_count.fetch_sub(1, Relaxed);
            self.inner.active_subscriptions.fetch_sub(1, Relaxed);
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.inner.unregister(self.id);
    }
}

impl Inner {
    fn disconnect(&self, endpoint: &Endpoint) {
        if !endpoint.closed.swap(true, Relaxed) {
            endpoint.disconnect.send_replace(true);
            self.dropped_clients.fetch_add(1, Relaxed);
            self.unregister(endpoint.id);
        }
    }

    fn unregister(&self, id: u64) {
        let removed_channels;
        let mut removed = 0;
        {
            let mut channels = self.channels.write();
            let before = channels.len();
            channels.retain(|_, subscribers| {
                removed += usize::from(subscribers.remove(&id).is_some());
                !subscribers.is_empty()
            });
            removed_channels = before - channels.len();
        }
        let mut patterns = self.patterns.write();
        let before = patterns.len();
        patterns.retain(|(_, subscriber, _)| {
            let keep = *subscriber != id;
            removed += usize::from(!keep);
            keep
        });
        let removed_patterns = before - patterns.len();
        if removed > 0 {
            self.active_subscriptions.fetch_sub(removed, Relaxed);
        }
        if removed_channels > 0 {
            self.channel_count.fetch_sub(removed_channels, Relaxed);
        }
        if removed_patterns > 0 {
            self.pattern_count.fetch_sub(removed_patterns, Relaxed);
        }
    }
}

fn subscription_reply(
    out: &mut dyn resp::ReplyOutput,
    kind: &[u8],
    name: Option<&Bytes>,
    count: usize,
    protocol: resp::Protocol,
) {
    let start = out.buffer().len();
    resp::array_len(out, 3);
    resp::bulk(out, kind);
    match name {
        Some(name) => resp::bulk(out, name),
        None => resp::null(out),
    }
    resp::int(out, count as i64);
    if protocol == resp::Protocol::Resp3 {
        out.buffer()[start] = b'>';
    }
}

fn event(kind: &[u8], values: &[&[u8]]) -> Bytes {
    let mut out = BytesMut::new();
    resp::array_len(&mut out, values.len() + 1);
    resp::bulk(&mut out, kind);
    for value in values {
        resp::bulk(&mut out, value);
    }
    out.freeze()
}

pub fn glob_match(pattern: &[u8], value: &[u8]) -> bool {
    if pattern.is_empty() {
        return value.is_empty();
    }
    match pattern[0] {
        b'*' => {
            let rest = pattern
                .iter()
                .position(|&b| b != b'*')
                .unwrap_or(pattern.len());
            let pattern = &pattern[rest..];
            if pattern.is_empty() {
                return true;
            }
            (0..=value.len()).any(|i| glob_match(pattern, &value[i..]))
        }
        b'?' => !value.is_empty() && glob_match(&pattern[1..], &value[1..]),
        b'\\' if pattern.len() > 1 => {
            !value.is_empty() && pattern[1] == value[0] && glob_match(&pattern[2..], &value[1..])
        }
        b'[' => match class_match(pattern, value.first().copied()) {
            Some((matches, consumed)) => {
                matches && !value.is_empty() && glob_match(&pattern[consumed..], &value[1..])
            }
            None => !value.is_empty() && value[0] == b'[' && glob_match(&pattern[1..], &value[1..]),
        },
        byte => !value.is_empty() && byte == value[0] && glob_match(&pattern[1..], &value[1..]),
    }
}

fn class_match(pattern: &[u8], value: Option<u8>) -> Option<(bool, usize)> {
    let mut i = 1;
    let negate = pattern.get(i) == Some(&b'^');
    if negate {
        i += 1;
    }
    let mut matches = false;
    let mut closed = false;
    while i < pattern.len() {
        if pattern[i] == b']' {
            i += 1;
            closed = true;
            break;
        }
        let start = if pattern[i] == b'\\' && i + 1 < pattern.len() {
            i += 1;
            pattern[i]
        } else {
            pattern[i]
        };
        i += 1;
        if i + 1 < pattern.len() && pattern[i] == b'-' && pattern[i + 1] != b']' {
            i += 1;
            let end = if pattern[i] == b'\\' && i + 1 < pattern.len() {
                i += 1;
                pattern[i]
            } else {
                pattern[i]
            };
            i += 1;
            if let Some(value) = value {
                matches |= start <= value && value <= end;
            }
        } else if Some(start) == value {
            matches = true;
        }
    }
    if !closed {
        return None;
    }
    Some((if negate { !matches } else { matches }, i))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn redis_stringmatch_globs() {
        for (pattern, value, expected) in [
            ("", "", true),
            ("*", "", true),
            ("foo*", "foobar", true),
            ("f?o", "foo", true),
            ("f?o", "fo", false),
            ("[abc]at", "cat", true),
            ("[a-c]at", "bat", true),
            ("[^a]at", "bat", true),
            ("[^a]at", "aat", false),
            (r"a\*b", "a*b", true),
            ("unmatched[", "unmatched[", true),
            ("[z-a]", "b", false),
        ] {
            assert_eq!(
                glob_match(pattern.as_bytes(), value.as_bytes()),
                expected,
                "{pattern:?} vs {value:?}"
            );
        }
    }

    #[test]
    fn full_queue_disconnects_without_blocking_publishers() {
        let pubsub = PubSub::new(1);
        let mut session = pubsub.session();
        let channel = Bytes::from_static(b"channel");
        session.subscribe_channels(std::slice::from_ref(&channel), &mut BytesMut::new());

        assert_eq!(pubsub.publish(&channel, &Bytes::from_static(b"one")), 1);
        let start = Instant::now();
        assert_eq!(pubsub.publish(&channel, &Bytes::from_static(b"two")), 0);
        assert!(start.elapsed() < Duration::from_millis(100));
        assert!(*session.disconnect_receiver_mut().borrow());
        assert_eq!(pubsub.inner.dropped_clients.load(Relaxed), 1);
        assert_eq!(pubsub.inner.active_subscriptions.load(Relaxed), 0);
    }

    #[test]
    fn publish_without_subscribers_is_a_noop() {
        let pubsub = PubSub::new(1024);
        assert_eq!(
            pubsub.publish(
                &Bytes::from_static(b"channel"),
                &Bytes::from_static(b"value")
            ),
            0
        );
        assert_eq!(pubsub.inner.messages.load(Relaxed), 0);
    }

    #[tokio::test]
    async fn fanout_reaches_one_thousand_sessions() {
        let pubsub = PubSub::new(1);
        let channel = Bytes::from_static(b"fanout");
        let mut sessions = (0..1000)
            .map(|_| {
                let mut session = pubsub.session();
                session.subscribe_channels(std::slice::from_ref(&channel), &mut BytesMut::new());
                session
            })
            .collect::<Vec<_>>();
        assert_eq!(
            pubsub.publish(&channel, &Bytes::from_static(b"value")),
            1000
        );
        for session in &mut sessions {
            assert!(session.receiver_mut().recv().await.is_some());
        }
    }
}
