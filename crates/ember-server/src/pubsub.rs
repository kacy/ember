//! Pub/sub message broker for channel-based messaging.
//!
//! Each subscribing connection has one inbox. The manager maps every
//! channel and pattern to the inboxes subscribed to it, and PUBLISH puts
//! the message in each matching inbox, as Redis does. A connection waits on
//! its inbox alone, however many channels it listens to.

use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use dashmap::DashMap;
use ember_core::glob_match;
use tokio::sync::mpsc;

/// Default maximum allowed byte length for a pub/sub pattern, aligned with
/// `EmberConfig::max_pattern_len`.
///
/// Longer patterns provide no real-world value and allow clients to
/// force repeated glob-match work on every PUBLISH call.
pub(crate) const MAX_PATTERN_LEN: usize = 256;

/// Messages one subscriber's inbox holds. A subscriber that falls this far
/// behind misses the messages published until it catches up.
const INBOX_CAPACITY: usize = 1024;

/// Maximum approximate payload bytes queued in a single subscriber's inbox.
/// Bounds memory even when a slow subscriber receives large messages.
const MAX_INBOX_BYTES: usize = 16 * 1024 * 1024;

/// Approximate byte footprint of a queued pub/sub message.
fn msg_bytes(msg: &PubMessage) -> usize {
    msg.data
        .len()
        .saturating_add(msg.channel.len())
        .saturating_add(msg.pattern.as_ref().map_or(0, |p| p.len()))
}

/// A message published to a channel.
///
/// `channel` and `pattern` are stored as `Arc<str>` so multiple subscribers
/// receiving the same publish share a single allocation rather than each
/// getting their own `String` copy.
#[derive(Debug, Clone)]
pub struct PubMessage {
    /// The channel the message was published to.
    pub channel: Arc<str>,
    /// The raw message data.
    pub data: Bytes,
    /// For pattern subscriptions, the pattern that matched.
    /// None for exact channel subscriptions.
    pub pattern: Option<Arc<str>>,
}

/// Where PUBLISH puts a subscriber's messages.
struct Inbox {
    tx: mpsc::Sender<PubMessage>,
    /// Approximate payload bytes currently queued in `tx`.
    queued_bytes: AtomicUsize,
    /// Messages dropped because the inbox was full (by count or bytes),
    /// since the subscriber last checked.
    dropped: AtomicU64,
}

impl Inbox {
    /// Puts `msg` in the inbox. Returns whether it went in.
    fn deliver(&self, msg: PubMessage) -> bool {
        let size = msg_bytes(&msg);
        let mut current = self.queued_bytes.load(Ordering::Relaxed);
        loop {
            let Some(next) = current.checked_add(size) else {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                return false;
            };
            if next > MAX_INBOX_BYTES {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            match self.queued_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
        match self.tx.try_send(msg) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.queued_bytes.fetch_sub(size, Ordering::AcqRel);
                self.dropped.fetch_add(1, Ordering::Relaxed);
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.queued_bytes.fetch_sub(size, Ordering::AcqRel);
                false
            }
        }
    }
}

/// The inboxes subscribed to each channel or pattern, keyed by subscriber.
type Subscribers<K> = DashMap<K, HashMap<u64, Arc<Inbox>>>;

/// Manages pub/sub state: channel subscriptions, pattern subscriptions,
/// and message broadcasting.
///
/// Shared across all connection handlers via `Arc<PubSubManager>`.
pub struct PubSubManager {
    channels: Subscribers<String>,
    patterns: Subscribers<Arc<str>>,
    channel_subs: AtomicUsize,
    pattern_subs: AtomicUsize,
    next_id: AtomicU64,
}

impl Default for PubSubManager {
    fn default() -> Self {
        Self::new()
    }
}

impl PubSubManager {
    pub fn new() -> Self {
        Self {
            channels: DashMap::new(),
            patterns: DashMap::new(),
            channel_subs: AtomicUsize::new(0),
            pattern_subs: AtomicUsize::new(0),
            next_id: AtomicU64::new(0),
        }
    }

    /// Returns `true` if there is at least one active channel or pattern
    /// subscription. Single atomic check — used to skip formatting and
    /// allocation for keyspace notifications when nobody is listening.
    #[inline]
    pub fn has_subscribers(&self) -> bool {
        self.channel_subs.load(Ordering::Relaxed) > 0
            || self.pattern_subs.load(Ordering::Relaxed) > 0
    }

    /// Publish a message to a channel. Returns the number of subscribers it
    /// was delivered to, exact and pattern subscriptions both counted.
    pub fn publish(&self, channel: &str, data: Bytes) -> usize {
        if !self.has_subscribers() {
            return 0;
        }

        let mut count = 0;
        // allocate the channel name lazily only if at least one subscription matches
        let mut channel_arc: Option<Arc<str>> = None;

        if self.channel_subs.load(Ordering::Relaxed) > 0 {
            if let Some(inboxes) = self.channels.get(channel) {
                let ch = Arc::clone(channel_arc.get_or_insert_with(|| Arc::from(channel)));
                let msg = PubMessage {
                    channel: ch,
                    data: data.clone(),
                    pattern: None,
                };
                count += inboxes
                    .values()
                    .filter(|inbox| inbox.deliver(msg.clone()))
                    .count();
            }
        }

        if self.pattern_subs.load(Ordering::Relaxed) > 0 {
            for entry in self.patterns.iter() {
                if glob_match(entry.key(), channel) {
                    let ch = Arc::clone(channel_arc.get_or_insert_with(|| Arc::from(channel)));
                    let msg = PubMessage {
                        channel: ch,
                        data: data.clone(),
                        pattern: Some(Arc::clone(entry.key())),
                    };
                    count += entry
                        .value()
                        .values()
                        .filter(|inbox| inbox.deliver(msg.clone()))
                        .count();
                }
            }
        }

        count
    }

    /// Returns active channel names, optionally filtered by a glob pattern.
    /// Used by PUBSUB CHANNELS [pattern].
    pub fn channel_names(&self, pattern: Option<&str>) -> Vec<String> {
        self.channels
            .iter()
            .map(|entry| entry.key().clone())
            .filter(|name| match pattern {
                Some(pat) => glob_match(pat, name),
                None => true,
            })
            .collect()
    }

    /// Returns (channel, subscriber_count) pairs for the given channels.
    /// Used by PUBSUB NUMSUB [channel ...].
    pub fn numsub(&self, channels: &[String]) -> Vec<(String, usize)> {
        channels
            .iter()
            .map(|ch| {
                let count = self.channels.get(ch).map_or(0, |inboxes| inboxes.len());
                (ch.clone(), count)
            })
            .collect()
    }

    /// Returns the number of active pattern subscriptions.
    /// Used by PUBSUB NUMPAT.
    pub fn active_patterns(&self) -> usize {
        self.patterns.len()
    }
}

fn add<K>(map: &Subscribers<K>, counter: &AtomicUsize, key: &str, id: u64, inbox: &Arc<Inbox>)
where
    K: Eq + Hash + Borrow<str> + for<'a> From<&'a str>,
{
    let inserted = if let Some(mut inboxes) = map.get_mut(key) {
        inboxes.insert(id, Arc::clone(inbox)).is_none()
    } else {
        map.entry(K::from(key))
            .or_default()
            .insert(id, Arc::clone(inbox))
            .is_none()
    };
    if inserted {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// Removes subscriber `id` from `key`, and `key` once nobody is left on it.
fn remove<K>(map: &Subscribers<K>, counter: &AtomicUsize, key: &str, id: u64)
where
    K: Eq + Hash + Borrow<str>,
{
    let removed = map
        .get_mut(key)
        .and_then(|mut inboxes| inboxes.remove(&id))
        .is_some();
    if removed {
        counter.fetch_sub(1, Ordering::Relaxed);
    }
    // checks and removes under the map's lock, so a concurrent subscribe
    // cannot slip in between
    map.remove_if(key, |_, inboxes| inboxes.is_empty());
}

/// One subscriber's channels and patterns, and the inbox their messages
/// arrive in. Dropping it unsubscribes from everything, so the
/// subscriptions are released on every exit, including early returns on
/// I/O errors.
pub struct Subscriber {
    pubsub: Arc<PubSubManager>,
    id: u64,
    inbox: Arc<Inbox>,
    rx: mpsc::Receiver<PubMessage>,
    channels: HashSet<String>,
    patterns: HashSet<String>,
}

impl Subscriber {
    pub fn new(pubsub: Arc<PubSubManager>) -> Self {
        let (tx, rx) = mpsc::channel(INBOX_CAPACITY);
        let id = pubsub.next_id.fetch_add(1, Ordering::Relaxed);
        Self {
            pubsub,
            id,
            inbox: Arc::new(Inbox {
                tx,
                queued_bytes: AtomicUsize::new(0),
                dropped: AtomicU64::new(0),
            }),
            rx,
            channels: HashSet::new(),
            patterns: HashSet::new(),
        }
    }

    /// Subscribes to a channel. Subscribing twice is a no-op, as in Redis.
    pub fn subscribe(&mut self, channel: &str) {
        if self.channels.insert(channel.to_string()) {
            add(
                &self.pubsub.channels,
                &self.pubsub.channel_subs,
                channel,
                self.id,
                &self.inbox,
            );
        }
    }

    /// Unsubscribes from a channel, if subscribed.
    pub fn unsubscribe(&mut self, channel: &str) {
        if self.channels.remove(channel) {
            remove(
                &self.pubsub.channels,
                &self.pubsub.channel_subs,
                channel,
                self.id,
            );
        }
    }

    /// Subscribes to a glob pattern. Subscribing twice is a no-op. Returns
    /// `false` if the pattern exceeds `MAX_PATTERN_LEN` bytes.
    pub fn psubscribe(&mut self, pattern: &str) -> bool {
        if pattern.len() > MAX_PATTERN_LEN {
            return false;
        }
        if self.patterns.insert(pattern.to_string()) {
            add(
                &self.pubsub.patterns,
                &self.pubsub.pattern_subs,
                pattern,
                self.id,
                &self.inbox,
            );
        }
        true
    }

    /// Unsubscribes from a pattern, if subscribed.
    pub fn punsubscribe(&mut self, pattern: &str) {
        if self.patterns.remove(pattern) {
            remove(
                &self.pubsub.patterns,
                &self.pubsub.pattern_subs,
                pattern,
                self.id,
            );
        }
    }

    pub fn channels(&self) -> &HashSet<String> {
        &self.channels
    }

    pub fn patterns(&self) -> &HashSet<String> {
        &self.patterns
    }

    /// Channels and patterns subscribed to.
    pub fn count(&self) -> usize {
        self.channels.len() + self.patterns.len()
    }

    /// Waits for the next message. A message that arrived for a channel or
    /// pattern unsubscribed from since is skipped. Cancel safe.
    pub async fn recv(&mut self) -> PubMessage {
        loop {
            // the subscriber holds a sender, so the inbox never closes
            let Some(msg) = self.rx.recv().await else {
                return std::future::pending().await;
            };
            self.inbox
                .queued_bytes
                .fetch_sub(msg_bytes(&msg), Ordering::AcqRel);
            let dropped = self.inbox.dropped.swap(0, Ordering::Relaxed);
            if dropped > 0 {
                tracing::warn!("subscriber fell behind and missed {dropped} messages");
            }
            let subscribed = match &msg.pattern {
                Some(pattern) => self.patterns.contains(&**pattern),
                None => self.channels.contains(&*msg.channel),
            };
            if subscribed {
                return msg;
            }
        }
    }
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        for channel in &self.channels {
            remove(
                &self.pubsub.channels,
                &self.pubsub.channel_subs,
                channel,
                self.id,
            );
        }
        for pattern in &self.patterns {
            remove(
                &self.pubsub.patterns,
                &self.pubsub.pattern_subs,
                pattern,
                self.id,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manager() -> Arc<PubSubManager> {
        Arc::new(PubSubManager::default())
    }

    fn data(msg: &PubMessage) -> &[u8] {
        &msg.data
    }

    #[tokio::test]
    async fn subscribe_and_publish() {
        let mgr = manager();
        assert!(!mgr.has_subscribers());
        let mut sub = Subscriber::new(Arc::clone(&mgr));
        sub.subscribe("test");
        assert!(mgr.has_subscribers());

        assert_eq!(mgr.publish("test", Bytes::from("hello")), 1);
        let msg = sub.recv().await;
        assert_eq!(&*msg.channel, "test");
        assert_eq!(data(&msg), b"hello");
        assert!(msg.pattern.is_none());
    }

    #[test]
    fn publish_to_empty_channel() {
        assert_eq!(manager().publish("nobody", Bytes::from("hello")), 0);
    }

    #[tokio::test]
    async fn multiple_subscribers() {
        let mgr = manager();
        let mut a = Subscriber::new(Arc::clone(&mgr));
        let mut b = Subscriber::new(Arc::clone(&mgr));
        a.subscribe("ch");
        b.subscribe("ch");

        assert_eq!(mgr.publish("ch", Bytes::from("msg")), 2);
        assert_eq!(data(&a.recv().await), b"msg");
        assert_eq!(data(&b.recv().await), b"msg");
        assert_eq!(mgr.numsub(&["ch".into()]), [("ch".into(), 2)]);
    }

    #[tokio::test]
    async fn exact_and_pattern_both_receive() {
        let mgr = manager();
        let mut sub = Subscriber::new(Arc::clone(&mgr));
        sub.subscribe("news.sports");
        assert!(sub.psubscribe("news.*"));

        // one subscriber, two subscriptions: one message each
        assert_eq!(mgr.publish("news.sports", Bytes::from("goal")), 2);
        let first = sub.recv().await;
        let second = sub.recv().await;
        assert!(first.pattern.is_none());
        assert_eq!(second.pattern.as_deref(), Some("news.*"));
        assert_eq!(&*second.channel, "news.sports");
    }

    #[test]
    fn subscribing_twice_counts_once() {
        let mgr = manager();
        let mut sub = Subscriber::new(Arc::clone(&mgr));
        sub.subscribe("ch");
        sub.subscribe("ch");
        assert!(sub.psubscribe("p*"));
        assert!(sub.psubscribe("p*"));
        assert_eq!(sub.count(), 2);
        assert_eq!(mgr.publish("ch", Bytes::new()), 1);
    }

    #[test]
    fn unsubscribe_releases_the_channel() {
        let mgr = manager();
        let mut a = Subscriber::new(Arc::clone(&mgr));
        let mut b = Subscriber::new(Arc::clone(&mgr));
        a.subscribe("ch");
        b.subscribe("ch");

        a.unsubscribe("ch");
        assert!(mgr.has_subscribers());
        assert_eq!(mgr.publish("ch", Bytes::new()), 1);
        b.unsubscribe("ch");
        assert!(!mgr.has_subscribers());
        assert_eq!(mgr.publish("ch", Bytes::new()), 0);
        assert!(mgr.channel_names(None).is_empty());
    }

    #[tokio::test]
    async fn a_message_queued_before_unsubscribing_is_skipped() {
        let mgr = manager();
        let mut sub = Subscriber::new(Arc::clone(&mgr));
        sub.subscribe("old");
        sub.subscribe("new");
        mgr.publish("old", Bytes::from("stale"));
        sub.unsubscribe("old");
        mgr.publish("new", Bytes::from("fresh"));
        assert_eq!(data(&sub.recv().await), b"fresh");
    }

    #[test]
    fn dropping_a_subscriber_releases_everything() {
        let mgr = manager();
        let mut sub = Subscriber::new(Arc::clone(&mgr));
        sub.subscribe("a");
        sub.subscribe("b");
        assert!(sub.psubscribe("c.*"));
        assert!(mgr.has_subscribers());
        assert_eq!(mgr.channel_names(None).len(), 2);
        assert_eq!(mgr.active_patterns(), 1);

        drop(sub);
        assert!(!mgr.has_subscribers());
        assert!(mgr.channel_names(None).is_empty());
        assert_eq!(mgr.active_patterns(), 0);
    }

    #[tokio::test]
    async fn a_full_inbox_drops_messages_and_keeps_going() {
        let mgr = manager();
        let mut sub = Subscriber::new(Arc::clone(&mgr));
        sub.subscribe("busy");
        for _ in 0..INBOX_CAPACITY {
            assert_eq!(mgr.publish("busy", Bytes::from("old")), 1);
        }
        // the inbox is full, so this one is dropped
        assert_eq!(mgr.publish("busy", Bytes::from("lost")), 0);
        for _ in 0..INBOX_CAPACITY {
            assert_eq!(data(&sub.recv().await), b"old");
        }
        mgr.publish("busy", Bytes::from("new"));
        assert_eq!(data(&sub.recv().await), b"new");
    }

    #[test]
    fn psubscribe_rejects_oversized_pattern() {
        let mut sub = Subscriber::new(manager());
        let long_pattern = "*".repeat(MAX_PATTERN_LEN + 1);
        assert!(!sub.psubscribe(&long_pattern));
        assert_eq!(sub.count(), 0);
        // a pattern right at the limit is allowed
        assert!(sub.psubscribe(&"*".repeat(MAX_PATTERN_LEN)));
    }

    #[tokio::test]
    async fn inbox_byte_limit_drops_messages_and_recovers_after_drain() {
        let mgr = manager();
        let mut sub = Subscriber::new(Arc::clone(&mgr));
        sub.subscribe("big");

        let chunk = Bytes::from(vec![b'x'; 9 * 1024 * 1024]);
        // First 9 MiB message fits within MAX_INBOX_BYTES (16 MiB)
        assert_eq!(mgr.publish("big", chunk.clone()), 1);
        // Second 9 MiB message would reach 18 MiB > 16 MiB, so it is dropped
        assert_eq!(mgr.publish("big", chunk.clone()), 0);

        // Drain the first message; byte budget is reclaimed
        assert_eq!(sub.recv().await.data.len(), chunk.len());
        assert_eq!(sub.inbox.queued_bytes.load(Ordering::Acquire), 0);

        // Next large message is accepted again
        assert_eq!(mgr.publish("big", chunk.clone()), 1);
        assert_eq!(sub.recv().await.data.len(), chunk.len());
    }
}
