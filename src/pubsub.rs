//! Publish/subscribe hub.
//!
//! One broadcast channel carries every published message to every
//! connection; each connection then filters locally against its own channel
//! and pattern subscriptions (held here, in a single registry, so
//! `PUBSUB NUMSUB` / `PUBSUB CHANNELS` can answer accurately).
//!
//! A connection holds exactly one broadcast receiver no matter how many
//! channels/patterns it subscribes to, which keeps delivery simple: the
//! connection task wakes up, checks its subscriptions, and writes the
//! matching `message` / `pmessage` frames.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex as StdMutex;

use tokio::sync::broadcast;

use crate::store::glob_match;

#[derive(Debug, Clone)]
pub struct PublishedMessage {
    pub channel: Vec<u8>,
    pub message: Vec<u8>,
}

#[derive(Debug, Default, Clone)]
pub struct ConnSubscriptions {
    pub channels: HashSet<Vec<u8>>,
    pub patterns: HashSet<Vec<u8>>,
}

impl ConnSubscriptions {
    pub fn total(&self) -> usize {
        self.channels.len() + self.patterns.len()
    }
    pub fn is_empty(&self) -> bool {
        self.channels.is_empty() && self.patterns.is_empty()
    }
}

/// Buffer size for the broadcast channel. Slow subscribers that fall this
/// far behind skip messages (reported to them as a lagged gap) rather than
/// blocking publishers — the same trade-off real Redis makes.
const CHANNEL_CAPACITY: usize = 4096;

pub struct PubSubHub {
    tx: broadcast::Sender<PublishedMessage>,
    registry: StdMutex<HashMap<u64, ConnSubscriptions>>,
}

impl Default for PubSubHub {
    fn default() -> Self {
        Self::new()
    }
}

impl PubSubHub {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(CHANNEL_CAPACITY);
        PubSubHub {
            tx,
            registry: StdMutex::new(HashMap::new()),
        }
    }

    /// Create a fresh receiver for a new connection and register it.
    pub fn register(&self, conn_id: u64) -> broadcast::Receiver<PublishedMessage> {
        self.registry
            .lock()
            .unwrap()
            .insert(conn_id, ConnSubscriptions::default());
        self.tx.subscribe()
    }

    /// Drop all subscriptions of a disconnected connection.
    pub fn unregister(&self, conn_id: u64) {
        self.registry.lock().unwrap().remove(&conn_id);
    }

    pub fn subscriptions(&self, conn_id: u64) -> ConnSubscriptions {
        self.registry
            .lock()
            .unwrap()
            .get(&conn_id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn is_subscribed(&self, conn_id: u64) -> bool {
        !self.subscriptions(conn_id).is_empty()
    }

    pub fn connection_count(&self) -> usize {
        self.registry.lock().unwrap().len()
    }

    /// Subscribe `conn_id` to a channel; returns its new total count.
    pub fn subscribe(&self, conn_id: u64, channel: &[u8]) -> usize {
        let mut reg = self.registry.lock().unwrap();
        let subs = reg.entry(conn_id).or_default();
        subs.channels.insert(channel.to_vec());
        subs.total()
    }

    /// Unsubscribe; returns `(was_subscribed, new_total)`.
    pub fn unsubscribe(&self, conn_id: u64, channel: &[u8]) -> (bool, usize) {
        let mut reg = self.registry.lock().unwrap();
        let subs = reg.entry(conn_id).or_default();
        let was = subs.channels.remove(channel);
        (was, subs.total())
    }

    /// Unsubscribe from every channel; returns the removed channels.
    pub fn unsubscribe_all(&self, conn_id: u64) -> Vec<Vec<u8>> {
        let mut reg = self.registry.lock().unwrap();
        match reg.get_mut(&conn_id) {
            Some(subs) => {
                let removed: Vec<Vec<u8>> = subs.channels.drain().collect();
                removed
            }
            None => Vec::new(),
        }
    }

    pub fn psubscribe(&self, conn_id: u64, pattern: &[u8]) -> usize {
        let mut reg = self.registry.lock().unwrap();
        let subs = reg.entry(conn_id).or_default();
        subs.patterns.insert(pattern.to_vec());
        subs.total()
    }

    pub fn punsubscribe(&self, conn_id: u64, pattern: &[u8]) -> (bool, usize) {
        let mut reg = self.registry.lock().unwrap();
        let subs = reg.entry(conn_id).or_default();
        let was = subs.patterns.remove(pattern);
        (was, subs.total())
    }

    pub fn punsubscribe_all(&self, conn_id: u64) -> Vec<Vec<u8>> {
        let mut reg = self.registry.lock().unwrap();
        match reg.get_mut(&conn_id) {
            Some(subs) => subs.patterns.drain().collect(),
            None => Vec::new(),
        }
    }

    pub fn clear_connection(&self, conn_id: u64) {
        if let Some(subs) = self.registry.lock().unwrap().get_mut(&conn_id) {
            subs.channels.clear();
            subs.patterns.clear();
        }
    }

    /// Publish a message; returns how many *deliveries* it will cause
    /// (one per matching channel subscription plus one per matching
    /// pattern subscription), which is what `PUBLISH` reports.
    pub fn publish(&self, channel: &[u8], message: &[u8]) -> i64 {
        let deliveries = {
            let reg = self.registry.lock().unwrap();
            let mut n: i64 = 0;
            for subs in reg.values() {
                if subs.channels.contains(channel) {
                    n += 1;
                }
                for pattern in &subs.patterns {
                    if glob_match(pattern, channel) {
                        n += 1;
                    }
                }
            }
            n
        };
        // Ignore the receiver count returned by broadcast; we computed
        // the delivery count ourselves above.
        let _ = self.tx.send(PublishedMessage {
            channel: channel.to_vec(),
            message: message.to_vec(),
        });
        deliveries
    }

    /// Distinct channels with at least one subscriber, optionally filtered
    /// by a glob pattern.
    pub fn channels(&self, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
        let reg = self.registry.lock().unwrap();
        let mut seen: HashSet<Vec<u8>> = HashSet::new();
        for subs in reg.values() {
            for ch in &subs.channels {
                if pattern.map_or(true, |p| glob_match(p, ch)) {
                    seen.insert(ch.clone());
                }
            }
        }
        let mut out: Vec<Vec<u8>> = seen.into_iter().collect();
        out.sort();
        out
    }

    /// Subscriber count for one channel (pattern subscriptions excluded,
    /// like real Redis).
    pub fn num_subscribers(&self, channel: &[u8]) -> usize {
        let reg = self.registry.lock().unwrap();
        reg.values()
            .filter(|subs| subs.channels.contains(channel))
            .count()
    }

    /// Total number of pattern subscriptions across all connections.
    pub fn num_patterns(&self) -> usize {
        let reg = self.registry.lock().unwrap();
        reg.values().map(|subs| subs.patterns.len()).sum()
    }
}
