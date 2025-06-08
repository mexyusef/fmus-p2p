//! Message store module for storing and retrieving messages.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;

use crate::messaging::Message;
use crate::routing::PeerId;

/// Default capacity for message stores
const DEFAULT_MESSAGE_STORE_CAPACITY: usize = 10000;

/// Default TTL for stored messages
const DEFAULT_MESSAGE_TTL: Duration = Duration::from_secs(3600); // 1 hour

/// Inner state of the message store.
struct Inner {
    /// Messages indexed by ID.
    messages: HashMap<String, StoredMessage>,

    /// Set of seen message IDs.
    seen: HashSet<String>,

    /// Queue of message IDs in order of addition.
    queue: VecDeque<String>,

    /// Maximum number of messages to store.
    max_size: usize,
}

/// A stored message with metadata.
#[derive(Clone)]
struct StoredMessage {
    /// The message.
    message: Message,

    /// When the message was received.
    received_at: Instant,
}

/// A store for messages.
pub struct MessageStore {
    /// Inner state protected by a read-write lock.
    inner: RwLock<Inner>,

    /// Default TTL for messages.
    default_ttl: Duration,
}

impl MessageStore {
    /// Create a new message store.
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_MESSAGE_STORE_CAPACITY)
    }

    /// Create a new message store with the specified capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: RwLock::new(Inner {
                messages: HashMap::with_capacity(capacity),
                seen: HashSet::with_capacity(capacity),
                queue: VecDeque::with_capacity(capacity),
                max_size: capacity,
            }),
            default_ttl: DEFAULT_MESSAGE_TTL,
        }
    }

    /// Add a message to the store.
    pub fn add_message(&self, message: Message) -> bool {
        let mut inner = self.inner.write();

        // Check if we've seen this message before
        if inner.seen.contains(&message.id.to_string()) {
            return false;
        }

        // Update seen messages
        inner.seen.insert(message.id.to_string());

        // Add to queue and map
        inner.queue.push_back(message.id.to_string());
        inner.messages.insert(
            message.id.to_string(),
            StoredMessage {
                message,
                received_at: Instant::now(),
            },
        );

        // Trim if necessary
        self.maybe_trim();

        true
    }

    /// Get a message by ID.
    pub fn get(&self, id: &str) -> Option<Message> {
        let inner = self.inner.read();
        inner.messages.get(id).map(|stored| stored.message.clone())
    }

    /// Check if a message has been seen.
    pub fn has_seen(&self, id: &str) -> bool {
        let inner = self.inner.read();
        inner.seen.contains(id)
    }

    /// Get the number of messages in the store.
    pub fn len(&self) -> usize {
        let inner = self.inner.read();
        inner.messages.len()
    }

    /// Check if the store is empty.
    pub fn is_empty(&self) -> bool {
        let inner = self.inner.read();
        inner.messages.is_empty()
    }

    /// Clear the store.
    pub fn clear(&self) {
        let mut inner = self.inner.write();
        inner.messages.clear();
        inner.seen.clear();
        inner.queue.clear();
    }

    /// Get all messages for a specific peer.
    pub fn messages_for_peer(&self, peer_id: &PeerId) -> Vec<Message> {
        let inner = self.inner.read();

        inner
            .messages
            .values()
            .filter(|m| m.message.is_direct() && m.message.destination == Some(peer_id.clone()))
            .map(|stored| stored.message.clone())
            .collect()
    }

    /// Get all messages for a specific topic.
    pub fn messages_for_topic(&self, topic: &str) -> Vec<Message> {
        let inner = self.inner.read();

        inner
            .messages
            .values()
            .filter(|m| m.message.is_topic() && m.message.topic == Some(topic.to_string()))
            .map(|stored| stored.message.clone())
            .collect()
    }

    /// Trim the store if necessary.
    fn maybe_trim(&self) {
        let mut inner = self.inner.write();
        if inner.messages.len() > inner.max_size {
            let to_prune = inner.messages.len() - inner.max_size;
            self.prune_oldest(&mut inner, to_prune);
        }
    }

    /// Prune expired messages.
    pub fn prune_expired(&self) {
        let mut inner = self.inner.write();
        let now = Instant::now();
        let mut to_remove = Vec::new();

        // Find expired messages
        for (id, stored) in &inner.messages {
            if now.duration_since(stored.received_at) > self.default_ttl {
                to_remove.push(id.clone());
            }
        }

        // Remove them
        for id in to_remove {
            inner.messages.remove(&id);
        }
    }

    /// Prune the oldest messages.
    fn prune_oldest(&self, inner: &mut Inner, count: usize) {
        for _ in 0..count {
            if let Some(id) = inner.queue.pop_front() {
                inner.messages.remove(&id);
            }
        }
    }
}

impl Default for MessageStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messaging::MessageId;

    #[test]
    fn test_message_store() {
        let store = MessageStore::new();
        let peer = PeerId::random();

        // Create a message
        let mut msg1 = Message::new(b"Hello, world!".to_vec());
        msg1.source = peer.clone();
        let msg1_id = msg1.id.clone();

        assert!(store.add_message(msg1.clone()));
        assert!(store.has_seen(&msg1_id.to_string()));

        // Add the same message again (should be deduplicated)
        assert!(!store.add_message(msg1.clone()));

        // Get by ID
        let retrieved = store.get(&msg1_id.to_string()).unwrap();
        assert_eq!(retrieved.id, msg1_id);

        // Test capacity limits
        let mut ids = Vec::new();
        for i in 0..10 {
            let mut msg = Message::new(format!("Message {}", i).into_bytes());
            msg.source = peer.clone();
            store.add_message(msg.clone());
            ids.push(msg.id.clone());
        }

        assert_eq!(store.len(), 11); // 10 new messages + the original one
    }

    #[test]
    fn test_message_store_pruning() {
        let store = MessageStore::with_capacity(5);
        let peer = PeerId::random();

        // Add more messages than the capacity
        for i in 0..10 {
            let mut msg = Message::new(format!("Message {}", i).into_bytes());
            msg.source = peer.clone();
            store.add_message(msg);
        }

        // Store should only contain the most recent messages
        assert_eq!(store.len(), 5);
    }
}
