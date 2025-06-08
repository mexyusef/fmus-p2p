use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures::channel::mpsc::{self, Receiver, Sender};
use futures::StreamExt;
use parking_lot::RwLock;
use tokio::sync::broadcast;
use tokio::sync::mpsc as tokio_mpsc;
use tokio::time::timeout;

use crate::constants::{DEFAULT_MAX_SUBSCRIBERS_PER_TOPIC, MAX_TOPIC_LENGTH};
use crate::error::{Error, MessagingError, Result};
use crate::messaging::{Message, MessageOptions, ReceivedMessage};
use crate::routing::PeerId;

/// A topic in the pub/sub system.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Topic(String);

impl Topic {
    /// Create a new topic.
    ///
    /// # Errors
    ///
    /// Returns an error if the topic is too long or invalid.
    pub fn new(topic: impl Into<String>) -> Result<Self> {
        let topic = topic.into();

        if topic.is_empty() {
            return Err(Error::Messaging(MessagingError::SubscriptionError(
                "Topic cannot be empty".to_string(),
            )));
        }

        if topic.len() > MAX_TOPIC_LENGTH {
            return Err(Error::Messaging(MessagingError::SubscriptionError(
                format!("Topic too long: {} (max: {})", topic.len(), MAX_TOPIC_LENGTH),
            )));
        }

        // Validate the topic format
        if !Self::is_valid_topic(&topic) {
            return Err(Error::Messaging(MessagingError::SubscriptionError(
                format!("Invalid topic format: {}", topic),
            )));
        }

        Ok(Self(topic))
    }

    /// Get the topic string.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Check if a topic matches a pattern.
    ///
    /// Patterns can use '*' to match any single level, and '#' to match
    /// multiple levels at the end of the topic.
    pub fn matches_pattern(&self, pattern: &str) -> bool {
        if pattern == "#" {
            // '#' matches everything
            return true;
        }

        if !pattern.contains(['*', '#']) {
            // No wildcards, exact match required
            return self.0 == pattern;
        }

        let topic_parts: Vec<&str> = self.0.split('/').collect();
        let pattern_parts: Vec<&str> = pattern.split('/').collect();

        let mut topic_idx = 0;
        let mut pattern_idx = 0;

        while topic_idx < topic_parts.len() && pattern_idx < pattern_parts.len() {
            let pattern_part = pattern_parts[pattern_idx];

            if pattern_part == "#" {
                // '#' matches the rest of the topic
                return true;
            } else if pattern_part == "*" {
                // '*' matches exactly one level
                topic_idx += 1;
                pattern_idx += 1;
            } else if pattern_part == topic_parts[topic_idx] {
                // Exact match
                topic_idx += 1;
                pattern_idx += 1;
            } else {
                // No match
                return false;
            }
        }

        // Match if we've consumed all parts of both the topic and pattern
        topic_idx == topic_parts.len() && pattern_idx == pattern_parts.len()
    }

    /// Check if a topic string is valid.
    fn is_valid_topic(topic: &str) -> bool {
        // Topics should be non-empty
        if topic.is_empty() {
            return false;
        }

        // Topics cannot contain wildcards
        if topic.contains(['*', '#']) {
            return false;
        }

        // Additional validation can be added here as needed
        true
    }
}

impl From<Topic> for String {
    fn from(topic: Topic) -> Self {
        topic.0
    }
}

impl std::fmt::Display for Topic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A subscription to a topic.
#[derive(Debug)]
pub struct Subscription {
    /// The topic being subscribed to.
    topic: Topic,

    /// The subscriber's ID.
    subscriber_id: PeerId,

    /// The receiver for messages on this topic.
    receiver: Receiver<Arc<ReceivedMessage>>,

    /// The pubsub system this subscription belongs to.
    pubsub: Arc<PubSub>,
}

impl Subscription {
    /// Create a new subscription.
    fn new(
        topic: Topic,
        subscriber_id: PeerId,
        receiver: Receiver<Arc<ReceivedMessage>>,
        pubsub: Arc<PubSub>,
    ) -> Self {
        Self {
            topic,
            subscriber_id,
            receiver,
            pubsub,
        }
    }

    /// Get the topic of this subscription.
    pub fn topic(&self) -> &Topic {
        &self.topic
    }

    /// Get the subscriber's ID.
    pub fn subscriber_id(&self) -> &PeerId {
        &self.subscriber_id
    }

    /// Receive the next message for this subscription.
    ///
    /// Returns `None` if the subscription is closed.
    pub async fn next(&mut self) -> Option<Arc<ReceivedMessage>> {
        self.receiver.next().await
    }

    /// Receive the next message with a timeout.
    ///
    /// Returns `Ok(None)` if the subscription is closed, or
    /// `Err(_)` if the timeout expires.
    pub async fn next_timeout(
        &mut self,
        timeout_duration: Duration,
    ) -> std::result::Result<Option<Arc<ReceivedMessage>>, tokio::time::error::Elapsed> {
        timeout(timeout_duration, self.next()).await
    }

    /// Unsubscribe from the topic.
    pub fn unsubscribe(self) {
        self.pubsub.unsubscribe(&self.topic, &self.subscriber_id);
        // The subscription will be dropped after this call
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let topic = self.topic.clone();
        let subscriber_id = self.subscriber_id.clone();
        let pubsub = self.pubsub.clone();

        // Schedule unsubscribe to run in the background
        tokio::spawn(async move {
            pubsub.unsubscribe(&topic, &subscriber_id);
        });
    }
}

/// Information about a topic in the pub/sub system.
#[derive(Debug)]
struct TopicInfo {
    /// The subscribers to this topic.
    subscribers: HashMap<PeerId, Sender<Arc<ReceivedMessage>>>,

    /// The broadcast channel for this topic.
    broadcast: broadcast::Sender<Arc<ReceivedMessage>>,
}

impl TopicInfo {
    /// Create a new topic info.
    fn new() -> Self {
        let (broadcast, _) = broadcast::channel(DEFAULT_MAX_SUBSCRIBERS_PER_TOPIC);

        Self {
            subscribers: HashMap::new(),
            broadcast,
        }
    }

    /// Add a subscriber to this topic.
    fn add_subscriber(
        &mut self,
        subscriber_id: PeerId,
    ) -> (Sender<Arc<ReceivedMessage>>, Receiver<Arc<ReceivedMessage>>) {
        // Remove existing subscription if any
        self.remove_subscriber(&subscriber_id);

        // Create a new channel
        let (sender, receiver) = mpsc::channel(32);

        // Store the sender
        self.subscribers.insert(subscriber_id, sender.clone());

        (sender, receiver)
    }

    /// Remove a subscriber from this topic.
    fn remove_subscriber(&mut self, subscriber_id: &PeerId) -> bool {
        self.subscribers.remove(subscriber_id).is_some()
    }

    /// Check if this topic has subscribers.
    fn has_subscribers(&self) -> bool {
        !self.subscribers.is_empty()
    }

    /// Get the number of subscribers.
    fn subscriber_count(&self) -> usize {
        self.subscribers.len()
    }

    /// Publish a message to all subscribers.
    fn publish(&self, message: Arc<ReceivedMessage>) {
        // Publish to all subscribers
        for (_, sender) in &self.subscribers {
            // Try to send, ignore errors (subscriber might be gone)
            let _ = sender.clone().try_send(message.clone());
        }

        // Also publish to the broadcast channel
        let _ = self.broadcast.send(message);
    }
}

/// A publish/subscribe system for messaging.
#[derive(Debug)]
pub struct PubSub {
    /// The topics in this system.
    topics: RwLock<HashMap<Topic, TopicInfo>>,

    /// The local peer's ID.
    local_id: PeerId,
}

impl PubSub {
    /// Create a new pub/sub system with a random local peer ID.
    pub fn new() -> Self {
        Self {
            topics: RwLock::new(HashMap::new()),
            local_id: PeerId::random(),
        }
    }

    /// Create a new pub/sub system with the given local peer ID.
    pub fn with_peer_id(local_id: PeerId) -> Self {
        Self {
            topics: RwLock::new(HashMap::new()),
            local_id,
        }
    }

    /// Publish a message to a topic directly without creating a full Message struct.
    ///
    /// This is a convenience method for simpler applications.
    pub fn publish(&self, topic: &Topic, message: Message) -> Result<()> {
        if let Some(topic_info) = self.topics.read().get(topic) {
            let received = Arc::new(ReceivedMessage::new(message));
            topic_info.publish(received);
            Ok(())
        } else {
            Err(Error::Messaging(MessagingError::TopicNotFound(
                topic.to_string(),
            )))
        }
    }

    /// Subscribe to a topic.
    ///
    /// Returns a Subscription object that can be used to receive messages.
    pub fn subscribe(&self, topic: Topic, tx: tokio::sync::mpsc::Sender<Message>) -> Result<Subscription> {
        let mut topics = self.topics.write();

        // Create the topic if it doesn't exist
        if !topics.contains_key(&topic) {
            topics.insert(topic.clone(), TopicInfo::new());
        }

        let topic_info = topics.get_mut(&topic).unwrap();

        // Check if we've reached the maximum number of subscribers
        if topic_info.subscriber_count() >= DEFAULT_MAX_SUBSCRIBERS_PER_TOPIC {
            return Err(Error::Messaging(MessagingError::TooManySubscribers(
                topic.to_string(),
            )));
        }

        // Create a subscription with our local ID
        let (sender, receiver) = mpsc::channel(32);

        // Store a copy of the sender to forward messages
        let tx_clone = tx.clone();

        // Set up a separate channel for the tokio task to receive messages
        let (forward_tx, mut forward_rx) = tokio::sync::mpsc::channel::<Arc<ReceivedMessage>>(32);

        // Create a task to forward messages from topic to the provided sender
        tokio::spawn(async move {
            while let Some(received) = forward_rx.recv().await {
                let msg = (*received).message.clone();
                let _ = tx_clone.send(msg).await;
            }
        });

        // Create a separate channel for the subscription
        let (sub_tx, sub_rx) = mpsc::channel(32);

        // Add both subscribers
        topic_info.subscribers.insert(self.local_id.clone(), sender);

        // Create a unique ID for the subscription itself
        let subscriber_id = PeerId::random();
        topic_info.subscribers.insert(subscriber_id.clone(), sub_tx);

        // Create a task to forward messages to the forward channel
        let forward_tx_clone = forward_tx.clone();
        tokio::spawn(async move {
            let mut rx = receiver;
            while let Some(msg) = rx.next().await {
                let _ = forward_tx_clone.send(msg).await;
            }
        });

        Ok(Subscription::new(
            topic,
            subscriber_id,
            sub_rx,
            Arc::new(self.clone()),
        ))
    }

    /// Unsubscribe from a topic.
    pub fn unsubscribe(&self, topic: &Topic, subscriber_id: &PeerId) -> bool {
        let mut topics = self.topics.write();

        if let Some(topic_info) = topics.get_mut(topic) {
            // Remove the subscriber
            let removed = topic_info.remove_subscriber(subscriber_id);

            // If no more subscribers, remove the topic
            if !topic_info.has_subscribers() {
                topics.remove(topic);
            }

            removed
        } else {
            false
        }
    }

    /// Get the number of subscribers for a topic.
    pub fn subscriber_count(&self, topic: &Topic) -> usize {
        let topics = self.topics.read();

        if let Some(topic_info) = topics.get(topic) {
            topic_info.subscriber_count()
        } else {
            0
        }
    }

    /// Get all topics with subscribers.
    pub fn topics(&self) -> Vec<Topic> {
        let topics = self.topics.read();
        topics.keys().cloned().collect()
    }

    /// Handle an incoming message.
    ///
    /// Returns `true` if the message was for a topic and delivered to subscribers.
    pub fn handle_message(&self, message: Message) -> bool {
        // Only handle topic messages
        let Some(topic_str) = message.topic.as_ref() else {
            return false;
        };

        // Create a topic
        let Ok(topic) = Topic::new(topic_str) else {
            return false;
        };

        // Wrap as received message
        let received = ReceivedMessage::new(message);
        let received_arc = Arc::new(received);

        // Get the topic info
        let topics = self.topics.read();
        if let Some(topic_info) = topics.get(&topic) {
            // Publish to all subscribers
            topic_info.publish(received_arc);
            true
        } else {
            false
        }
    }
}

impl Clone for PubSub {
    fn clone(&self) -> Self {
        Self {
            topics: RwLock::new(HashMap::new()),
            local_id: self.local_id.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future::join_all;
    use tokio::runtime::Runtime;

    #[test]
    fn test_topic_matching() {
        // Create a topic
        let topic = Topic::new("chat/room1/user5").unwrap();

        // Test exact match
        assert!(topic.matches_pattern("chat/room1/user5"));

        // Test wildcard matches
        assert!(topic.matches_pattern("chat/*/user5"));
        assert!(topic.matches_pattern("chat/room1/*"));
        assert!(topic.matches_pattern("chat/*/*"));
        assert!(topic.matches_pattern("chat/#"));
        assert!(topic.matches_pattern("#"));

        // Test non-matches
        assert!(!topic.matches_pattern("chat/room2/user5"));
        assert!(!topic.matches_pattern("chat/room1/user5/extra"));
        assert!(!topic.matches_pattern("other/#"));
    }

    #[test]
    fn test_pubsub() {
        let rt = Runtime::new().unwrap();

        rt.block_on(async {
            let local_id = PeerId::random();
            let pubsub = PubSub::new(local_id.clone());

            // Create a topic
            let topic = Topic::new("test/topic").unwrap();

            // Create subscribers
            let mut subs = Vec::new();
            for _ in 0..3 {
                let subscriber_id = PeerId::random();
                let sub = pubsub.subscribe(&topic, subscriber_id).unwrap();
                subs.push(sub);
            }

            // Check subscriber count
            assert_eq!(pubsub.subscriber_count(&topic), 3);

            // Publish a message
            let payload = b"Hello, subscribers!".to_vec();
            pubsub.publish(&topic, payload.clone(), MessageOptions::default()).unwrap();

            // Collect messages from all subscribers
            let mut receive_futures = Vec::new();
            for sub in &mut subs {
                receive_futures.push(sub.next());
            }

            // Wait for all subscribers to receive the message
            let results = join_all(receive_futures).await;

            // Verify all subscribers received the message
            for result in results {
                let msg = result.unwrap();
                assert_eq!(msg.message.source, local_id);
                assert_eq!(msg.message.topic.as_ref().unwrap(), topic.as_str());
                assert_eq!(msg.message.payload, payload);
            }

            // Unsubscribe one subscriber
            subs.pop().unwrap().unsubscribe();
            assert_eq!(pubsub.subscriber_count(&topic), 2);

            // Publish another message
            let payload2 = b"Second message".to_vec();
            pubsub.publish(&topic, payload2.clone(), MessageOptions::default()).unwrap();

            // Collect messages from remaining subscribers
            let mut receive_futures = Vec::new();
            for sub in &mut subs {
                receive_futures.push(sub.next());
            }

            // Wait for all subscribers to receive the message
            let results = join_all(receive_futures).await;
            assert_eq!(results.len(), 2);

            // Drop all subscriptions
            drop(subs);

            // Give the background unsubscribe tasks time to run
            tokio::time::sleep(Duration::from_millis(10)).await;

            // Topic should be removed when all subscribers are gone
            assert_eq!(pubsub.subscriber_count(&topic), 0);
            assert!(pubsub.topics().is_empty());
        });
    }
}
