//! Message module for the P2P network.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH, Instant};

use rand::{thread_rng, Rng};
use serde::{Deserialize, Serialize};
use serde_bytes;
use uuid::Uuid;
use chrono;

use crate::constants::DEFAULT_MESSAGE_TTL_SECS;
use crate::messaging::{MessageFlags, MessageId, Priority};
use crate::routing::PeerId;

/// A message in the P2P network.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    /// Unique identifier for the message.
    pub id: MessageId,

    /// Source peer ID.
    pub source: PeerId,

    /// Destination peer ID (None for broadcast/topic).
    pub destination: Option<PeerId>,

    /// Topic (None for direct messages).
    pub topic: Option<String>,

    /// Message payload.
    #[serde(with = "serde_bytes")]
    pub payload: Vec<u8>,

    /// Message flags.
    pub flags: MessageFlags,

    /// Message timestamp.
    pub timestamp: chrono::DateTime<chrono::Utc>,

    /// Message expiration time.
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,

    /// Sequence number for ordered delivery.
    pub sequence: Option<u64>,

    /// In reply to message ID.
    pub reply_to: Option<MessageId>,
}

/// Options for sending a message.
#[derive(Debug, Clone)]
pub struct MessageOptions {
    /// Time-to-live for the message.
    pub ttl: Duration,

    /// Whether the message requires delivery confirmation.
    pub reliable: bool,

    /// Message priority.
    pub priority: Priority,

    /// Whether the message should be encrypted.
    pub encrypted: bool,

    /// Whether to compress the message.
    pub compressed: bool,
}

impl Default for MessageOptions {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(DEFAULT_MESSAGE_TTL_SECS),
            reliable: true,
            priority: Priority::Normal,
            encrypted: true,
            compressed: false,
        }
    }
}

impl Message {
    /// Create a new simple message with just a payload.
    ///
    /// This is a convenience constructor for simple applications.
    pub fn new(payload: Vec<u8>) -> Self {
        let now = chrono::Utc::now();
        let expires_at = now.checked_add_signed(chrono::Duration::from_std(
            Duration::from_secs(DEFAULT_MESSAGE_TTL_SECS)
        ).unwrap());

        Self {
            id: MessageId::random(),
            source: PeerId::random(),
            destination: None,
            topic: None,
            payload,
            flags: MessageFlags::default(),
            timestamp: now,
            expires_at,
            sequence: None,
            reply_to: None,
        }
    }

    /// Get the payload as a UTF-8 string.
    pub fn payload_str(&self) -> Option<&str> {
        std::str::from_utf8(&self.payload).ok()
    }

    /// Check if the message is a direct message.
    pub fn is_direct(&self) -> bool {
        self.destination.is_some() && self.topic.is_none()
    }

    /// Check if the message is a topic message.
    pub fn is_topic(&self) -> bool {
        self.topic.is_some()
    }

    /// Check if the message is a reply.
    pub fn is_reply(&self) -> bool {
        self.reply_to.is_some()
    }

    /// Check if the message has expired.
    pub fn is_expired(&self) -> bool {
        if let Some(expires_at) = self.expires_at {
            expires_at < chrono::Utc::now()
        } else {
            false
        }
    }
}

impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_direct() {
            write!(
                f,
                "Direct message {} from {} to {}: {} bytes",
                self.id,
                self.source,
                self.destination.as_ref().unwrap(),
                self.payload.len()
            )
        } else if self.is_topic() {
            write!(
                f,
                "Topic message {} from {} to {}: {} bytes",
                self.id,
                self.source,
                self.topic.as_ref().unwrap(),
                self.payload.len()
            )
        } else {
            write!(
                f,
                "Unknown message {} from {}: {} bytes",
                self.id,
                self.source,
                self.payload.len()
            )
        }
    }
}

/// Generate a unique message ID.
fn generate_message_id() -> String {
    // Generate a UUID v4
    let uuid = Uuid::new_v4();

    // Add a random suffix to ensure uniqueness even in clusters
    let mut rng = thread_rng();
    let suffix: u32 = rng.gen();

    format!("{}-{:08x}", uuid, suffix)
}

/// Get the current timestamp in seconds since the UNIX epoch.
fn current_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards")
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_message_creation() {
        let payload = b"Hello, world!".to_vec();
        let msg = Message::new(payload.clone());

        assert!(!msg.is_direct());
        assert!(!msg.is_topic());
        assert!(!msg.is_reply());
        assert_eq!(msg.payload, payload);
        assert!(msg.expires_at.is_some());
        assert!(!msg.is_expired());
    }

    #[test]
    fn test_message_types() {
        let source = PeerId::random();
        let dest = PeerId::random();

        // Direct message
        let direct = Message::new_direct(
            source.clone(),
            dest.clone(),
            b"Hello!".to_vec(),
            MessageOptions::default(),
        );

        assert!(direct.is_direct());
        assert!(!direct.is_topic());
        assert_eq!(direct.target_peer(), Some(&dest));
        assert_eq!(direct.topic(), None);

        // Topic message
        let topic = Message::new_topic(
            source.clone(),
            "test/topic".to_string(),
            b"Hello, everyone!".to_vec(),
            MessageOptions::default(),
        );

        assert!(!topic.is_direct());
        assert!(topic.is_topic());
        assert_eq!(topic.target_peer(), None);
        assert_eq!(topic.topic(), Some("test/topic"));
    }

    #[test]
    fn test_message_expiry() {
        let source = PeerId::random();
        let dest = PeerId::random();

        // Message that never expires
        let mut options = MessageOptions::default();
        options.ttl = Duration::from_secs(0);

        let never_expires = Message::new_direct(
            source.clone(),
            dest.clone(),
            b"I never expire".to_vec(),
            options,
        );

        assert!(!never_expires.is_expired());

        // Message that expires quickly
        let mut options = MessageOptions::default();
        options.ttl = Duration::from_secs(1); // 1 second

        let expires_soon = Message {
            id: MessageId::random(),
            source,
            destination: Some(dest),
            topic: None,
            payload: b"I expire quickly".to_vec(),
            // Set timestamp to 2 seconds ago
            timestamp: chrono::Utc::now().saturating_sub(chrono::Duration::from_secs(2)),
            flags: MessageFlags::default(),
            expires_at: None,
            sequence: None,
            reply_to: None,
        };

        assert!(expires_soon.is_expired());
    }

    #[test]
    fn test_payload_str() {
        let source = PeerId::random();

        // Valid UTF-8
        let valid = Message::new_topic(
            source.clone(),
            "test".to_string(),
            "Hello, world!".as_bytes().to_vec(),
            MessageOptions::default(),
        );

        assert_eq!(valid.payload_str(), Some("Hello, world!"));

        // Invalid UTF-8
        let invalid = Message::new_topic(
            source.clone(),
            "test".to_string(),
            vec![0xFF, 0xFE, 0x00],
            MessageOptions::default(),
        );

        assert_eq!(invalid.payload_str(), None);
    }

    #[test]
    fn test_message_id_uniqueness() {
        // Generate 1000 IDs and make sure they're all unique
        let mut ids = std::collections::HashSet::new();

        for _ in 0..1000 {
            let id = generate_message_id();
            assert!(!ids.contains(&id), "Duplicate ID generated: {}", id);
            ids.insert(id);
        }
    }
}
