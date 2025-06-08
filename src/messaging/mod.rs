//! Messaging module for the P2P network.
//!
//! This module provides the messaging functionality for the P2P network,
//! including message types, publish/subscribe, and message storage.

use std::fmt;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::constants::DEFAULT_MESSAGE_TTL_SECS;
use crate::routing::PeerId;

mod message;
mod message_store;
mod pubsub;

pub use message::{Message, MessageOptions};
pub use message_store::MessageStore;
pub use pubsub::{PubSub, Subscription, Topic};

/// A unique identifier for a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MessageId(Uuid);

impl MessageId {
    /// Generate a new random message ID.
    pub fn random() -> Self {
        Self(Uuid::new_v4())
    }

    /// Create a message ID from a UUID.
    pub fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    /// Get the underlying UUID.
    pub fn as_uuid(&self) -> &Uuid {
        &self.0
    }
}

impl fmt::Display for MessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Default for MessageId {
    fn default() -> Self {
        Self::random()
    }
}

/// Priority level for messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Priority {
    /// Low priority.
    Low,

    /// Normal priority.
    Normal,

    /// High priority.
    High,

    /// Critical priority.
    Critical,
}

impl Priority {
    /// Get the numeric value of this priority.
    pub fn as_u8(&self) -> u8 {
        match self {
            Self::Low => 0,
            Self::Normal => 1,
            Self::High => 2,
            Self::Critical => 3,
        }
    }
}

impl Default for Priority {
    fn default() -> Self {
        Self::Normal
    }
}

/// Flags for a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageFlags {
    /// Whether the message requires acknowledgment.
    pub ack_required: bool,

    /// Whether the message is encrypted.
    pub encrypted: bool,

    /// Whether the message is compressed.
    pub compressed: bool,

    /// The message priority.
    pub priority: Priority,

    /// Whether this is a system message.
    pub system: bool,
}

impl Default for MessageFlags {
    fn default() -> Self {
        Self {
            ack_required: true,
            encrypted: true,
            compressed: false,
            priority: Priority::Normal,
            system: false,
        }
    }
}

/// A message received from the network.
pub struct ReceivedMessage {
    /// The message.
    pub message: Message,

    /// When the message was received.
    pub received_at: Instant,
}

impl ReceivedMessage {
    /// Create a new received message.
    pub fn new(message: Message) -> Self {
        Self {
            message,
            received_at: Instant::now(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_message_id() {
        let id = MessageId::random();
        assert_ne!(id, MessageId::random());

        let uuid = Uuid::new_v4();
        let id_from_uuid = MessageId::from_uuid(uuid);
        assert_eq!(id_from_uuid.as_uuid(), &uuid);
    }
}
