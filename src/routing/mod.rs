//! Routing module for peer-to-peer communication.
//!
//! This module provides the routing functionality for the P2P network,
//! including peer IDs, routing tables, and routing algorithms.

mod peer_id;
mod routing_table;

pub use routing_table::{PeerInfo, RoutingTable};

/// Re-export related types to make them available to users.

use std::fmt;
use std::str::FromStr;
use std::cmp::{Ord, Ordering, PartialOrd};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A peer identifier in the P2P network.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PeerId(Uuid);

impl PeerId {
    /// Generate a random peer ID.
    pub fn random() -> Self {
        Self(Uuid::new_v4())
    }

    /// Create a peer ID from a UUID.
    pub fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    /// Get the underlying UUID.
    pub fn as_uuid(&self) -> &Uuid {
        &self.0
    }

    /// Convert to a string representation.
    pub fn to_string(&self) -> String {
        self.0.to_string()
    }
}

impl fmt::Display for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for PeerId {
    type Err = uuid::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(Uuid::parse_str(s)?))
    }
}

impl PartialOrd for PeerId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PeerId {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.as_bytes().cmp(other.0.as_bytes())
    }
}

impl PeerId {
    /// Calculate the distance between two peer IDs.
    ///
    /// This is used for DHT routing and is usually a XOR metric.
    pub fn distance(&self, other: &Self) -> Vec<u8> {
        let a = self.0.as_bytes();
        let b = other.0.as_bytes();

        a.iter().zip(b.iter()).map(|(a, b)| a ^ b).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_peer_id() {
        let peer_id = PeerId::random();
        let s = peer_id.to_string();
        let parsed = PeerId::from_str(&s).unwrap();
        assert_eq!(peer_id, parsed);
    }
}
