//! PeerId implementation for uniquely identifying peers.

use std::fmt;
use std::str::FromStr;

use rand::Rng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// A unique identifier for a peer in the network.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PeerId {
    /// The ID bytes. Fixed size of 32 bytes (sha256).
    bytes: [u8; 32],
}

impl PeerId {
    /// Create a new peer ID from a byte array.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self { bytes }
    }

    /// Generate a random peer ID.
    pub fn random() -> Self {
        let mut rng = rand::thread_rng();
        let mut bytes = [0u8; 32];
        rng.fill(&mut bytes);
        Self { bytes }
    }

    /// Generate a peer ID from a public key.
    pub fn from_public_key(key: &[u8]) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(key);
        let result = hasher.finalize();

        let mut bytes = [0u8; 32];
        bytes.copy_from_slice(&result);

        Self { bytes }
    }

    /// Get the bytes of this peer ID.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.bytes
    }

    /// Calculate the distance between this peer ID and another.
    pub fn distance(&self, other: &PeerId) -> Vec<u8> {
        self.bytes
            .iter()
            .zip(other.bytes.iter())
            .map(|(a, b)| a ^ b)
            .collect()
    }

    /// Calculate the XOR distance between two peer IDs.
    pub fn xor_distance(&self, other: &PeerId) -> Vec<u8> {
        self.distance(other)
    }

    /// Get the prefix length in bits.
    pub fn prefix_len(&self, other: &PeerId) -> usize {
        let distance = self.distance(other);

        for (i, &byte) in distance.iter().enumerate() {
            if byte != 0 {
                // Find the position of the first 1 bit
                for j in 0..8 {
                    if (byte & (1 << (7 - j))) != 0 {
                        return i * 8 + j;
                    }
                }
            }
        }

        // If all bits are zero, the IDs are the same
        distance.len() * 8
    }

    /// Check if this peer ID contains the given prefix.
    pub fn has_prefix(&self, prefix: &[u8], prefix_len: usize) -> bool {
        let bytes_to_check = prefix_len / 8;
        let remaining_bits = prefix_len % 8;

        // Check whole bytes
        for i in 0..bytes_to_check {
            if i >= prefix.len() || self.bytes[i] != prefix[i] {
                return false;
            }
        }

        // Check remaining bits
        if remaining_bits > 0 && bytes_to_check < prefix.len() {
            let mask = 0xFF_u8 << (8 - remaining_bits);
            if (self.bytes[bytes_to_check] & mask) != (prefix[bytes_to_check] & mask) {
                return false;
            }
        }

        true
    }
}

impl fmt::Display for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", hex::encode(&self.bytes))
    }
}

impl FromStr for PeerId {
    type Err = hex::FromHexError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bytes = hex::decode(s)?;
        if bytes.len() != 32 {
            return Err(hex::FromHexError::InvalidStringLength);
        }

        let mut result = [0u8; 32];
        result.copy_from_slice(&bytes);

        Ok(Self { bytes: result })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_peer_id_random() {
        let id1 = PeerId::random();
        let id2 = PeerId::random();

        // Two random IDs should be different
        assert_ne!(id1, id2);
    }

    #[test]
    fn test_peer_id_from_bytes() {
        let bytes = [42u8; 32];
        let id = PeerId::from_bytes(bytes);

        assert_eq!(id.as_bytes(), &bytes);
    }

    #[test]
    fn test_peer_id_display() {
        let bytes = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31];
        let id = PeerId::from_bytes(bytes);

        let expected = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        assert_eq!(id.to_string(), expected);
    }

    #[test]
    fn test_peer_id_from_str() {
        let hex = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let id = PeerId::from_str(hex).unwrap();

        let expected = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31];
        assert_eq!(id.as_bytes(), &expected);
    }

    #[test]
    fn test_peer_id_from_public_key() {
        let key = b"this is a test public key";
        let id = PeerId::from_public_key(key);

        // Hash should be deterministic
        let id2 = PeerId::from_public_key(key);
        assert_eq!(id, id2);
    }

    #[test]
    fn test_peer_id_distance() {
        let id1 = PeerId::from_bytes([0xFF; 32]);
        let id2 = PeerId::from_bytes([0x00; 32]);

        // Distance should be all 1s (XOR of 0xFF and 0x00)
        let distance = id1.distance(&id2);
        assert_eq!(distance, vec![0xFF; 32]);
    }

    #[test]
    fn test_peer_id_prefix_len() {
        let id1 = PeerId::from_bytes([0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);
        let id2 = PeerId::from_bytes([0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);

        // First bit is different
        assert_eq!(id1.prefix_len(&id2), 0);

        // Same ID should have 256-bit prefix
        assert_eq!(id1.prefix_len(&id1), 256);
    }

    #[test]
    fn test_peer_id_has_prefix() {
        let id = PeerId::from_bytes([0xA0, 0xB0, 0xC0, 0xD0, 0xE0, 0xF0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);

        // Test whole bytes
        assert!(id.has_prefix(&[0xA0, 0xB0, 0xC0], 24));
        assert!(!id.has_prefix(&[0xA0, 0xB0, 0xC1], 24));

        // Test partial bytes
        assert!(id.has_prefix(&[0xA0], 4)); // Just the first 4 bits
        assert!(!id.has_prefix(&[0xB0], 4)); // Should fail
    }
}
