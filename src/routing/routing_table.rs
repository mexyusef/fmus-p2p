//! Routing table implementation.

use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;

use crate::constants::DEFAULT_ROUTING_TABLE_SIZE;
use crate::routing::PeerId;

/// Information about a peer in the routing table.
#[derive(Debug, Clone)]
pub struct PeerInfo {
    /// The peer's ID.
    pub id: PeerId,

    /// The peer's known addresses.
    pub addresses: Vec<SocketAddr>,

    /// When this peer was last seen.
    pub last_seen: Instant,

    /// Estimated round-trip time to this peer, if known.
    pub rtt: Option<Duration>,

    /// Estimated connection quality (0.0 to 1.0).
    pub quality: f32,

    /// Whether this peer is a bootstrap node.
    pub is_bootstrap: bool,

    /// Whether this peer is a relay.
    pub is_relay: bool,

    /// Protocol versions supported by this peer.
    pub protocols: Vec<String>,
}

impl PeerInfo {
    /// Create a new peer info.
    pub fn new(id: PeerId, addresses: Vec<SocketAddr>) -> Self {
        Self {
            id,
            addresses,
            last_seen: Instant::now(),
            rtt: None,
            quality: 1.0,
            is_bootstrap: false,
            is_relay: false,
            protocols: Vec::new(),
        }
    }

    /// Update the last seen time.
    pub fn update_last_seen(&mut self) {
        self.last_seen = Instant::now();
    }

    /// Add an address if it's not already present.
    pub fn add_address(&mut self, addr: SocketAddr) {
        if !self.addresses.contains(&addr) {
            self.addresses.push(addr);
        }
    }

    /// Update the RTT.
    pub fn update_rtt(&mut self, rtt: Duration) {
        self.rtt = Some(rtt);
    }

    /// Check if this peer info is stale.
    pub fn is_stale(&self, max_age: Duration) -> bool {
        Instant::now().duration_since(self.last_seen) > max_age
    }
}

/// Routing table for the P2P network.
pub struct RoutingTable {
    /// The local node's ID.
    local_id: PeerId,

    /// Peers by ID.
    peers: RwLock<BTreeMap<PeerId, PeerInfo>>,

    /// Addresses to peer IDs mapping.
    addresses: RwLock<BTreeMap<SocketAddr, PeerId>>,

    /// Maximum number of peers to track.
    max_size: usize,

    /// Maximum age for peer entries.
    max_age: Duration,
}

impl RoutingTable {
    /// Create a new routing table.
    pub fn new(local_id: PeerId) -> Self {
        Self {
            local_id,
            peers: RwLock::new(BTreeMap::new()),
            addresses: RwLock::new(BTreeMap::new()),
            max_size: DEFAULT_ROUTING_TABLE_SIZE,
            max_age: Duration::from_secs(3600), // 1 hour
        }
    }

    /// Create a new routing table with a custom maximum size.
    pub fn with_max_size(local_id: PeerId, max_size: usize) -> Self {
        Self {
            local_id,
            peers: RwLock::new(BTreeMap::new()),
            addresses: RwLock::new(BTreeMap::new()),
            max_size,
            max_age: Duration::from_secs(3600), // 1 hour
        }
    }

    /// Add or update a peer in the routing table.
    pub fn update(&self, mut info: PeerInfo) -> Result<(), String> {
        // Don't add ourselves
        if info.id == self.local_id {
            return Err("Cannot add self to routing table".to_string());
        }

        let mut peers = self.peers.write();
        let mut addresses = self.addresses.write();

        // If we already have this peer, update the entry
        if let Some(existing) = peers.get_mut(&info.id) {
            // Update last seen
            existing.update_last_seen();

            // Add any new addresses
            for addr in &info.addresses {
                existing.add_address(*addr);
                addresses.insert(*addr, info.id.clone());
            }

            // Update RTT if provided
            if let Some(rtt) = info.rtt {
                existing.update_rtt(rtt);
            }

            // Update other fields if they're set
            if info.is_bootstrap {
                existing.is_bootstrap = true;
            }

            if info.is_relay {
                existing.is_relay = true;
            }

            if !info.protocols.is_empty() {
                existing.protocols = info.protocols;
            }

            return Ok(());
        }

        // If we're at capacity, remove the oldest peer
        if peers.len() >= self.max_size {
            let oldest = peers
                .iter()
                .min_by_key(|(_, p)| p.last_seen)
                .map(|(id, _)| id.clone());

            if let Some(id) = oldest {
                if let Some(peer) = peers.remove(&id) {
                    // Remove addresses
                    for addr in &peer.addresses {
                        addresses.remove(addr);
                    }
                }
            }
        }

        // Add the new peer
        let id = info.id.clone();

        // Add addresses
        for addr in &info.addresses {
            addresses.insert(*addr, id.clone());
        }

        // Insert the peer
        peers.insert(id, info);

        Ok(())
    }

    /// Get a peer by ID.
    pub fn get(&self, id: &PeerId) -> Option<PeerInfo> {
        let peers = self.peers.read();
        peers.get(id).cloned()
    }

    /// Get a peer by address.
    pub fn get_by_addr(&self, addr: &SocketAddr) -> Option<PeerInfo> {
        let addresses = self.addresses.read();
        let peers = self.peers.read();

        if let Some(id) = addresses.get(addr) {
            peers.get(id).cloned()
        } else {
            None
        }
    }

    /// Remove a peer from the routing table.
    pub fn remove(&self, id: &PeerId) -> Option<PeerInfo> {
        let mut peers = self.peers.write();
        let mut addresses = self.addresses.write();

        if let Some(peer) = peers.remove(id) {
            // Remove addresses
            for addr in &peer.addresses {
                addresses.remove(addr);
            }

            Some(peer)
        } else {
            None
        }
    }

    /// Get all peers in the routing table.
    pub fn get_all(&self) -> Vec<PeerInfo> {
        let peers = self.peers.read();
        peers.values().cloned().collect()
    }

    /// Get the number of peers in the routing table.
    pub fn len(&self) -> usize {
        let peers = self.peers.read();
        peers.len()
    }

    /// Check if the routing table is empty.
    pub fn is_empty(&self) -> bool {
        let peers = self.peers.read();
        peers.is_empty()
    }

    /// Prune stale peers.
    pub fn prune(&self) -> usize {
        let mut peers = self.peers.write();
        let mut addresses = self.addresses.write();

        let max_age = self.max_age;
        let stale = peers
            .iter()
            .filter(|(_, p)| p.is_stale(max_age))
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();

        let mut count = 0;
        for id in stale {
            if let Some(peer) = peers.remove(&id) {
                // Remove addresses
                for addr in &peer.addresses {
                    addresses.remove(addr);
                }

                count += 1;
            }
        }

        count
    }

    /// Get peers closest to a target ID.
    pub fn get_closest(&self, target: &PeerId, limit: usize) -> Vec<PeerInfo> {
        let peers = self.peers.read();

        // Sort peers by XOR distance to the target
        let mut sorted = peers
            .values()
            .map(|p| (target.distance(&p.id), p.clone()))
            .collect::<Vec<_>>();

        sorted.sort_by(|a, b| a.0.cmp(&b.0));

        // Take the closest `limit` peers
        sorted.into_iter().take(limit).map(|(_, p)| p).collect()
    }

    /// Set the maximum size of the routing table.
    pub fn set_max_size(&mut self, max_size: usize) {
        self.max_size = max_size;

        // Prune if we're over the new limit
        let mut peers = self.peers.write();
        let mut addresses = self.addresses.write();

        if peers.len() > max_size {
            // Sort peers by last seen (oldest first)
            let mut sorted = peers
                .iter()
                .map(|(id, p)| (id.clone(), p.last_seen))
                .collect::<Vec<_>>();

            sorted.sort_by_key(|(_, t)| *t);

            // Remove the oldest peers until we're at the new max size
            for (id, _) in sorted.iter().take(peers.len() - max_size) {
                if let Some(peer) = peers.remove(id) {
                    // Remove addresses
                    for addr in &peer.addresses {
                        addresses.remove(addr);
                    }
                }
            }
        }
    }

    /// Set the maximum age for peer entries.
    pub fn set_max_age(&mut self, max_age: Duration) {
        self.max_age = max_age;
    }

    /// Get the local node's ID.
    pub fn local_id(&self) -> &PeerId {
        &self.local_id
    }

    /// Get all known protocols across all peers.
    pub fn known_protocols(&self) -> HashSet<String> {
        let peers = self.peers.read();
        let mut protocols = HashSet::new();

        for peer in peers.values() {
            for protocol in &peer.protocols {
                protocols.insert(protocol.clone());
            }
        }

        protocols
    }

    /// Find peers that support a specific protocol.
    pub fn find_by_protocol(&self, protocol: &str) -> Vec<PeerInfo> {
        let peers = self.peers.read();
        peers
            .values()
            .filter(|p| p.protocols.iter().any(|p| p == protocol))
            .cloned()
            .collect()
    }

    /// Find peers that are bootstrap nodes.
    pub fn find_bootstrap_peers(&self) -> Vec<PeerInfo> {
        let peers = self.peers.read();
        peers
            .values()
            .filter(|p| p.is_bootstrap)
            .cloned()
            .collect()
    }

    /// Find peers that are relay nodes.
    pub fn find_relay_peers(&self) -> Vec<PeerInfo> {
        let peers = self.peers.read();
        peers
            .values()
            .filter(|p| p.is_relay)
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, SocketAddrV4};

    #[test]
    fn test_routing_table_basic() {
        let local_id = PeerId::random();
        let table = RoutingTable::new(local_id.clone());

        // Initially empty
        assert!(table.is_empty());
        assert_eq!(table.len(), 0);

        // Add a peer
        let peer_id = PeerId::random();
        let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 4001));
        let info = PeerInfo::new(peer_id.clone(), vec![addr]);

        assert!(table.update(info).is_ok());

        // Now has one peer
        assert!(!table.is_empty());
        assert_eq!(table.len(), 1);

        // Get the peer
        let retrieved = table.get(&peer_id);
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().id, peer_id);

        // Get by address
        let by_addr = table.get_by_addr(&addr);
        assert!(by_addr.is_some());
        assert_eq!(by_addr.unwrap().id, peer_id);

        // Remove the peer
        let removed = table.remove(&peer_id);
        assert!(removed.is_some());
        assert_eq!(removed.unwrap().id, peer_id);

        // Now empty again
        assert!(table.is_empty());
    }

    #[test]
    fn test_routing_table_max_size() {
        let local_id = PeerId::random();
        let max_size = 5;
        let table = RoutingTable::with_max_size(local_id.clone(), max_size);

        // Add max_size + 1 peers
        for i in 0..max_size + 1 {
            let peer_id = PeerId::random();
            let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 4001 + i as u16));
            let info = PeerInfo::new(peer_id.clone(), vec![addr]);

            assert!(table.update(info).is_ok());
        }

        // Should only have max_size peers
        assert_eq!(table.len(), max_size);
    }

    #[test]
    fn test_routing_table_update() {
        let local_id = PeerId::random();
        let table = RoutingTable::new(local_id.clone());

        // Add a peer
        let peer_id = PeerId::random();
        let addr1 = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 4001));
        let info = PeerInfo::new(peer_id.clone(), vec![addr1]);

        assert!(table.update(info).is_ok());

        // Update with a new address
        let addr2 = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 4002));
        let info = PeerInfo::new(peer_id.clone(), vec![addr2]);

        assert!(table.update(info).is_ok());

        // Get the peer
        let retrieved = table.get(&peer_id).unwrap();

        // Should have both addresses
        assert_eq!(retrieved.addresses.len(), 2);
        assert!(retrieved.addresses.contains(&addr1));
        assert!(retrieved.addresses.contains(&addr2));
    }

    #[test]
    fn test_routing_table_closest() {
        let local_id = PeerId::random();
        let table = RoutingTable::new(local_id.clone());

        // Add some peers
        for _ in 0..10 {
            let peer_id = PeerId::random();
            let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 4001));
            let info = PeerInfo::new(peer_id.clone(), vec![addr]);

            assert!(table.update(info).is_ok());
        }

        // Get closest peers to a target
        let target = PeerId::random();
        let closest = table.get_closest(&target, 5);

        // Should have 5 peers
        assert_eq!(closest.len(), 5);

        // First peer should be closest
        let first_distance = target.distance(&closest[0].id);

        for peer in &closest[1..] {
            let distance = target.distance(&peer.id);
            assert!(distance >= first_distance);
        }
    }

    #[test]
    fn test_routing_table_prune() {
        let local_id = PeerId::random();
        let mut table = RoutingTable::new(local_id.clone());

        // Add some peers
        for i in 0..5 {
            let peer_id = PeerId::random();
            let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 4001 + i as u16));
            let mut info = PeerInfo::new(peer_id.clone(), vec![addr]);

            // Set last_seen far in the past for some peers
            if i < 2 {
                info.last_seen = Instant::now() - Duration::from_secs(7200); // 2 hours ago
            }

            assert!(table.update(info).is_ok());
        }

        // Set a smaller max age
        table.set_max_age(Duration::from_secs(3600)); // 1 hour

        // Prune stale peers
        let pruned = table.prune();

        // Should have pruned 2 peers
        assert_eq!(pruned, 2);
        assert_eq!(table.len(), 3);
    }
}
