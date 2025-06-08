//! Node event module.

use crate::messaging::Message;
use crate::routing::PeerId;

/// Events emitted by a node.
#[derive(Debug, Clone)]
pub enum NodeEvent {
    /// The node has started.
    Started,

    /// The node is stopping.
    Stopping,

    /// The node has stopped.
    Stopped,

    /// A peer has connected.
    PeerConnected(PeerId),

    /// A peer has disconnected.
    PeerDisconnected(PeerId),

    /// A message has been received from a peer.
    MessageReceived(PeerId, Message),

    /// A message has been sent to a peer.
    MessageSent(PeerId, Message),

    /// An error has occurred.
    Error(String),

    /// A discovery event has occurred.
    Discovery(DiscoveryEvent),
}

/// Discovery events.
#[derive(Debug, Clone)]
pub enum DiscoveryEvent {
    /// A peer has been discovered.
    PeerDiscovered(PeerId),

    /// A peer has been updated.
    PeerUpdated(PeerId),

    /// A peer has been forgotten.
    PeerForgotten(PeerId),
}