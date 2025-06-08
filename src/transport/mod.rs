//! Transport module for the P2P network.
//!
//! This module provides the transport layer for the P2P network,
//! handling connections, listeners, and message transport over various protocols.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::routing::PeerId;

mod factory;
mod tcp;
mod options;
mod utils;
#[cfg(feature = "udp")]
pub mod udp;

pub use factory::TransportFactory;
pub use options::{ConnectionOptions, TransportOptions};

/// Transport protocol types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TransportProtocol {
    /// TCP transport.
    Tcp,

    /// UDP transport.
    Udp,

    /// WebSocket transport.
    WebSocket,

    /// QUIC transport.
    Quic,
}

impl fmt::Display for TransportProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TransportProtocol::Tcp => write!(f, "TCP"),
            TransportProtocol::Udp => write!(f, "UDP"),
            TransportProtocol::WebSocket => write!(f, "WebSocket"),
            TransportProtocol::Quic => write!(f, "QUIC"),
        }
    }
}

/// A transport provides connections and listeners for a specific protocol.
#[async_trait]
pub trait Transport: Send + Sync {
    /// Get the protocol this transport implements.
    fn protocol(&self) -> TransportProtocol;

    /// Check if this transport can dial the given address.
    fn can_dial(&self, addr: &SocketAddr) -> bool;

    /// Connect to a peer.
    async fn connect(
        &self,
        addr: SocketAddr,
        peer_id: Option<PeerId>,
        options: ConnectionOptions,
    ) -> Result<Box<dyn Connection>>;

    /// Listen for incoming connections.
    async fn listen(&self, addr: SocketAddr) -> Result<Box<dyn Listener>>;
}

/// Information about a connection.
#[derive(Debug, Clone)]
pub struct ConnectionInfo {
    /// The local address.
    pub local_addr: SocketAddr,

    /// The remote address.
    pub remote_addr: SocketAddr,

    /// The peer ID.
    pub peer_id: PeerId,

    /// The transport protocol.
    pub protocol: TransportProtocol,
}

/// A connection to a peer.
#[async_trait]
pub trait Connection: Send + Sync {
    /// Get information about the connection.
    fn info(&self) -> &ConnectionInfo;

    /// Send data to the peer.
    async fn send(&self, data: Bytes) -> Result<()>;

    /// Receive data from the peer.
    async fn receive(&self) -> Result<Option<Bytes>>;

    /// Close the connection.
    async fn close(&self) -> Result<()>;

    /// Clone the connection.
    fn clone(&self) -> Box<dyn Connection>;
}

/// A listener for incoming connections.
#[async_trait]
pub trait Listener: Send + Sync {
    /// Accept an incoming connection.
    async fn accept(&self) -> Result<Option<Box<dyn Connection>>>;

    /// Get the local address.
    fn local_addr(&self) -> SocketAddr;

    /// Close the listener.
    async fn close(&self) -> Result<()>;

    /// Clone the listener.
    fn clone(&self) -> Box<dyn Listener>;
}

/// Connection options for establishing a transport connection.
#[derive(Debug, Clone)]
pub struct ConnectionOptions {
    /// Timeout for connection establishment.
    pub timeout: Duration,

    /// Whether the connection should be encrypted.
    pub encrypted: bool,

    /// Whether the connection should be reliable.
    pub reliable: bool,

    /// Additional transport-specific options.
    pub transport_options: TransportOptions,
}

impl Default for ConnectionOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
            encrypted: true,
            reliable: true,
            transport_options: TransportOptions::default(),
        }
    }
}

/// Transport-specific connection options.
#[derive(Debug, Clone, Default)]
pub struct TransportOptions {
    /// TCP-specific options.
    #[cfg(feature = "tcp")]
    pub tcp: tcp::TcpOptions,

    /// UDP-specific options.
    #[cfg(feature = "udp")]
    pub udp: udp::UdpOptions,

    /// QUIC-specific options.
    #[cfg(feature = "quic")]
    pub quic: quic::QuicOptions,

    /// WebSocket-specific options.
    #[cfg(feature = "websocket")]
    pub websocket: websocket::WebSocketOptions,
}

/// A stream of messages from a connection.
#[async_trait]
pub trait MessageStream: Send + Sync + 'static {
    /// Receive a message from the stream.
    ///
    /// Returns `None` when the stream is closed.
    async fn receive(&mut self) -> Result<Option<Bytes>>;

    /// Get information about this connection.
    fn info(&self) -> &ConnectionInfo;
}