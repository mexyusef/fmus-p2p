//! Error types for the FMUS P2P library.

use std::io;
use std::fmt;
use std::sync::Arc;
use thiserror::Error;
use std::result;

/// Result type for the FMUS P2P library.
pub type Result<T> = result::Result<T, Error>;

/// Error type for the FMUS P2P library.
#[derive(Error, Debug)]
pub enum Error {
    /// An error related to messaging.
    #[error("Messaging error: {0}")]
    Messaging(#[from] MessagingError),

    /// An error related to routing.
    #[error("Routing error: {0}")]
    Routing(String),

    /// An I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    /// A serialization error.
    #[error("Serialization error: {0}")]
    Serialization(String),

    /// A timeout error.
    #[error("Operation timed out")]
    Timeout,

    /// A connection error.
    #[error("Connection error: {0}")]
    Connection(String),

    /// A peer error.
    #[error("Peer error: {0}")]
    Peer(String),

    /// An internal error.
    #[error("Internal error: {0}")]
    Internal(String),
}

/// Error type for messaging operations.
#[derive(Error, Debug)]
pub enum MessagingError {
    /// Topic not found.
    #[error("Topic not found: {0}")]
    TopicNotFound(String),

    /// Too many subscribers for a topic.
    #[error("Too many subscribers for topic: {0}")]
    TooManySubscribers(String),

    /// Error with subscription.
    #[error("Subscription error: {0}")]
    SubscriptionError(String),

    /// Message is too large.
    #[error("Message too large: {size} bytes (max: {max} bytes)")]
    MessageTooLarge { size: usize, max: usize },

    /// Message has expired.
    #[error("Message has expired")]
    MessageExpired,

    /// Invalid message format.
    #[error("Invalid message format: {0}")]
    InvalidMessageFormat(String),

    /// Failed to send message.
    #[error("Failed to send message: {0}")]
    SendFailed(String),
}

/// Transport layer errors.
#[derive(Error, Debug)]
pub enum TransportError {
    /// Failed to bind to an address.
    #[error("Failed to bind to address: {0}")]
    Bind(io::Error),

    /// Failed to connect to a peer.
    #[error("Connection failed: {0}")]
    Connect(io::Error),

    /// An error during data transmission.
    #[error("Transmission error: {0}")]
    Transmission(io::Error),

    /// The connection was closed.
    #[error("Connection closed: {message}")]
    ConnectionClosed {
        /// A message describing why the connection was closed.
        message: String,
    },

    /// Protocol negotiation failed.
    #[error("Protocol negotiation failed: {0}")]
    ProtocolNegotiationFailed(String),

    /// Transport-specific error.
    #[error("Transport error: {0}")]
    Other(String),
}

/// Routing layer errors.
#[derive(Error, Debug)]
pub enum RoutingError {
    /// The peer ID is invalid.
    #[error("Invalid peer ID: {0}")]
    InvalidPeerId(String),

    /// The peer was not found.
    #[error("Peer not found: {0}")]
    PeerNotFound(Arc<str>),

    /// No route to the peer could be found.
    #[error("No route to peer: {0}")]
    NoRouteToPeer(Arc<str>),

    /// A routing table operation failed.
    #[error("Routing table error: {0}")]
    RoutingTableError(String),

    /// A DHT operation failed.
    #[error("DHT error: {0}")]
    DhtError(String),

    /// Routing-specific error.
    #[error("Routing error: {0}")]
    Other(String),
}

/// Security layer errors.
#[derive(Error, Debug)]
pub enum SecurityError {
    /// A cryptographic operation failed.
    #[error("Cryptographic error: {0}")]
    Cryptographic(String),

    /// A key is invalid.
    #[error("Invalid key: {0}")]
    InvalidKey(String),

    /// Signature verification failed.
    #[error("Signature verification failed")]
    SignatureVerificationFailed,

    /// Identity verification failed.
    #[error("Identity verification failed: {0}")]
    IdentityVerificationFailed(String),

    /// The certificate is invalid.
    #[error("Invalid certificate: {0}")]
    InvalidCertificate(String),

    /// The certificate has expired.
    #[error("Certificate expired")]
    CertificateExpired,

    /// Security-specific error.
    #[error("Security error: {0}")]
    Other(String),
}

/// Helper for constructing network-related errors.
impl Error {
    /// Create a new error indicating a timeout.
    pub fn timeout(_msg: impl fmt::Display) -> Self {
        Error::Timeout
    }

    /// Create a new error indicating an internal error.
    pub fn internal(msg: impl fmt::Display) -> Self {
        Error::Internal(msg.to_string())
    }

    /// Create a new error indicating a resource limit was reached.
    pub fn resource_limit(msg: impl fmt::Display) -> Self {
        Error::Connection(msg.to_string())
    }

    /// Create a new error indicating an entity was not found.
    pub fn not_found(msg: impl fmt::Display) -> Self {
        Error::Connection(msg.to_string())
    }

    /// Create a new error indicating permission was denied.
    pub fn permission_denied(msg: impl fmt::Display) -> Self {
        Error::Peer(msg.to_string())
    }

    /// Create a new error indicating a protocol violation.
    pub fn protocol(msg: impl fmt::Display) -> Self {
        Error::Peer(msg.to_string())
    }

    /// Create a new error indicating an authentication failure.
    pub fn authentication(msg: impl fmt::Display) -> Self {
        Error::Peer(msg.to_string())
    }

    /// Create a new error indicating an unsupported feature.
    pub fn unsupported_feature(msg: impl fmt::Display) -> Self {
        Error::Internal(msg.to_string())
    }
}

/// Helper for constructing transport-related errors.
impl TransportError {
    /// Create a new error indicating a connection closed.
    pub fn connection_closed(msg: impl fmt::Display) -> Self {
        TransportError::ConnectionClosed {
            message: msg.to_string(),
        }
    }

    /// Create a new error indicating protocol negotiation failed.
    pub fn protocol_negotiation_failed(msg: impl fmt::Display) -> Self {
        TransportError::ProtocolNegotiationFailed(msg.to_string())
    }

    /// Create a new transport-specific error.
    pub fn other(msg: impl fmt::Display) -> Self {
        TransportError::Other(msg.to_string())
    }
}