//! Node configuration module.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use crate::constants::DEFAULT_P2P_PORT;
use crate::routing::PeerId;
use crate::transport::TransportOptions;

/// Configuration for a node.
#[derive(Clone, Debug)]
pub struct NodeConfig {
    /// The node's ID. If not provided, a random ID will be generated.
    pub(crate) id: Option<PeerId>,

    /// The port to listen on for incoming connections.
    pub(crate) port: Option<u16>,

    /// The IP address to bind to. If not provided, will bind to all interfaces.
    pub(crate) bind_addr: Option<IpAddr>,

    /// Bootstrap peers to connect to on startup.
    pub(crate) bootstrap_peers: Vec<SocketAddr>,

    /// Transport options.
    pub(crate) transport_options: TransportOptions,

    /// Time to keep messages in the store.
    pub(crate) message_ttl: Duration,

    /// Maximum number of entries in the routing table.
    pub(crate) max_routing_table_size: usize,

    /// Enable discovery protocols.
    pub(crate) enable_discovery: bool,

    /// Maximum number of connections to maintain.
    pub(crate) max_connections: usize,

    /// Whether to automatically reconnect to peers.
    pub(crate) auto_reconnect: bool,

    /// Whether to accept incoming connections.
    pub(crate) accept_incoming: bool,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            id: None,
            port: Some(DEFAULT_P2P_PORT),
            bind_addr: None,
            bootstrap_peers: Vec::new(),
            transport_options: TransportOptions::default(),
            message_ttl: Duration::from_secs(3600), // 1 hour
            max_routing_table_size: 1000,
            enable_discovery: true,
            max_connections: 50,
            auto_reconnect: true,
            accept_incoming: true,
        }
    }
}

/// Builder for node configuration.
#[derive(Default)]
pub struct NodeConfigBuilder {
    config: NodeConfig,
}

impl NodeConfigBuilder {
    /// Create a new node configuration builder.
    pub fn new() -> Self {
        Self {
            config: NodeConfig::default(),
        }
    }

    /// Set the node's ID.
    pub fn with_id(mut self, id: PeerId) -> Self {
        self.config.id = Some(id);
        self
    }

    /// Set the port to listen on.
    pub fn with_port(mut self, port: u16) -> Self {
        self.config.port = Some(port);
        self
    }

    /// Set the IP address to bind to.
    pub fn with_bind_addr(mut self, addr: IpAddr) -> Self {
        self.config.bind_addr = Some(addr);
        self
    }

    /// Add a bootstrap peer.
    pub fn with_bootstrap_peer(mut self, addr: SocketAddr) -> Self {
        self.config.bootstrap_peers.push(addr);
        self
    }

    /// Add multiple bootstrap peers.
    pub fn with_bootstrap_peers(mut self, addrs: Vec<SocketAddr>) -> Self {
        self.config.bootstrap_peers.extend(addrs);
        self
    }

    /// Set transport options.
    pub fn with_transport_options(mut self, options: TransportOptions) -> Self {
        self.config.transport_options = options;
        self
    }

    /// Set the time to keep messages in the store.
    pub fn with_message_ttl(mut self, ttl: Duration) -> Self {
        self.config.message_ttl = ttl;
        self
    }

    /// Set the maximum number of entries in the routing table.
    pub fn with_max_routing_table_size(mut self, size: usize) -> Self {
        self.config.max_routing_table_size = size;
        self
    }

    /// Enable or disable discovery protocols.
    pub fn with_discovery(mut self, enable: bool) -> Self {
        self.config.enable_discovery = enable;
        self
    }

    /// Set the maximum number of connections to maintain.
    pub fn with_max_connections(mut self, max: usize) -> Self {
        self.config.max_connections = max;
        self
    }

    /// Enable or disable automatic reconnection to peers.
    pub fn with_auto_reconnect(mut self, enable: bool) -> Self {
        self.config.auto_reconnect = enable;
        self
    }

    /// Enable or disable accepting incoming connections.
    pub fn with_accept_incoming(mut self, enable: bool) -> Self {
        self.config.accept_incoming = enable;
        self
    }

    /// Build the configuration.
    pub fn build(self) -> NodeConfig {
        self.config
    }
}