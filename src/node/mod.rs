//! Node module for FMUS-P2P.
//!
//! This module provides the main Node type, which is the entry point for users
//! of this library. It manages the entire P2P stack and exposes a high-level API.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::channel::mpsc::{self, Receiver, Sender};
use futures::future::{self, Either};
use futures::stream::{FuturesUnordered, StreamExt};
use parking_lot::RwLock;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::constants::DEFAULT_P2P_PORT;
use crate::error::{Error, Result};
use crate::messaging::{Message, MessageOptions, MessageStore, PubSub, Subscription, Topic};
use crate::routing::{PeerId, RoutingTable};
use crate::transport::{
    Connection, ConnectionInfo, ConnectionOptions, Listener, Transport, TransportFactory,
    TransportOptions, TransportProtocol,
};

mod config;
mod event;

pub use config::{NodeConfig, NodeConfigBuilder};
pub use event::NodeEvent;

/// The main node type for the P2P network.
pub struct Node {
    /// The node's unique ID.
    id: PeerId,

    /// The node's configuration.
    config: NodeConfig,

    /// Available transports.
    transports: Vec<Arc<dyn Transport>>,

    /// The routing table.
    routing_table: Arc<RoutingTable>,

    /// Active connections.
    connections: Arc<RwLock<Vec<ConnectionHolder>>>,

    /// Active listeners.
    listeners: Arc<Mutex<Vec<ListenerHolder>>>,

    /// Background tasks.
    tasks: RwLock<Vec<JoinHandle<()>>>,

    /// Message store.
    message_store: Arc<MessageStore>,

    /// Publish/Subscribe system.
    pubsub: Arc<PubSub>,

    /// Event sender.
    event_sender: Sender<NodeEvent>,

    /// Event receiver.
    event_receiver: Mutex<Receiver<NodeEvent>>,
}

/// A holder for a connection.
struct ConnectionHolder {
    /// The connection.
    connection: Box<dyn Connection>,

    /// Whether the connection is active.
    active: bool,
}

/// A holder for a listener.
struct ListenerHolder {
    /// The listener.
    listener: Box<dyn Listener>,

    /// The transport protocol.
    protocol: TransportProtocol,

    /// The local address.
    local_addr: SocketAddr,
}

impl Node {
    /// Create a new node with the given configuration.
    pub async fn new(config: NodeConfig) -> Result<Self> {
        // Generate node ID if not provided
        let id = config.id.clone().unwrap_or_else(PeerId::random);

        // Create transport factory
        let factory = TransportFactory::new()
            .with_options(config.transport_options.clone());

        // Create transports
        let transports = factory.create_all()?;

        // Create routing table
        let routing_table = Arc::new(RoutingTable::new(id.clone()));

        // Create message store
        let message_store = Arc::new(MessageStore::new());

        // Create pubsub system
        let pubsub = Arc::new(PubSub::new(id.clone()));

        // Create event channel
        let (event_sender, event_receiver) = mpsc::channel(100);

        // Create the node
        let node = Self {
            id,
            config,
            transports,
            routing_table,
            connections: Arc::new(RwLock::new(Vec::new())),
            listeners: Arc::new(Mutex::new(Vec::new())),
            tasks: RwLock::new(Vec::new()),
            message_store,
            pubsub,
            event_sender,
            event_receiver: Mutex::new(event_receiver),
        };

        Ok(node)
    }

    /// Start the node.
    pub async fn start(&self) -> Result<()> {
        // Start listeners for each transport on the configured port
        let port = self.config.port.unwrap_or(DEFAULT_P2P_PORT);

        for transport in &self.transports {
            let protocol = transport.protocol();

            // Create listener address
            let addr = match self.config.bind_addr {
                Some(ip) => SocketAddr::new(ip, port),
                None => {
                    if protocol == TransportProtocol::Tcp || protocol == TransportProtocol::WebSocket {
                        // Use IPv4 for TCP and WebSocket
                        SocketAddr::new("0.0.0.0".parse().unwrap(), port)
                    } else {
                        // Use IPv6 for others (better for local network discovery)
                        SocketAddr::new("::".parse().unwrap(), port)
                    }
                }
            };

            // Start listener
            match transport.listen(addr).await {
                Ok(listener) => {
                    // Add to listeners
                    let mut listeners = self.listeners.lock().await;
                    listeners.push(ListenerHolder {
                        listener,
                        protocol,
                        local_addr: addr,
                    });
                }
                Err(e) => {
                    // Log the error but continue
                    tracing::warn!("Failed to start listener for {}: {}", protocol, e);
                }
            }
        }

        // Start background tasks
        self.start_background_tasks();

        // Connect to bootstrap peers
        for peer in &self.config.bootstrap_peers {
            match self.connect(peer.clone()).await {
                Ok(_) => {
                    tracing::info!("Connected to bootstrap peer: {}", peer);
                }
                Err(e) => {
                    tracing::warn!("Failed to connect to bootstrap peer {}: {}", peer, e);
                }
            }
        }

        // Emit started event
        self.emit_event(NodeEvent::Started).await;

        Ok(())
    }

    /// Stop the node.
    pub async fn stop(&self) -> Result<()> {
        // Emit stopping event
        self.emit_event(NodeEvent::Stopping).await;

        // Close all listeners
        let mut listeners = self.listeners.lock().await;
        for listener in listeners.iter_mut() {
            let _ = listener.listener.close().await;
        }
        listeners.clear();

        // Close all connections
        let mut connections = self.connections.write();
        for conn in connections.iter_mut() {
            let _ = conn.connection.close().await;
            conn.active = false;
        }
        connections.clear();

        // Cancel all tasks
        let mut tasks = self.tasks.write();
        for task in tasks.drain(..) {
            task.abort();
        }

        // Emit stopped event
        self.emit_event(NodeEvent::Stopped).await;

        Ok(())
    }

    /// Connect to a peer using their address.
    pub async fn connect(&self, addr: SocketAddr) -> Result<PeerId> {
        // Find a compatible transport
        let transport = self.find_transport_for_addr(&addr)
            .ok_or_else(|| Error::UnsupportedFeature(format!(
                "No compatible transport found for address: {}", addr
            )))?;

        // Connect to the peer
        let conn = transport.connect(
            addr,
            None,
            ConnectionOptions::default(),
        ).await?;

        let peer_id = conn.info().peer_id.clone();

        // Add to connections
        let mut connections = self.connections.write();
        connections.push(ConnectionHolder {
            connection: conn,
            active: true,
        });

        // Update routing table
        let _ = self.routing_table.update(crate::routing::routing_table::PeerInfo::new(
            peer_id.clone(),
            vec![addr],
        ));

        // Emit event
        self.emit_event(NodeEvent::PeerConnected(peer_id.clone())).await;

        Ok(peer_id)
    }

    /// Connect to a peer using their ID.
    pub async fn connect_to_peer_id(&self, peer_id: &PeerId) -> Result<()> {
        // Check if we're already connected
        if self.is_connected(peer_id) {
            return Ok(());
        }

        // Look up the peer in the routing table
        let peer_info = self.routing_table.get(peer_id)
            .ok_or_else(|| Error::not_found(format!("Peer not found: {}", peer_id)))?;

        // Try each address until we succeed
        for addr in &peer_info.addresses {
            match self.connect(*addr).await {
                Ok(_) => return Ok(()),
                Err(e) => {
                    tracing::debug!("Failed to connect to {} at {}: {}", peer_id, addr, e);
                }
            }
        }

        Err(Error::not_found(format!("Could not connect to peer: {}", peer_id)))
    }

    /// Disconnect from a peer.
    pub async fn disconnect(&self, peer_id: &PeerId) -> Result<()> {
        let mut connections = self.connections.write();

        // Find connections to this peer
        let mut to_remove = Vec::new();
        for (i, conn) in connections.iter().enumerate() {
            if conn.connection.info().peer_id == *peer_id {
                to_remove.push(i);
            }
        }

        // Close and remove connections (in reverse order to preserve indices)
        for i in to_remove.iter().rev() {
            if let Some(conn) = connections.get_mut(*i) {
                let _ = conn.connection.close().await;
                conn.active = false;
            }
            connections.remove(*i);
        }

        // Emit event if we disconnected
        if !to_remove.is_empty() {
            self.emit_event(NodeEvent::PeerDisconnected(peer_id.clone())).await;
            Ok(())
        } else {
            Err(Error::not_found(format!("Not connected to peer: {}", peer_id)))
        }
    }

    /// Send a message to a peer.
    pub async fn send(
        &self,
        peer_id: &PeerId,
        data: impl AsRef<[u8]>,
    ) -> Result<()> {
        self.send_with_options(peer_id, data, MessageOptions::default()).await
    }

    /// Send a message to a peer with options.
    pub async fn send_with_options(
        &self,
        peer_id: &PeerId,
        data: impl AsRef<[u8]>,
        options: MessageOptions,
    ) -> Result<()> {
        // Create the message
        let message = Message::new_direct(
            self.id.clone(),
            peer_id.clone(),
            data.as_ref().to_vec(),
            options,
        );

        // Store the message
        self.message_store.add(message.clone());

        // Find a connection to this peer
        let maybe_conn = {
            let connections = self.connections.read();
            connections.iter()
                .filter(|c| c.active && c.connection.info().peer_id == *peer_id)
                .map(|c| c.connection.clone())
                .next()
        };

        if let Some(conn) = maybe_conn {
            // Serialize the message
            let data = bincode::serialize(&message)
                .map_err(|e| Error::Serialization(format!("Failed to serialize message: {}", e)))?;

            // Send the message
            conn.send(data.into()).await?;

            Ok(())
        } else {
            // Try to connect if we're not already connected
            self.connect_to_peer_id(peer_id).await?;

            // Try again
            let connections = self.connections.read();
            let conn = connections.iter()
                .filter(|c| c.active && c.connection.info().peer_id == *peer_id)
                .map(|c| c.connection.clone())
                .next()
                .ok_or_else(|| Error::not_found(format!("Failed to connect to peer: {}", peer_id)))?;

            // Serialize the message
            let data = bincode::serialize(&message)
                .map_err(|e| Error::Serialization(format!("Failed to serialize message: {}", e)))?;

            // Send the message
            conn.send(data.into()).await?;

            Ok(())
        }
    }

    /// Publish a message to a topic.
    pub async fn publish(
        &self,
        topic: &str,
        data: impl AsRef<[u8]>,
    ) -> Result<()> {
        self.publish_with_options(topic, data, MessageOptions::default()).await
    }

    /// Publish a message to a topic with options.
    pub async fn publish_with_options(
        &self,
        topic: &str,
        data: impl AsRef<[u8]>,
        options: MessageOptions,
    ) -> Result<()> {
        // Create the topic
        let topic = Topic::new(topic)?;

        // Publish to local pubsub
        self.pubsub.publish(&topic, data.as_ref().to_vec(), options.clone())?;

        // Create the message for network distribution
        let message = Message::new_topic(
            self.id.clone(),
            topic.as_str().to_string(),
            data.as_ref().to_vec(),
            options,
        );

        // Store the message
        self.message_store.add(message.clone());

        // Broadcast to all connected peers
        self.broadcast_message(message).await?;

        Ok(())
    }

    /// Subscribe to a topic.
    pub async fn subscribe(&self, topic: &str) -> Result<Subscription> {
        // Create the topic
        let topic = Topic::new(topic)?;

        // Subscribe to the pubsub system
        self.pubsub.subscribe(&topic, self.id.clone())
    }

    /// Get the node's ID.
    pub fn id(&self) -> &PeerId {
        &self.id
    }

    /// Get the node's configuration.
    pub fn config(&self) -> &NodeConfig {
        &self.config
    }

    /// Get a stream of events from the node.
    pub async fn events(&self) -> Receiver<NodeEvent> {
        let mut receiver = self.event_receiver.lock().await;
        receiver.clone()
    }

    /// Lookup peers in the routing table.
    pub fn lookup_peers(&self, limit: usize) -> Vec<PeerId> {
        let peers = self.routing_table.get_all();
        peers.iter()
            .map(|p| p.id.clone())
            .take(limit)
            .collect()
    }

    /// Find peers close to a target ID.
    pub fn find_closest_peers(&self, target: &PeerId, limit: usize) -> Vec<PeerId> {
        let peers = self.routing_table.get_closest(target, limit);
        peers.iter()
            .map(|p| p.id.clone())
            .collect()
    }

    /// Check if a peer is connected.
    pub fn is_connected(&self, peer_id: &PeerId) -> bool {
        let connections = self.connections.read();
        connections.iter()
            .filter(|c| c.active)
            .any(|c| c.connection.info().peer_id == *peer_id)
    }

    /// Get information about connected peers.
    pub fn connected_peers(&self) -> Vec<PeerId> {
        let connections = self.connections.read();
        let mut peer_ids = HashSet::new();

        for conn in connections.iter().filter(|c| c.active) {
            peer_ids.insert(conn.connection.info().peer_id.clone());
        }

        peer_ids.into_iter().collect()
    }

    /// Find a transport that can handle the given address.
    fn find_transport_for_addr(&self, addr: &SocketAddr) -> Option<Arc<dyn Transport>> {
        for transport in &self.transports {
            if transport.can_dial(addr) {
                return Some(transport.clone());
            }
        }
        None
    }

    /// Start background tasks.
    fn start_background_tasks(&self) {
        let self_arc = Arc::new(self.clone());

        // Spawn a task to accept new connections
        let listeners_task = {
            let node = self_arc.clone();
            tokio::spawn(async move {
                node.accept_connections().await;
            })
        };

        // Spawn a task to handle incoming messages
        let incoming_task = {
            let node = self_arc.clone();
            tokio::spawn(async move {
                node.handle_incoming_messages().await;
            })
        };

        // Spawn a task to prune old messages
        let prune_task = {
            let node = self_arc.clone();
            tokio::spawn(async move {
                node.prune_old_messages().await;
            })
        };

        // Add tasks to the list
        let mut tasks = self.tasks.write();
        tasks.push(listeners_task);
        tasks.push(incoming_task);
        tasks.push(prune_task);
    }

    /// Accept new connections from all listeners.
    async fn accept_connections(&self) {
        loop {
            let listeners = self.listeners.lock().await;

            if listeners.is_empty() {
                // No listeners, sleep and try again
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }

            // Clone the listeners to avoid holding the lock
            let listeners: Vec<_> = listeners.iter()
                .map(|l| (l.listener.clone(), l.protocol))
                .collect();
            drop(listeners);

            // Create a future for each listener
            let mut accept_futures = FuturesUnordered::new();

            for (i, (listener, protocol)) in listeners.iter().enumerate() {
                let future = async move {
                    match listener.accept().await {
                        Ok(Some(conn)) => Some((i, conn)),
                        Ok(None) | Err(_) => None,
                    }
                };
                accept_futures.push(future);
            }

            // Wait for the first listener to accept a connection
            if let Some(Some((_, conn))) = accept_futures.next().await {
                // Add to connections
                let peer_id = conn.info().peer_id.clone();
                let addr = conn.info().remote_addr;

                let mut connections = self.connections.write();
                connections.push(ConnectionHolder {
                    connection: conn,
                    active: true,
                });

                // Update routing table
                let _ = self.routing_table.update(crate::routing::routing_table::PeerInfo::new(
                    peer_id.clone(),
                    vec![addr],
                ));

                // Emit event
                self.emit_event(NodeEvent::PeerConnected(peer_id.clone())).await;
            } else {
                // No connection accepted, sleep and try again
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }

    /// Handle incoming messages from all connections.
    async fn handle_incoming_messages(&self) {
        loop {
            // Get active connections
            let mut receive_futures = FuturesUnordered::new();

            {
                let mut connections = self.connections.write();
                for (i, conn) in connections.iter_mut().enumerate() {
                    if conn.active {
                        // Create a future to receive from this connection
                        let future = async move {
                            match conn.connection.receive().await {
                                Ok(Some(data)) => Some((i, data)),
                                Ok(None) => {
                                    // Connection closed
                                    conn.active = false;
                                    None
                                }
                                Err(_) => {
                                    // Error, mark as inactive
                                    conn.active = false;
                                    None
                                }
                            }
                        };
                        receive_futures.push(Either::Left(future));
                    }
                }
            }

            // If no active connections, sleep and try again
            if receive_futures.is_empty() {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }

            // Also add a timeout future
            let timeout_future = async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                None
            };
            receive_futures.push(Either::Right(timeout_future));

            // Wait for a message or timeout
            if let Some(Some((conn_idx, data))) = receive_futures.next().await {
                // Try to deserialize the message
                match bincode::deserialize::<Message>(&data) {
                    Ok(message) => {
                        // Store the message
                        self.message_store.add(message.clone());

                        // Check if this is a topic message
                        if message.is_topic() {
                            // Handle via pubsub
                            self.pubsub.handle_message(message.clone());
                        }

                        // Emit message received event
                        self.emit_event(NodeEvent::MessageReceived(
                            message.source.clone(),
                            message,
                        )).await;
                    }
                    Err(e) => {
                        tracing::warn!("Failed to deserialize message: {}", e);
                    }
                }
            }
        }
    }

    /// Periodically prune old messages.
    async fn prune_old_messages(&self) {
        loop {
            // Sleep for a while
            tokio::time::sleep(Duration::from_secs(60)).await;

            // Prune old messages
            let count = self.message_store.prune();
            if count > 0 {
                tracing::debug!("Pruned {} old messages", count);
            }
        }
    }

    /// Broadcast a message to all connected peers.
    async fn broadcast_message(&self, message: Message) -> Result<()> {
        // Serialize the message
        let data = bincode::serialize(&message)
            .map_err(|e| Error::Serialization(format!("Failed to serialize message: {}", e)))?;

        // Get all active connections
        let connections = self.connections.read();
        let active_conns: Vec<_> = connections.iter()
            .filter(|c| c.active)
            .map(|c| c.connection.clone())
            .collect();

        // Send to all connections
        let mut futures = Vec::new();
        for conn in active_conns {
            futures.push(conn.send(data.clone().into()));
        }

        // Wait for all sends to complete
        future::join_all(futures).await;

        Ok(())
    }

    /// Emit an event.
    async fn emit_event(&self, event: NodeEvent) {
        // Try to send the event, ignore errors
        let _ = self.event_sender.clone().try_send(event);
    }
}

impl Clone for Node {
    fn clone(&self) -> Self {
        // Create a new event channel
        let (event_sender, event_receiver) = mpsc::channel(100);

        Self {
            id: self.id.clone(),
            config: self.config.clone(),
            transports: self.transports.clone(),
            routing_table: self.routing_table.clone(),
            connections: self.connections.clone(),
            listeners: self.listeners.clone(),
            tasks: RwLock::new(Vec::new()),
            message_store: self.message_store.clone(),
            pubsub: self.pubsub.clone(),
            event_sender,
            event_receiver: Mutex::new(event_receiver),
        }
    }
}