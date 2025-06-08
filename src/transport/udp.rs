use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::stream::{Stream, StreamExt};
use parking_lot::Mutex;
use tokio::net::UdpSocket;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::timeout;

use crate::constants::{DEFAULT_BUFFER_SIZE, MAX_MESSAGE_SIZE};
use crate::error::{Error, Result, TransportError};
use crate::routing::PeerId;
use crate::transport::{
    Connection, ConnectionInfo, ConnectionOptions, ConnectionState, Listener, MessageStream,
    Transport, TransportOptions, TransportProtocol,
};
use crate::transport::options::UdpOptions;

/// UDP transport implementation.
pub struct UdpTransport {
    /// UDP transport options.
    options: UdpOptions,
}

impl UdpTransport {
    /// Create a new UDP transport with default options.
    pub fn new(options: UdpOptions) -> Self {
        Self { options }
    }

    /// Create a new UDP transport with specific options from TransportOptions.
    pub fn with_options(options: &TransportOptions) -> Result<Self> {
        Ok(Self {
            options: options.udp.clone(),
        })
    }

    /// Create a socket for the given address family.
    async fn create_socket(&self, addr: &SocketAddr) -> Result<UdpSocket> {
        let socket = match addr.ip() {
            IpAddr::V4(_) => UdpSocket::bind("0.0.0.0:0").await,
            IpAddr::V6(_) => UdpSocket::bind("[::]:0").await,
        }
        .map_err(|e| Error::Io(e))?;

        Ok(socket)
    }

    /// Create a message stream for the given address.
    pub async fn create_message_stream(
        &self,
        addr: SocketAddr,
        peer_id: Option<PeerId>,
        options: ConnectionOptions,
    ) -> Result<UdpMessageStream> {
        // Create and configure the socket
        let socket = self.create_socket(&addr).await?;

        // Connect the socket (for UdpSocket, this just sets the default send address)
        socket.connect(addr)
            .await
            .map_err(|e| Error::Io(e))?;

        // Get the local address
        let local_addr = socket.local_addr()
            .map_err(|e| Error::Internal(format!("Failed to get local address: {}", e)))?;

        // Create a connection info object
        let info = ConnectionInfo {
            local_addr,
            remote_addr: addr,
            protocol: TransportProtocol::Udp,
            peer_id: peer_id.unwrap_or_else(PeerId::random),
        };

        // Create connection
        let conn = UdpConnection {
            socket: Arc::new(socket),
            info,
            options,
            max_packet_size: self.options.max_packet_size,
            receive_buffer: BytesMut::with_capacity(self.options.max_packet_size),
        };

        Ok(conn.into_stream())
    }
}

#[async_trait]
impl Transport for UdpTransport {
    fn protocol(&self) -> TransportProtocol {
        TransportProtocol::Udp
    }

    fn can_dial(&self, _addr: &SocketAddr) -> bool {
        true // UDP can dial any address
    }

    async fn connect(
        &self,
        addr: SocketAddr,
        peer_id: Option<PeerId>,
        options: ConnectionOptions,
    ) -> Result<Box<dyn Connection>> {
        // Create and configure the socket
        let socket = self.create_socket(&addr).await?;

        // Connect the socket (for UdpSocket, this just sets the default send address)
        socket.connect(addr)
            .await
            .map_err(|e| Error::Io(e))?;

        // Get the local address
        let local_addr = socket.local_addr()
            .map_err(|e| Error::Internal(format!("Failed to get local address: {}", e)))?;

        // Create a connection info object
        let info = ConnectionInfo {
            local_addr,
            remote_addr: addr,
            protocol: TransportProtocol::Udp,
            peer_id: peer_id.unwrap_or_else(PeerId::random),
            // The rest of the fields are not in our ConnectionInfo definition
        };

        // Create connection
        let conn = UdpConnection {
            socket: Arc::new(socket),
            info,
            options,
            max_packet_size: self.options.max_packet_size,
            receive_buffer: BytesMut::with_capacity(self.options.max_packet_size),
        };

        Ok(Box::new(conn))
    }

    async fn listen(&self, addr: SocketAddr) -> Result<Box<dyn Listener>> {
        // Create a socket and bind to the address
        let socket = UdpSocket::bind(addr)
            .await
            .map_err(|e| Error::Io(e))?;

        // Create a listener
        let listener = UdpListener {
            socket: Arc::new(socket),
            local_addr: addr,
            options: ConnectionOptions::default(),
            peers: Arc::new(Mutex::new(HashMap::new())),
            max_packet_size: self.options.max_packet_size,
        };

        Ok(Box::new(listener))
    }
}

/// A UDP connection.
pub struct UdpConnection {
    /// The underlying UDP socket.
    socket: Arc<UdpSocket>,

    /// Connection info.
    info: ConnectionInfo,

    /// Connection options.
    options: ConnectionOptions,

    /// Maximum packet size.
    max_packet_size: usize,

    /// Receive buffer
    receive_buffer: BytesMut,
}

#[async_trait]
impl Connection for UdpConnection {
    fn info(&self) -> &ConnectionInfo {
        &self.info
    }

    async fn send(&self, data: Bytes) -> Result<()> {
        if data.len() > self.max_packet_size {
            return Err(Error::Messaging(crate::error::MessagingError::MessageTooLarge {
                size: data.len(),
                max: self.max_packet_size
            }));
        }

        self.socket
            .send(&data)
            .await
            .map_err(|e| Error::Io(e))?;

        Ok(())
    }

    async fn receive(&self) -> Result<Option<Bytes>> {
        let mut buf = vec![0u8; self.max_packet_size];

        match self.socket.recv(&mut buf).await {
            Ok(n) => {
                // Return the data
                Ok(Some(Bytes::copy_from_slice(&buf[..n])))
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                // No data available
                Ok(None)
            }
            Err(e) => {
                // Error reading from the socket
                Err(Error::Io(e))
            }
        }
    }

    async fn close(&self) -> Result<()> {
        // UdpSocket doesn't have a close method in tokio
        // The socket will be closed when it's dropped
        Ok(())
    }

    fn clone(&self) -> Box<dyn Connection> {
        Box::new(UdpConnection {
            socket: self.socket.clone(),
            info: self.info.clone(),
            options: self.options.clone(),
            max_packet_size: self.max_packet_size,
            receive_buffer: BytesMut::with_capacity(self.max_packet_size),
        })
    }
}

/// A UDP listener.
pub struct UdpListener {
    /// The underlying UDP socket.
    socket: Arc<UdpSocket>,

    /// Local address.
    local_addr: SocketAddr,

    /// Connection options.
    options: ConnectionOptions,

    /// Connected peers.
    peers: Arc<Mutex<HashMap<SocketAddr, (Arc<UdpSocket>, Sender<Result<Bytes>>)>>>,

    /// Maximum packet size.
    max_packet_size: usize,
}

#[async_trait]
impl Listener for UdpListener {
    fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    async fn accept(&self) -> Result<Option<Box<dyn Connection>>> {
        // Create a buffer to receive data
        let mut buf = vec![0u8; self.max_packet_size];

        // Receive data and sender address
        let (size, addr) = match self.socket.recv_from(&mut buf).await {
            Ok(result) => result,
            Err(e) => return Err(Error::Io(e)),
        };

        // Check if we already have a connection for this peer
        let mut peers = self.peers.lock();
        if let Some((socket, _)) = peers.get(&addr) {
            // Create connection info
            let info = ConnectionInfo {
                local_addr: self.local_addr,
                remote_addr: addr,
                protocol: TransportProtocol::Udp,
                peer_id: PeerId::random(), // Generate a random peer ID for now
            };

            // Create a connection
            let conn = UdpConnection {
                socket: socket.clone(),
                info,
                options: self.options.clone(),
                max_packet_size: self.max_packet_size,
                receive_buffer: BytesMut::with_capacity(self.max_packet_size),
            };

            return Ok(Some(Box::new(conn)));
        }

        // Create a new socket for this peer
        let socket = self.create_socket_for_peer(addr).await?;

        // Create a channel for the connection's message stream
        let (tx, _rx) = mpsc::channel(32);

        // Store the socket and sender in the peers map
        peers.insert(addr, (socket.clone(), tx.clone()));

        // Create connection info
        let info = ConnectionInfo {
            local_addr: self.local_addr,
            remote_addr: addr,
            protocol: TransportProtocol::Udp,
            peer_id: PeerId::random(), // Generate a random peer ID for now
        };

        // Create a connection
        let conn = UdpConnection {
            socket: socket.clone(),
            info,
            options: self.options.clone(),
            max_packet_size: self.max_packet_size,
            receive_buffer: BytesMut::with_capacity(self.max_packet_size),
        };

        // Send the initial received data to the connection
        let received_data = Bytes::copy_from_slice(&buf[..size]);
        if let Err(_) = tx.try_send(Ok(received_data)) {
            // If we can't send, it's not critical for the connection establishment
            // The next messages will be handled by the connection's receive method
        }

        Ok(Some(Box::new(conn)))
    }

    async fn close(&self) -> Result<()> {
        // Close all peer connections
        let peers = self.peers.lock().clone();
        for (_, (_, tx)) in peers {
            // Closing the sender will cause the receiver task to exit
            drop(tx);
        }

        // Clear the peers map
        self.peers.lock().clear();

        Ok(())
    }

    fn clone(&self) -> Box<dyn Listener> {
        Box::new(UdpListener {
            socket: self.socket.clone(),
            local_addr: self.local_addr,
            options: self.options.clone(),
            peers: self.peers.clone(),
            max_packet_size: self.max_packet_size,
        })
    }
}

impl UdpListener {
    /// Create a socket for a specific peer connection.
    async fn create_socket_for_peer(&self, addr: SocketAddr) -> Result<Arc<UdpSocket>> {
        // Create a new socket for this peer
        let peer_socket = match addr.ip() {
            IpAddr::V4(_) => UdpSocket::bind("0.0.0.0:0").await,
            IpAddr::V6(_) => UdpSocket::bind("[::]:0").await,
        }
        .map_err(|e| Error::Io(e))?;

        // Connect to the peer
        peer_socket
            .connect(addr)
            .await
            .map_err(|e| Error::Io(e))?;

        Ok(Arc::new(peer_socket))
    }

    /// Accept an incoming connection as a message stream.
    pub async fn accept_stream(&self) -> Result<Option<UdpMessageStream>> {
        match self.accept().await? {
            Some(conn) => {
                // Create a new UdpConnection from the accepted connection
                let info = conn.info().clone();

                // We need to recreate the UdpConnection
                let socket = self.create_socket_for_peer(info.remote_addr).await?;

                let udp_conn = UdpConnection {
                    socket,
                    info,
                    options: self.options.clone(),
                    max_packet_size: self.max_packet_size,
                    receive_buffer: BytesMut::with_capacity(self.max_packet_size),
                };

                Ok(Some(udp_conn.into_stream()))
            }
            None => Ok(None),
        }
    }
}

/// A stream of messages from a UDP connection.
pub struct UdpMessageStream {
    /// The underlying UDP connection.
    connection: UdpConnection,
}

#[async_trait]
impl MessageStream for UdpMessageStream {
    async fn receive(&mut self) -> Result<Option<Bytes>> {
        self.connection.receive().await
    }

    fn info(&self) -> &ConnectionInfo {
        &self.connection.info
    }
}

impl UdpConnection {
    /// Create a message stream from this connection.
    pub fn into_stream(self) -> UdpMessageStream {
        UdpMessageStream {
            connection: self,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future::join;
    use tokio::runtime::Runtime;

    /// Get a free local port.
    fn get_free_port() -> u16 {
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    }

    #[test]
    fn test_udp_transport_connect() {
        let rt = Runtime::new().unwrap();

        rt.block_on(async {
            let port = get_free_port();
            let addr = SocketAddr::new("127.0.0.1".parse().unwrap(), port);

            // Create and start a listener
            let transport = UdpTransport::new(UdpOptions::default());
            let listener = transport.listen(addr).await.unwrap();

            // Connect to the listener
            let connection = transport.connect(
                addr,
                None,
                ConnectionOptions::default(),
            ).await.unwrap();

            assert_eq!(connection.info().remote_addr, addr);
            assert_eq!(connection.info().protocol, TransportProtocol::Udp);

            // Close everything
            connection.close().await.unwrap();
            listener.close().await.unwrap();
        });
    }

    #[test]
    fn test_udp_send_receive() {
        let rt = Runtime::new().unwrap();

        rt.block_on(async {
            let port = get_free_port();
            let addr = SocketAddr::new("127.0.0.1".parse().unwrap(), port);

            // Create and start the listener
            let transport = UdpTransport::new(UdpOptions::default());
            let listener = transport.listen(addr).await.unwrap();

            // Connect to the listener
            let mut client = transport.create_message_stream(
                addr,
                None,
                ConnectionOptions::default(),
            ).await.unwrap();

            // Send test data
            let test_data = Bytes::from_static(b"Hello, UDP!");
            client.connection.send(test_data.clone()).await.unwrap();

            // Accept the connection
            let mut server_stream = listener.accept_stream().await.unwrap().unwrap();

            // Receive data from client
            let received = server_stream.receive().await.unwrap().unwrap();
            assert_eq!(received, test_data);

            // Send response
            let response = Bytes::from_static(b"Hello from server!");
            server_stream.connection.send(response.clone()).await.unwrap();

            // Receive response at client
            let received = client.receive().await.unwrap().unwrap();
            assert_eq!(received, response);

            // Close everything
            client.connection.close().await.unwrap();
            server_stream.connection.close().await.unwrap();
            listener.close().await.unwrap();
        });
    }
}
