use std::io;
use std::net::{IpAddr, SocketAddr, TcpStream as StdTcpStream};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::stream::StreamExt;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::timeout;

use crate::constants::{DEFAULT_BUFFER_SIZE, PROTOCOL_HEADER_SIZE};
use crate::error::{Error, Result, TransportError};
use crate::routing::PeerId;
use crate::transport::{
    Connection, ConnectionInfo, ConnectionOptions, Listener, MessageStream,
    Transport, TransportOptions, TransportProtocol,
};
use crate::transport::options::TcpOptions;
use crate::transport::utils::{read_length_prefixed, write_length_prefixed};
use crate::constants::{MAX_MESSAGE_SIZE};

/// TCP transport options.
#[derive(Debug, Clone)]
pub struct TcpOptions {
    /// Whether to enable TCP nodelay.
    pub nodelay: bool,

    /// TCP keepalive duration.
    pub keepalive: Option<std::time::Duration>,

    /// TCP receive buffer size.
    pub recv_buffer_size: Option<usize>,

    /// TCP send buffer size.
    pub send_buffer_size: Option<usize>,
}

impl Default for TcpOptions {
    fn default() -> Self {
        Self {
            nodelay: true,
            keepalive: Some(std::time::Duration::from_secs(30)),
            recv_buffer_size: None,
            send_buffer_size: None,
        }
    }
}

/// TCP transport implementation.
pub struct TcpTransport {
    /// TCP transport options.
    options: TcpOptions,
}

/// TCP connection.
pub struct TcpConnection {
    /// Connection info.
    info: ConnectionInfo,

    /// TCP stream.
    stream: Arc<AsyncMutex<TcpStream>>,

    /// Send buffer.
    send_buffer: BytesMut,

    /// Receive buffer.
    recv_buffer: BytesMut,

    /// Connection options.
    options: ConnectionOptions,
}

/// TCP listener.
pub struct TcpListener {
    /// Tokio TCP listener.
    listener: Arc<tokio::net::TcpListener>,

    /// Local address.
    local_addr: SocketAddr,

    /// Connection options.
    options: ConnectionOptions,
}

impl TcpTransport {
    /// Create a new TCP transport.
    pub fn new(options: TcpOptions) -> Self {
        Self { options }
    }

    /// Apply socket options to a TCP stream.
    async fn apply_socket_options(
        &self,
        stream: &TcpStream,
    ) -> Result<()> {
        let socket = stream.set_nodelay(self.options.nodelay)
            .map_err(|e| TransportError::Other(format!("Failed to set TCP_NODELAY: {}", e)))?;

        if let Some(size) = self.options.send_buffer_size {
            stream.set_send_buffer_size(size as u32)
                .map_err(|e| TransportError::Other(format!("Failed to set send buffer size: {}", e)))?;
        }

        if let Some(size) = self.options.recv_buffer_size {
            stream.set_recv_buffer_size(size as u32)
                .map_err(|e| TransportError::Other(format!("Failed to set receive buffer size: {}", e)))?;
        }

        if self.options.keepalive {
            let keepalive = self.options.keepalive_interval_secs
                .map(|secs| Duration::from_secs(secs));

            stream.set_keepalive(keepalive)
                .map_err(|e| TransportError::Other(format!("Failed to set keepalive: {}", e)))?;
        }

        Ok(())
    }

    /// Create a new TCP socket with the transport options applied.
    fn create_socket(&self, addr: &SocketAddr) -> Result<TcpSocket> {
        let socket = match addr {
            SocketAddr::V4(_) => TcpSocket::new_v4(),
            SocketAddr::V6(_) => TcpSocket::new_v6(),
        }.map_err(|e| TransportError::Other(format!("Failed to create socket: {}", e)))?;

        if let Some(size) = self.options.send_buffer_size {
            socket.set_send_buffer_size(size)
                .map_err(|e| TransportError::Other(format!("Failed to set send buffer size: {}", e)))?;
        }

        if let Some(size) = self.options.recv_buffer_size {
            socket.set_recv_buffer_size(size)
                .map_err(|e| TransportError::Other(format!("Failed to set receive buffer size: {}", e)))?;
        }

        Ok(socket)
    }
}

#[async_trait]
impl Transport for TcpTransport {
    fn protocol(&self) -> TransportProtocol {
        TransportProtocol::Tcp
    }

    async fn listen(&self, addr: SocketAddr) -> Result<Box<dyn Listener>> {
        let socket = self.create_socket(&addr)?;

        // Bind the socket
        socket.bind(addr)
            .map_err(|e| Error::Transport(TransportError::Bind(e)))?;

        // Start listening
        let listener = socket.listen(1024)
            .map_err(|e| Error::Transport(TransportError::Other(format!("Failed to listen: {}", e))))?;

        Ok(Box::new(TcpListener {
            listener: Arc::new(listener),
            local_addr: addr,
            options: ConnectionOptions::default(),
        }))
    }

    async fn connect(
        &self,
        addr: SocketAddr,
        peer_id: Option<PeerId>,
        options: ConnectionOptions,
    ) -> Result<Box<dyn Connection>> {
        // Create and configure the socket
        let socket = self.create_socket(&addr)?;

        // Connect with timeout
        let connect_future = socket.connect(addr);
        let stream = match timeout(options.timeout, connect_future).await {
            Ok(result) => result.map_err(|e| Error::Transport(TransportError::Connect(e)))?,
            Err(_) => return Err(Error::timeout(format!("Connection to {} timed out", addr))),
        };

        // Apply socket options
        self.apply_socket_options(&stream).await?;

        // Get the local address
        let local_addr = stream.local_addr()
            .map_err(|e| Error::Transport(TransportError::Other(format!("Failed to get local address: {}", e))))?;

        // Create the connection info
        let peer_id = peer_id.unwrap_or_else(PeerId::random);
        let info = ConnectionInfo {
            peer_id,
            remote_addr: addr,
            local_addr,
            protocol: TransportProtocol::Tcp,
            encrypted: false, // No encryption in the basic TCP transport
            reliable: true,   // TCP is reliable
            rtt: None,        // No RTT measurement yet
        };

        // Create the connection
        let connection = TcpConnection {
            info,
            stream: AsyncMutex::new(stream),
            send_buffer: BytesMut::with_capacity(options.max_message_size),
            recv_buffer: BytesMut::with_capacity(options.max_message_size),
            options,
        };

        Ok(Box::new(connection))
    }

    fn can_dial(&self, addr: &SocketAddr) -> bool {
        // TCP can dial both IPv4 and IPv6 addresses
        true
    }

    fn with_options(options: &TransportOptions) -> Result<Self> {
        #[cfg(feature = "tcp")]
        {
            Ok(Self {
                options: options.tcp.clone(),
            })
        }

        #[cfg(not(feature = "tcp"))]
        {
            Err(Error::UnsupportedFeature("TCP transport not enabled".to_string()))
        }
    }
}

#[async_trait]
impl Connection for TcpConnection {
    fn info(&self) -> &ConnectionInfo {
        &self.info
    }

    async fn send(&self, data: Bytes) -> Result<()> {
        // Check if the message is too large
        if data.len() > self.options.max_message_size {
            return Err(Error::InvalidInput(format!(
                "Message too large: {} > {}",
                data.len(),
                self.options.max_message_size
            )));
        }

        // Acquire the stream lock
        let mut stream = self.stream.lock().await;

        // Send the message length (4 bytes, big endian)
        let len = data.len() as u32;
        stream.write_u32(len).await?;

        // Send the data
        stream.write_all(&data).await?;

        // Flush the stream
        stream.flush().await?;

        Ok(())
    }

    async fn receive(&self) -> Result<Option<Bytes>> {
        // Acquire the stream lock
        let mut stream = self.stream.lock().await;

        // Read the message length (4 bytes, big endian)
        let len = match stream.read_u32().await {
            Ok(len) => len as usize,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                // Connection closed
                return Ok(None);
            }
            Err(e) => return Err(Error::Io(e)),
        };

        // Check if the message is too large
        if len > self.options.max_message_size {
            return Err(Error::InvalidInput(format!(
                "Message too large: {} > {}",
                len,
                self.options.max_message_size
            )));
        }

        // Read the data
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf).await?;

        Ok(Some(Bytes::from(buf)))
    }

    async fn close(&self) -> Result<()> {
        // Acquire the stream lock
        let mut stream = self.stream.lock().await;

        // Shutdown the stream
        stream.shutdown().await?;

        Ok(())
    }

    fn clone(&self) -> Box<dyn Connection> {
        Box::new(TcpConnection {
            info: self.info.clone(),
            stream: self.stream.clone(),
            send_buffer: BytesMut::with_capacity(self.options.max_message_size),
            recv_buffer: BytesMut::with_capacity(self.options.max_message_size),
            options: self.options.clone(),
        })
    }
}

#[async_trait]
impl Listener for TcpListener {
    async fn accept(&self) -> Result<Option<Box<dyn Connection>>> {
        // Accept a connection
        let (stream, remote_addr) = match self.listener.accept().await {
            Ok((stream, addr)) => (stream, addr),
            Err(e) => return Err(Error::Io(e)),
        };

        // Set TCP-specific options
        stream.set_nodelay(true)?;

        // Create a peer ID
        let peer_id = PeerId::random();

        // Get the local address
        let local_addr = stream.local_addr()?;

        // Create the connection info
        let info = ConnectionInfo {
            local_addr,
            remote_addr,
            peer_id,
            protocol: TransportProtocol::Tcp,
        };

        // Create the connection
        let connection = TcpConnection {
            info,
            stream: AsyncMutex::new(stream),
            send_buffer: BytesMut::with_capacity(self.options.max_message_size),
            recv_buffer: BytesMut::with_capacity(self.options.max_message_size),
            options: self.options.clone(),
        };

        Ok(Some(Box::new(connection)))
    }

    fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    async fn close(&self) -> Result<()> {
        // Nothing to do here, as tokio::net::TcpListener doesn't have a close method
        Ok(())
    }

    fn clone(&self) -> Box<dyn Listener> {
        Box::new(TcpListener {
            listener: self.listener.clone(),
            local_addr: self.local_addr,
            options: self.options.clone(),
        })
    }
}

/// A stream of messages from a TCP connection.
struct TcpMessageStream {
    /// The underlying TCP connection.
    connection: TcpConnection,
}

#[async_trait]
impl MessageStream for TcpMessageStream {
    async fn receive(&mut self) -> Result<Option<Bytes>> {
        self.connection.receive().await
    }

    fn info(&self) -> &ConnectionInfo {
        &self.connection.info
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
    fn test_tcp_transport() {
        let rt = Runtime::new().unwrap();

        rt.block_on(async {
            let port = get_free_port();
            let addr = SocketAddr::new("127.0.0.1".parse().unwrap(), port);

            // Create and start the listener
            let transport = TcpTransport::new(TcpOptions::default());
            let mut listener = transport.listen(addr).await.unwrap();

            // Connect to the listener
            let connect_future = transport.connect(
                addr,
                None,
                ConnectionOptions::default(),
            );

            // Accept the connection
            let accept_future = listener.accept();

            // Wait for both operations to complete
            let (client, server_opt) = join(connect_future, accept_future).await;
            let mut client = client.unwrap();
            let mut server = server_opt.unwrap().unwrap();

            // Test sending data from client to server
            let client_msg = Bytes::from_static(b"Hello from client");
            client.send(client_msg.clone()).await.unwrap();

            let received = server.receive().await.unwrap().unwrap();
            assert_eq!(received, client_msg);

            // Test sending data from server to client
            let server_msg = Bytes::from_static(b"Hello from server");
            server.send(server_msg.clone()).await.unwrap();

            let received = client.receive().await.unwrap().unwrap();
            assert_eq!(received, server_msg);

            // Close the connections
            client.close().await.unwrap();
            server.close().await.unwrap();
            listener.close().await.unwrap();
        });
    }
}