//! Options for transports and connections.

use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Options for establishing a connection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionOptions {
    /// Connection timeout.
    pub timeout: Duration,

    /// Whether to use encryption.
    pub encrypt: bool,

    /// Whether to compress data.
    pub compress: bool,

    /// Maximum message size in bytes.
    pub max_message_size: usize,

    /// Whether to keep the connection alive.
    pub keep_alive: bool,

    /// Keep alive interval.
    pub keep_alive_interval: Duration,
}

impl Default for ConnectionOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(10),
            encrypt: true,
            compress: false,
            max_message_size: 1024 * 1024, // 1 MB
            keep_alive: true,
            keep_alive_interval: Duration::from_secs(30),
        }
    }
}

/// Options for all transports.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransportOptions {
    /// TCP transport options.
    pub tcp: TcpOptions,

    /// UDP transport options.
    pub udp: UdpOptions,

    /// WebSocket transport options.
    pub websocket: WebSocketOptions,

    /// QUIC transport options.
    pub quic: QuicOptions,
}

impl Default for TransportOptions {
    fn default() -> Self {
        Self {
            tcp: TcpOptions::default(),
            udp: UdpOptions::default(),
            websocket: WebSocketOptions::default(),
            quic: QuicOptions::default(),
        }
    }
}

/// Options for TCP transport.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TcpOptions {
    /// Whether to enable TCP nodelay.
    pub nodelay: bool,

    /// TCP keepalive duration.
    pub keepalive: Option<Duration>,

    /// TCP receive buffer size.
    pub recv_buffer_size: Option<usize>,

    /// TCP send buffer size.
    pub send_buffer_size: Option<usize>,
}

impl Default for TcpOptions {
    fn default() -> Self {
        Self {
            nodelay: true,
            keepalive: Some(Duration::from_secs(30)),
            recv_buffer_size: None,
            send_buffer_size: None,
        }
    }
}

/// Options for UDP transport.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UdpOptions {
    /// Maximum packet size.
    pub max_packet_size: usize,

    /// Whether to use DTLS.
    pub use_dtls: bool,
}

impl Default for UdpOptions {
    fn default() -> Self {
        Self {
            max_packet_size: 1500, // Typical MTU
            use_dtls: true,
        }
    }
}

/// Options for WebSocket transport.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSocketOptions {
    /// Maximum frame size.
    pub max_frame_size: usize,

    /// Whether to use TLS.
    pub use_tls: bool,

    /// Path for the WebSocket endpoint.
    pub path: String,

    /// Custom headers to include in the WebSocket handshake.
    pub headers: Vec<(String, String)>,
}

impl Default for WebSocketOptions {
    fn default() -> Self {
        Self {
            max_frame_size: 64 * 1024, // 64 KB
            use_tls: true,
            path: "/p2p".to_string(),
            headers: Vec::new(),
        }
    }
}

/// Options for QUIC transport.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuicOptions {
    /// Maximum concurrent streams.
    pub max_concurrent_streams: u32,

    /// Idle timeout.
    pub idle_timeout: Duration,

    /// Maximum stream data size.
    pub max_stream_data: u64,
}

impl Default for QuicOptions {
    fn default() -> Self {
        Self {
            max_concurrent_streams: 100,
            idle_timeout: Duration::from_secs(30),
            max_stream_data: 1024 * 1024, // 1 MB
        }
    }
}