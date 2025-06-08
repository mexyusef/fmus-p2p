//! Factory for creating transports.

use std::sync::Arc;

use crate::error::Result;
use crate::transport::{Transport, TransportOptions, TransportProtocol};
use crate::transport::tcp::TcpTransport;
use crate::transport::udp::UdpTransport;

/// Factory for creating transport instances.
pub struct TransportFactory {
    /// Options for transports.
    options: TransportOptions,
}

impl TransportFactory {
    /// Create a new transport factory with default options.
    pub fn new() -> Self {
        Self {
            options: TransportOptions::default(),
        }
    }

    /// Set transport options.
    pub fn with_options(mut self, options: TransportOptions) -> Self {
        self.options = options;
        self
    }

    /// Create all supported transports.
    pub fn create_all(&self) -> Result<Vec<Arc<dyn Transport>>> {
        let mut transports = Vec::new();

        // Add TCP transport
        let tcp = self.create(TransportProtocol::Tcp)?;
        transports.push(tcp);

        // Add UDP transport
        let udp = self.create(TransportProtocol::Udp)?;
        transports.push(udp);

        // TODO: Add other transports as they are implemented

        Ok(transports)
    }

    /// Create a transport with the given protocol.
    pub fn create(&self, protocol: TransportProtocol) -> Result<Arc<dyn Transport>> {
        match protocol {
            TransportProtocol::Tcp => {
                let transport = TcpTransport::new(self.options.tcp.clone());
                Ok(Arc::new(transport))
            }
            TransportProtocol::Udp => {
                let transport = UdpTransport::new(self.options.udp.clone());
                Ok(Arc::new(transport))
            }
            TransportProtocol::WebSocket => {
                // TODO: Implement WebSocket transport
                Err(crate::error::Error::UnsupportedFeature(
                    "WebSocket transport not implemented yet".to_string(),
                ))
            }
            TransportProtocol::Quic => {
                // TODO: Implement QUIC transport
                Err(crate::error::Error::UnsupportedFeature(
                    "QUIC transport not implemented yet".to_string(),
                ))
            }
        }
    }
}

impl Default for TransportFactory {
    fn default() -> Self {
        Self::new()
    }
}
