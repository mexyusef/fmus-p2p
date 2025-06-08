# FMUS-P2P

A high-performance peer-to-peer networking library written in Rust.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Rust](https://github.com/mexyusef/fmus-p2p/workflows/Rust/badge.svg)](https://github.com/mexyusef/fmus-p2p/actions)
[![Crates.io](https://img.shields.io/crates/v/fmus-p2p.svg)](https://crates.io/crates/fmus-p2p)
[![Docs.rs](https://docs.rs/fmus-p2p/badge.svg)](https://docs.rs/fmus-p2p)

## Overview

FMUS-P2P is a modular peer-to-peer networking library designed for building distributed applications.

It has features like direct messaging, publish/subscribe, and distributed routing.

## Features

- **Multiple Transport Protocols**: TCP, UDP, with planned support for WebSockets and QUIC
- **Flexible Routing**: Direct connections, DHT-based routing
- **Messaging Patterns**: Direct messaging, publish/subscribe
- **Node Discovery**: Kademlia DHT, bootstrap peers
- **Reliability**: Message acknowledgments, retransmission
- **Extensibility**: Modular design for custom extensions

## Installation

Add FMUS-P2P to your `Cargo.toml`:

```toml
[dependencies]
fmus-p2p = "0.0.1"
```

## Usage

### Basic Example

```rust
use fmus_p2p::{Node, NodeConfig, Result};
use std::net::SocketAddr;

#[tokio::main]
async fn main() -> Result<()> {
    // Create a node with default configuration
    let config = NodeConfig::default();
    let node = Node::new(config).await?;

    // Start the node
    node.start().await?;

    // Connect to a peer
    let peer_addr: SocketAddr = "127.0.0.1:4001".parse().unwrap();
    let peer_id = node.connect(peer_addr).await?;

    // Send a message to the peer
    node.send(&peer_id, "Hello, world!".as_bytes()).await?;

    // Subscribe to a topic
    let mut subscription = node.subscribe("announcements").await?;

    // Publish to a topic
    node.publish("announcements", "Important news!".as_bytes()).await?;

    // Process incoming messages
    while let Some(msg) = subscription.next().await {
        println!("Received: {:?}", msg);
    }

    Ok(())
}
```

### More Examples

Check out the [examples directory](examples/) for more comprehensive examples:

- [Simple Chat](examples/simple_chat.rs): A basic chat application
- [File Sharing](examples/file_sharing.rs): P2P file transfer
- [Key-Value Store](examples/key_value_store.rs): Distributed key-value store

## Architecture

FMUS-P2P is built with a modular architecture:

- **Node**: The main entry point and API for applications
- **Transport**: Abstraction over network protocols (TCP, UDP)
- **Routing**: Peer discovery and message routing
- **Messaging**: Message types, pub/sub, and delivery guarantees

## Project Status

FMUS-P2P is currently in active development. The core functionality is implemented, but some advanced features are still in progress. See the [PLAN.md](_legacy/PLAN.md) file for details on the implementation roadmap.

### Completed Features
- Core infrastructure and abstractions
- Transport layer (TCP, UDP)
- Basic routing and peer discovery
- Messaging system with pub/sub

### In Progress
- Security layer implementation
- Advanced discovery mechanisms
- NAT traversal
- WebSocket transport

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

### Development Setup

1. Clone the repository:
   ```
   git clone https://github.com/mexyusef/fmus-p2p.git
   cd fmus-p2p
   ```

2. Build the project:
   ```
   cargo build
   ```

3. Run the tests:
   ```
   cargo test
   ```

4. Run an example:
   ```
   cargo run --example simple_chat
   ```

### Guidelines

- Follow the Rust style guidelines
- Write tests for new features
- Update documentation for changes
- Add examples for new functionality

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Acknowledgments

- Inspired by libp2p and other P2P networking libraries
- Built with Rust and Tokio
