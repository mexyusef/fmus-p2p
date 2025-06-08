# FMUS-P2P Documentation

Welcome to the FMUS-P2P documentation. This documentation will help you get started with the FMUS-P2P library and provide detailed information about its features and usage.

## Contents

- [Getting Started Guide](guide/getting-started.md)
- [API Reference](api/README.md)
- [Examples](examples/README.md)
- [Architecture](guide/architecture.md)
- [Security](guide/security.md)
- [Performance](guide/performance.md)

## Overview

FMUS-P2P is a comprehensive peer-to-peer networking library written in Rust. It provides a modular and extensible framework for building distributed applications with features like direct messaging, publish/subscribe, and distributed routing.

## Quick Start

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

    Ok(())
}
```

## Contributing to Documentation

We welcome contributions to the documentation! If you find any issues or have suggestions for improvement, please submit a pull request or open an issue on our GitHub repository.

## License

FMUS-P2P is licensed under the MIT License. See the [LICENSE](../LICENSE) file for details.
