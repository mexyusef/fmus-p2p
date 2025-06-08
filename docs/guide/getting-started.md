# Getting Started with FMUS-P2P

This guide will help you get started with using the FMUS-P2P library in your Rust projects.

## Installation

Add FMUS-P2P to your `Cargo.toml`:

```toml
[dependencies]
fmus-p2p = "0.0.1"
tokio = { version = "1.0", features = ["full"] }
```

## Basic Usage

### Creating a Node

The first step is to create a node, which is the main entry point for the FMUS-P2P library:

```rust
use fmus_p2p::{Node, NodeConfig, Result};

#[tokio::main]
async fn main() -> Result<()> {
    // Create a default configuration
    let config = NodeConfig::default();

    // Create a new node
    let node = Node::new(config).await?;

    // Start the node
    node.start().await?;

    println!("Node started with ID: {}", node.id());

    Ok(())
}
```

### Connecting to Peers

To connect to another peer, you need their socket address:

```rust
use std::net::SocketAddr;

// Connect to a peer
let peer_addr: SocketAddr = "127.0.0.1:4001".parse().unwrap();
let peer_id = node.connect(peer_addr).await?;

println!("Connected to peer: {}", peer_id);
```

### Sending Messages

Once connected, you can send messages to the peer:

```rust
// Send a message
node.send(&peer_id, "Hello, world!".as_bytes()).await?;
```

### Receiving Messages

To receive messages, you can use the events API:

```rust
use fmus_p2p::NodeEvent;

// Get the event stream
let mut events = node.events().await;

// Process events
while let Some(event) = events.next().await {
    match event {
        NodeEvent::MessageReceived { peer_id, data } => {
            println!("Received message from {}: {:?}", peer_id, data);
        }
        NodeEvent::PeerConnected { peer_id } => {
            println!("Peer connected: {}", peer_id);
        }
        NodeEvent::PeerDisconnected { peer_id } => {
            println!("Peer disconnected: {}", peer_id);
        }
        // Handle other events...
        _ => {}
    }
}
```

### Using Publish/Subscribe

FMUS-P2P provides a publish/subscribe system for topic-based messaging:

```rust
// Subscribe to a topic
let mut subscription = node.subscribe("news").await?;

// Publish to a topic
node.publish("news", "Breaking news!".as_bytes()).await?;

// Process messages from the subscription
while let Some(msg) = subscription.next().await {
    println!("Received on topic '{}': {:?}", msg.topic, msg.data);
}
```

## Advanced Configuration

You can customize the node configuration:

```rust
use fmus_p2p::{NodeConfig, TransportProtocol};
use std::net::{IpAddr, Ipv4Addr};

let config = NodeConfig::builder()
    .id(None) // Generate a random ID
    .port(4001)
    .bind_addr(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)))
    .transport(TransportProtocol::Tcp)
    .bootstrap_peers(vec!["127.0.0.1:4002".parse().unwrap()])
    .build();
```

## Next Steps

- Check out the [examples](../examples/README.md) for more comprehensive usage examples
- Read the [API documentation](../api/README.md) for detailed information about the library's API
- Learn about the [architecture](architecture.md) of FMUS-P2P
