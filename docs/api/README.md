# FMUS-P2P API Reference

This section contains the API reference documentation for the FMUS-P2P library.

## Core APIs

### Node API

The `Node` is the main entry point for applications using FMUS-P2P.

```rust
// Creating a node
let config = NodeConfig::default();
let node = Node::new(config).await?;

// Starting and stopping
node.start().await?;
node.shutdown().await?;

// Connecting to peers
let peer_id = node.connect(peer_addr).await?;

// Sending messages
node.send(&peer_id, data).await?;
node.send_with_options(&peer_id, data, options).await?;

// Publish/Subscribe
node.publish(topic, data).await?;
let subscription = node.subscribe(topic).await?;

// Event handling
let mut events = node.events().await;
while let Some(event) = events.next().await {
    // Handle events
}
```

### Messaging API

The Messaging API provides functionality for sending and receiving messages.

```rust
// Message options
let options = MessageOptions {
    ttl: Duration::from_secs(60),
    priority: Priority::High,
    reliable: true,
    // ...
};

// Creating a message
let message = Message::new(peer_id, data);

// Publishing to topics
pubsub.publish(topic, data).await?;

// Subscribing to topics
let mut subscription = pubsub.subscribe(topic).await?;
while let Some(msg) = subscription.next().await {
    // Process message
}
```

### Routing API

The Routing API provides functionality for peer discovery and routing.

```rust
// Finding peers
let peers = routing_table.find_closest(target_id, limit);

// Adding peers
routing_table.add_peer(peer_id, peer_info);

// Checking if a peer is known
if routing_table.contains(&peer_id) {
    // Peer is known
}
```

### Transport API

The Transport API provides low-level network communication functionality.

```rust
// Creating a transport
let transport = TransportFactory::new()
    .with_options(options)
    .create(TransportProtocol::Tcp)?;

// Connecting to a peer
let connection = transport.connect(addr, peer_id, options).await?;

// Listening for connections
let listener = transport.listen(addr).await?;
let connection = listener.accept().await?;

// Sending and receiving data
connection.send(data).await?;
let received = connection.receive().await?;
```

## Detailed API Documentation

For more detailed API documentation, please refer to the following sections:

- [Node API](node.md)
- [Messaging API](messaging.md)
- [Routing API](routing.md)
- [Transport API](transport.md)
- [Error Handling](errors.md)
- [Configuration](configuration.md)

## Generating Documentation

You can generate the full API documentation locally using:

```bash
cargo doc --no-deps --open
```

This will build the documentation and open it in your default web browser.
