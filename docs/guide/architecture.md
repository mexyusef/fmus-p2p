# FMUS-P2P Architecture

This document describes the architecture of the FMUS-P2P library, explaining its components and how they interact.

## Overview

FMUS-P2P is designed with a modular architecture that separates concerns into distinct layers:

```
+-------------+     +-------------+     +-------------+
| Application |---->| Node API    |---->| Messaging   |
+-------------+     +-------------+     +-------------+
                          |                   |
                          v                   v
+-------------+     +-------------+     +-------------+
| Discovery   |<--->| Routing     |<--->| Security    |
+-------------+     +-------------+     +-------------+
                          |
                          v
                    +-------------+
                    | Transport   |
                    +-------------+
                          |
                          v
                    +-------------+
                    | Network     |
                    +-------------+
```

## Core Components

### Node

The `Node` is the main entry point for applications using FMUS-P2P. It provides a high-level API for:
- Managing connections to peers
- Sending and receiving messages
- Publishing and subscribing to topics
- Discovering other nodes
- Managing the lifecycle of the P2P network

The Node encapsulates all the complexity of the underlying layers and provides a simple, consistent API for applications.

### Transport Layer

The Transport layer handles the low-level network communication:
- Abstracts over different network protocols (TCP, UDP)
- Manages connections and listeners
- Handles message framing and serialization
- Provides a consistent interface for higher layers

The Transport layer is designed to be extensible, allowing for different transport protocols to be implemented and used interchangeably.

### Routing Layer

The Routing layer is responsible for:
- Managing the routing table of known peers
- Finding paths to peers in the network
- Implementing the Kademlia DHT for peer discovery
- Providing efficient message routing

The Routing layer uses a Kademlia-inspired routing table to efficiently store and lookup peer information based on XOR distance metrics.

### Messaging Layer

The Messaging layer handles:
- Direct peer-to-peer messaging
- Publish/Subscribe functionality
- Message acknowledgment and reliability
- Message persistence and retrieval

The Messaging layer provides both direct messaging for peer-to-peer communication and topic-based publish/subscribe for broadcast-style communication.

### Security Layer (Planned)

The Security layer will handle:
- End-to-end encryption using the Noise Protocol
- Peer authentication and identity verification
- Certificate management
- Access control

## Data Flow

### Connection Establishment

1. Application calls `node.connect(addr)`
2. Node selects appropriate Transport based on address
3. Transport establishes connection to remote peer
4. Peers exchange identity information
5. Connection is added to the Node's connection pool
6. PeerConnected event is emitted

### Message Sending

1. Application calls `node.send(peer_id, data)`
2. Node looks up the peer in its routing table
3. If directly connected, sends message via Transport
4. If not directly connected, uses Routing to find a path
5. Message is serialized and sent
6. Acknowledgment is received (if reliable messaging)

### Publish/Subscribe

1. Application calls `node.subscribe(topic)`
2. Node registers subscription locally
3. Node propagates subscription to connected peers
4. When `node.publish(topic, data)` is called
5. Node sends message to all local subscribers
6. Node forwards message to peers with matching subscriptions

## Design Principles

1. **Modularity**: Components are designed to be replaceable and extensible
2. **Simplicity**: High-level API hides complexity from application developers
3. **Efficiency**: Optimized for performance in resource-constrained environments
4. **Reliability**: Message delivery guarantees and error handling
5. **Security**: End-to-end encryption and authentication (planned)

## Future Architecture Extensions

1. **Distributed Storage**: DHT-based key-value storage
2. **NAT Traversal**: STUN/TURN for connectivity through NATs
3. **Onion Routing**: Multi-hop routing for anonymity
4. **WebRTC Transport**: Browser compatibility
5. **Mobile Optimizations**: Battery and bandwidth efficiency
