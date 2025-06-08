use std::collections::HashMap;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, RwLock};
use tokio::time;
use tracing::{info, error, warn};

use fmus_p2p::node::{Node, NodeConfigBuilder, NodeEvent};
use fmus_p2p::error::Result;

// Constants
const REPLICATION_FACTOR: usize = 3;
const SYNC_INTERVAL: Duration = Duration::from_secs(60);

// Operation types for the key-value store
#[derive(Debug, Serialize, Deserialize, Clone)]
enum Operation {
    Get { key: String },
    Put { key: String, value: String },
    Delete { key: String },
    Response { key: String, value: Option<String> },
    Sync { store: HashMap<String, (String, u64)> },
}

#[derive(Debug)]
enum Command {
    Get(String),
    Put(String, String),
    Delete(String),
    Keys,
    Values,
    Peers,
    Help,
    Exit,
    Unknown(String),
}

// Main entry point
#[tokio::main]
async fn main() -> Result<()> {
    // Initialize logging
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    // Parse command line arguments
    let args: Vec<String> = std::env::args().collect();

    let (port, bootstrap_peers) = if args.len() > 1 {
        let port = args[1].parse::<u16>().expect("Port must be a number");

        let mut bootstrap_peers = Vec::new();
        if args.len() > 2 {
            for addr_str in &args[2..] {
                let addr = addr_str.parse::<SocketAddr>().expect("Invalid bootstrap peer address");
                bootstrap_peers.push(addr);
            }
        }

        (port, bootstrap_peers)
    } else {
        (4001, Vec::new())
    };

    info!("Starting node on port {}", port);

    // Create node configuration
    let mut config_builder = NodeConfigBuilder::new()
        .with_port(port);

    // Add bootstrap peers
    for peer in bootstrap_peers {
        config_builder = config_builder.with_bootstrap_peer(peer);
        info!("Added bootstrap peer: {}", peer);
    }

    let config = config_builder.build();

    // Create and start the node
    let node = Arc::new(Node::new(config).await?);

    info!("Node ID: {}", node.id());

    // Start the node
    node.start().await?;

    // Subscribe to topics
    let mut request_subscription = node.subscribe("kv/request/#").await?;
    let mut response_subscription = node.subscribe("kv/response/#").await?;
    let mut sync_subscription = node.subscribe("kv/sync").await?;

    // Create the key-value store
    // We store the value and a timestamp for conflict resolution
    let store = Arc::new(RwLock::new(HashMap::<String, (String, u64)>::new()));

    // Create a channel for user commands
    let (tx, mut rx) = mpsc::channel(100);

    // Spawn a thread to read user input
    std::thread::spawn(move || {
        println!("Distributed Key-Value Store Example");
        println!("Commands:");
        println!("  get <key>           - Get a value by key");
        println!("  put <key> <value>   - Store a key-value pair");
        println!("  delete <key>        - Delete a key");
        println!("  keys                - List all keys");
        println!("  values              - List all key-value pairs");
        println!("  peers               - List connected peers");
        println!("  help                - Show this help");
        println!("  exit                - Exit the program");

        let stdin = io::stdin();
        let mut buffer = String::new();

        loop {
            print!("> ");
            io::stdout().flush().unwrap();

            buffer.clear();
            if stdin.read_line(&mut buffer).is_err() {
                break;
            }

            let command = parse_command(&buffer);

            match &command {
                Command::Exit => {
                    let _ = tx.blocking_send(command);
                    break;
                }
                Command::Help => {
                    println!("Commands:");
                    println!("  get <key>           - Get a value by key");
                    println!("  put <key> <value>   - Store a key-value pair");
                    println!("  delete <key>        - Delete a key");
                    println!("  keys                - List all keys");
                    println!("  values              - List all key-value pairs");
                    println!("  peers               - List connected peers");
                    println!("  help                - Show this help");
                    println!("  exit                - Exit the program");
                }
                Command::Unknown(cmd) => {
                    println!("Unknown command: {}", cmd);
                    println!("Type 'help' for a list of commands");
                }
                _ => {
                    let _ = tx.blocking_send(command);
                }
            }
        }
    });

    // Get a stream of node events
    let mut event_stream = node.events().await;

    // Set up periodic sync for data replication
    let sync_node = node.clone();
    let sync_store = store.clone();
    tokio::spawn(async move {
        let mut interval = time::interval(SYNC_INTERVAL);

        loop {
            interval.tick().await;

            // Only sync if we have peers
            let peers = sync_node.connected_peers();
            if !peers.is_empty() {
                let store_clone = sync_store.read().await.clone();

                // Send sync message to all peers
                if let Ok(payload) = bincode::serialize(&Operation::Sync { store: store_clone }) {
                    if let Err(e) = sync_node.publish("kv/sync", &payload).await {
                        error!("Failed to sync store: {}", e);
                    } else {
                        info!("Synced store with {} entries to peers", store_clone.len());
                    }
                }
            }
        }
    });

    // Request a sync when we start
    if let Ok(payload) = bincode::serialize(&Operation::Sync { store: HashMap::new() }) {
        node.publish("kv/sync", &payload).await?;
    }

    // Main event loop
    loop {
        tokio::select! {
            // Handle user commands
            Some(command) = rx.recv() => {
                match command {
                    Command::Get(key) => {
                        info!("Getting value for key: {}", key);

                        // Check if we have it locally first
                        let local_value = {
                            let store_guard = store.read().await;
                            store_guard.get(&key).map(|(v, _)| v.clone())
                        };

                        if let Some(value) = local_value {
                            println!("{} = {}", key, value);
                        } else {
                            // Request from peers
                            let operation = Operation::Get { key: key.clone() };
                            if let Ok(payload) = bincode::serialize(&operation) {
                                let topic = format!("kv/request/{}", key);
                                node.publish(&topic, &payload).await?;
                                info!("Requesting key {} from peers", key);
                            }
                        }
                    }
                    Command::Put(key, value) => {
                        info!("Setting {}={}", key, value);

                        // Store locally
                        {
                            let timestamp = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|d| d.as_secs())
                                .unwrap_or(0);

                            let mut store_guard = store.write().await;
                            store_guard.insert(key.clone(), (value.clone(), timestamp));
                        }

                        // Broadcast to peers
                        let operation = Operation::Put {
                            key: key.clone(),
                            value: value.clone()
                        };

                        if let Ok(payload) = bincode::serialize(&operation) {
                            let topic = format!("kv/request/{}", key);
                            node.publish(&topic, &payload).await?;
                            info!("Broadcasted key-value update: {}={}", key, value);
                        }
                    }
                    Command::Delete(key) => {
                        info!("Deleting key: {}", key);

                        // Delete locally
                        {
                            let mut store_guard = store.write().await;
                            store_guard.remove(&key);
                        }

                        // Broadcast deletion
                        let operation = Operation::Delete { key: key.clone() };
                        if let Ok(payload) = bincode::serialize(&operation) {
                            let topic = format!("kv/request/{}", key);
                            node.publish(&topic, &payload).await?;
                            info!("Broadcasted key deletion: {}", key);
                        }
                    }
                    Command::Keys => {
                        let keys: Vec<String> = {
                            let store_guard = store.read().await;
                            store_guard.keys().cloned().collect()
                        };

                        if !keys.is_empty() {
                            println!("Keys in store:");
                            for key in keys {
                                println!("  {}", key);
                            }
                        } else {
                            println!("Store is empty");
                        }
                    }
                    Command::Values => {
                        let entries: Vec<(String, String)> = {
                            let store_guard = store.read().await;
                            store_guard
                                .iter()
                                .map(|(k, (v, _))| (k.clone(), v.clone()))
                                .collect()
                        };

                        if !entries.is_empty() {
                            println!("Key-value pairs in store:");
                            for (key, value) in entries {
                                println!("  {} = {}", key, value);
                            }
                        } else {
                            println!("Store is empty");
                        }
                    }
                    Command::Peers => {
                        let peers = node.connected_peers();
                        if !peers.is_empty() {
                            println!("Connected peers:");
                            for peer in peers {
                                println!("  {}", peer);
                            }
                        } else {
                            println!("No peers connected.");
                        }
                    }
                    Command::Exit => {
                        break;
                    }
                    _ => {}
                }
            }

            // Handle requests
            Some(message) = request_subscription.next() => {
                if let Some(topic) = message.topic() {
                    if let Some(key) = topic.strip_prefix("kv/request/") {
                        if let Ok(operation) = bincode::deserialize::<Operation>(&message.payload) {
                            match operation {
                                Operation::Get { key } => {
                                    // Respond with our value if we have it
                                    let store_guard = store.read().await;
                                    let value = store_guard.get(&key).map(|(v, _)| v.clone());

                                    let response = Operation::Response {
                                        key: key.clone(),
                                        value
                                    };

                                    if let Ok(payload) = bincode::serialize(&response) {
                                        let topic = format!("kv/response/{}", key);
                                        node.publish(&topic, &payload).await?;
                                    }
                                }
                                Operation::Put { key, value } => {
                                    // Store the value
                                    let timestamp = std::time::SystemTime::now()
                                        .duration_since(std::time::UNIX_EPOCH)
                                        .map(|d| d.as_secs())
                                        .unwrap_or(0);

                                    let mut store_guard = store.write().await;

                                    // Only update if we don't have a newer version
                                    let should_update = match store_guard.get(&key) {
                                        Some((_, existing_ts)) => timestamp > *existing_ts,
                                        None => true,
                                    };

                                    if should_update {
                                        store_guard.insert(key.clone(), (value.clone(), timestamp));
                                        info!("Updated key from peer: {}={}", key, value);
                                    }
                                }
                                Operation::Delete { key } => {
                                    // Delete the key
                                    let mut store_guard = store.write().await;
                                    store_guard.remove(&key);
                                    info!("Deleted key from peer request: {}", key);
                                }
                                _ => {} // Ignore other operations
                            }
                        }
                    }
                }
            }

            // Handle responses
            Some(message) = response_subscription.next() => {
                if let Some(topic) = message.topic() {
                    if let Some(key) = topic.strip_prefix("kv/response/") {
                        if let Ok(operation) = bincode::deserialize::<Operation>(&message.payload) {
                            if let Operation::Response { key, value } = operation {
                                if let Some(value) = value {
                                    println!("Response from peer for {}: {}", key, value);

                                    // Update our local store if we don't have this key
                                    let mut store_guard = store.write().await;
                                    if !store_guard.contains_key(&key) {
                                        let timestamp = std::time::SystemTime::now()
                                            .duration_since(std::time::UNIX_EPOCH)
                                            .map(|d| d.as_secs())
                                            .unwrap_or(0);

                                        store_guard.insert(key.clone(), (value.clone(), timestamp));
                                    }
                                } else {
                                    println!("Key {} not found on remote peer", key);
                                }
                            }
                        }
                    }
                }
            }

            // Handle sync messages
            Some(message) = sync_subscription.next() => {
                if let Ok(operation) = bincode::deserialize::<Operation>(&message.payload) {
                    if let Operation::Sync { store: remote_store } = operation {
                        info!("Received sync with {} entries", remote_store.len());

                        let mut store_guard = store.write().await;

                        // Merge remote store with our store
                        for (key, (value, timestamp)) in remote_store {
                            match store_guard.get(&key) {
                                Some((_, local_ts)) if *local_ts >= timestamp => {
                                    // Our entry is newer, keep it
                                }
                                _ => {
                                    // Remote entry is newer or we don't have it
                                    store_guard.insert(key.clone(), (value.clone(), timestamp));
                                    info!("Synced key: {}={}", key, value);
                                }
                            }
                        }
                    }
                }
            }

            // Handle node events
            Some(event) = event_stream.next() => {
                match event {
                    NodeEvent::PeerConnected(peer_id) => {
                        info!("Peer connected: {}", peer_id);

                        // Send our store to the new peer
                        let store_clone = store.read().await.clone();
                        if !store_clone.is_empty() {
                            let operation = Operation::Sync { store: store_clone };
                            if let Ok(payload) = bincode::serialize(&operation) {
                                if let Err(e) = node.publish("kv/sync", &payload).await {
                                    error!("Failed to sync with new peer: {}", e);
                                } else {
                                    info!("Sent store to new peer");
                                }
                            }
                        }
                    }
                    NodeEvent::PeerDisconnected(peer_id) => {
                        info!("Peer disconnected: {}", peer_id);
                    }
                    NodeEvent::Error(err) => {
                        error!("Node error: {}", err);
                    }
                    _ => {}
                }
            }
        }
    }

    // Stop the node
    node.stop().await?;

    Ok(())
}

// Parse a command from user input
fn parse_command(input: &str) -> Command {
    let input = input.trim();

    if input.is_empty() {
        return Command::Unknown("".to_string());
    }

    let parts: Vec<&str> = input.split_whitespace().collect();
    let command = parts[0].to_lowercase();

    match command.as_str() {
        "get" => {
            if parts.len() < 2 {
                return Command::Unknown("get: missing key".to_string());
            }
            Command::Get(parts[1].to_string())
        }
        "put" => {
            if parts.len() < 3 {
                return Command::Unknown("put: missing key or value".to_string());
            }
            let key = parts[1].to_string();
            let value = parts[2..].join(" ");
            Command::Put(key, value)
        }
        "delete" => {
            if parts.len() < 2 {
                return Command::Unknown("delete: missing key".to_string());
            }
            Command::Delete(parts[1].to_string())
        }
        "keys" => Command::Keys,
        "values" => Command::Values,
        "peers" => Command::Peers,
        "help" => Command::Help,
        "exit" => Command::Exit,
        _ => Command::Unknown(command),
    }
}
