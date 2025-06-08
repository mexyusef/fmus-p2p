use std::io::{self, BufRead};
use std::net::SocketAddr;
use std::sync::Arc;
use std::thread;

use futures::StreamExt;
use tokio::sync::mpsc;
use tracing::{info, error};
use tracing_subscriber::fmt::format::FmtSpan;

use fmus_p2p::node::{Node, NodeConfigBuilder, NodeEvent};
use fmus_p2p::error::Result;

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize logging
    tracing_subscriber::fmt()
        .with_span_events(FmtSpan::CLOSE)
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

    // Subscribe to chat topic
    let mut chat_subscription = node.subscribe("chat").await?;

    // Create a channel for input events
    let (tx, mut rx) = mpsc::channel(100);

    // Clone the node for the input thread
    let input_node = node.clone();

    // Spawn a thread to read user input
    thread::spawn(move || {
        let stdin = io::stdin();
        let mut lines = stdin.lock().lines();

        println!("Enter messages to send (type 'exit' to quit):");

        while let Some(Ok(line)) = lines.next() {
            if line.trim() == "exit" {
                break;
            }

            let _ = tx.blocking_send(line);
        }

        println!("Input thread exiting");
    });

    // Get a stream of node events
    let mut event_stream = node.events().await;

    // Main event loop
    loop {
        tokio::select! {
            // Handle user input
            Some(message) = rx.recv() => {
                match input_node.publish("chat", message.as_bytes()).await {
                    Ok(_) => {},
                    Err(e) => error!("Failed to publish message: {}", e),
                }
            }

            // Handle incoming chat messages
            Some(message) = chat_subscription.next() => {
                if let Some(text) = message.payload_str() {
                    println!("<{}> {}", message.source, text);
                }
            }

            // Handle node events
            Some(event) = event_stream.next() => {
                match event {
                    NodeEvent::PeerConnected(peer_id) => {
                        info!("Peer connected: {}", peer_id);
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

            else => break,
        }
    }

    // Stop the node
    node.stop().await?;

    Ok(())
}
