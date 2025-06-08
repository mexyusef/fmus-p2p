use std::fs::File;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use tokio::sync::mpsc;
use tokio::time;
use tracing::{info, error, warn};
use tracing_subscriber::fmt::format::FmtSpan;

use fmus_p2p::node::{Node, NodeConfigBuilder, NodeEvent};
use fmus_p2p::error::Result;
use fmus_p2p::utils::format_size;

// Constants
const CHUNK_SIZE: usize = 64 * 1024; // 64KB chunks
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug)]
enum Command {
    Share(PathBuf),
    Download(String, PathBuf),
    List,
    Peers,
    Exit,
    Help,
    Unknown(String),
}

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

    // Subscribe to file topics
    let mut file_list_subscription = node.subscribe("files/list").await?;
    let mut file_request_subscription = node.subscribe("files/request/#").await?;
    let mut file_data_subscription = node.subscribe("files/data/#").await?;

    // Map of files we're currently sharing
    let shared_files = Arc::new(tokio::sync::Mutex::new(Vec::<(String, PathBuf)>::new()));

    // Map of files we're currently downloading
    let downloading_files = Arc::new(tokio::sync::Mutex::new(Vec::<(String, PathBuf, Vec<u8>, usize)>::new()));

    // Create a channel for user commands
    let (tx, mut rx) = mpsc::channel(100);

    // Clone the node for the input thread
    let input_node = node.clone();
    let input_shared_files = shared_files.clone();

    // Spawn a thread to read user input
    std::thread::spawn(move || {
        println!("File Sharing P2P Example");
        println!("Commands:");
        println!("  share <file>         - Share a file");
        println!("  download <id> <file> - Download a file by its ID");
        println!("  list                 - List available files");
        println!("  peers                - List connected peers");
        println!("  help                 - Show this help");
        println!("  exit                 - Exit the program");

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
                    println!("  share <file>         - Share a file");
                    println!("  download <id> <file> - Download a file by its ID");
                    println!("  list                 - List available files");
                    println!("  peers                - List connected peers");
                    println!("  help                 - Show this help");
                    println!("  exit                 - Exit the program");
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

    // Periodically announce our shared files
    let announce_node = node.clone();
    let announce_shared_files = shared_files.clone();
    tokio::spawn(async move {
        let mut interval = time::interval(Duration::from_secs(60));

        loop {
            interval.tick().await;

            let files = announce_shared_files.lock().await.clone();
            if !files.is_empty() {
                let file_list = files
                    .iter()
                    .map(|(id, path)| format!("{}:{}", id, path.file_name().unwrap_or_default().to_string_lossy()))
                    .collect::<Vec<_>>()
                    .join("\n");

                if let Err(e) = announce_node.publish("files/list", file_list.as_bytes()).await {
                    error!("Failed to announce files: {}", e);
                }
            }
        }
    });

    // Get a stream of node events
    let mut event_stream = node.events().await;

    // Announce our node and ask for available files
    node.publish("files/list", "".as_bytes()).await?;

    // Main event loop
    loop {
        tokio::select! {
            // Handle user commands
            Some(command) = rx.recv() => {
                match command {
                    Command::Share(path) => {
                        if !path.exists() || !path.is_file() {
                            warn!("File not found: {:?}", path);
                            continue;
                        }

                        let file_id = generate_file_id(&path);
                        let file_name = path.file_name().unwrap_or_default().to_string_lossy().to_string();

                        info!("Sharing file: {} (ID: {})", file_name, file_id);

                        // Add to shared files
                        shared_files.lock().await.push((file_id.clone(), path.clone()));

                        // Announce the new file
                        let announce = format!("{}:{}", file_id, file_name);
                        node.publish("files/list", announce.as_bytes()).await?;
                    }
                    Command::Download(file_id, save_path) => {
                        info!("Requesting file: {}", file_id);

                        // Create an empty file entry for download
                        downloading_files.lock().await.push((
                            file_id.clone(),
                            save_path,
                            Vec::new(),
                            0, // total chunks (unknown yet)
                        ));

                        // Request the file
                        let request_topic = format!("files/request/{}", file_id);
                        node.publish(&request_topic, Vec::new()).await?;
                    }
                    Command::List => {
                        // Request file list from peers
                        node.publish("files/list", "".as_bytes()).await?;

                        // Also show our shared files
                        let files = shared_files.lock().await;
                        if !files.is_empty() {
                            println!("Files you are sharing:");
                            for (id, path) in files.iter() {
                                println!("  {} - {}", id, path.display());
                            }
                        } else {
                            println!("You are not sharing any files.");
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

            // Handle file list announcements
            Some(message) = file_list_subscription.next() => {
                if let Some(sender) = message.payload_str() {
                    if !sender.is_empty() {
                        println!("Files available from {}:", message.source);
                        for line in sender.lines() {
                            if let Some((id, name)) = line.split_once(':') {
                                println!("  {} - {}", id, name);
                            }
                        }
                    }
                }
            }

            // Handle file requests
            Some(message) = file_request_subscription.next() => {
                if let Some(topic) = message.topic() {
                    if let Some(file_id) = topic.strip_prefix("files/request/") {
                        info!("Received request for file: {}", file_id);

                        // Check if we have this file
                        let shared_files_guard = shared_files.lock().await;
                        if let Some((_, path)) = shared_files_guard.iter().find(|(id, _)| id == file_id) {
                            // Send the file in chunks
                            drop(shared_files_guard);

                            if let Err(e) = send_file(&node, file_id, path).await {
                                error!("Failed to send file: {}", e);
                            }
                        }
                    }
                }
            }

            // Handle file data chunks
            Some(message) = file_data_subscription.next() => {
                if let Some(topic) = message.topic() {
                    if let Some(rest) = topic.strip_prefix("files/data/") {
                        if let Some((file_id, chunk_info)) = rest.split_once('/') {
                            let mut downloading_files_guard = downloading_files.lock().await;

                            if let Some(entry) = downloading_files_guard
                                .iter_mut()
                                .find(|(id, _, _, _)| id == file_id)
                            {
                                // Parse chunk info
                                let parts: Vec<&str> = chunk_info.split('/').collect();
                                if parts.len() == 2 {
                                    if let (Ok(chunk_idx), Ok(total_chunks)) =
                                        (parts[0].parse::<usize>(), parts[1].parse::<usize>())
                                    {
                                        let (_, save_path, chunks, total) = entry;

                                        // Update total chunks if not set
                                        if *total == 0 {
                                            *total = total_chunks;
                                            // Resize the chunks vector
                                            chunks.resize(total_chunks * CHUNK_SIZE, 0);
                                        }

                                        // Copy the chunk data
                                        let start = chunk_idx * CHUNK_SIZE;
                                        let end = start + message.payload.len();
                                        chunks[start..end].copy_from_slice(&message.payload);

                                        // Calculate received chunks
                                        let mut received = 0;
                                        let mut i = 0;
                                        while i < chunks.len() {
                                            if i % CHUNK_SIZE == 0 && i + CHUNK_SIZE <= chunks.len() {
                                                if chunks[i] != 0 {
                                                    received += 1;
                                                }
                                            }
                                            i += CHUNK_SIZE;
                                        }

                                        info!("Received chunk {}/{} for file {}",
                                              chunk_idx + 1,
                                              total_chunks,
                                              file_id);

                                        // If we've received all chunks, save the file
                                        if received == total_chunks {
                                            // Remove entry from downloading files
                                            let entry = downloading_files_guard
                                                .iter()
                                                .position(|(id, _, _, _)| id == file_id)
                                                .map(|i| downloading_files_guard.remove(i));

                                            if let Some((id, path, data, _)) = entry {
                                                // Drop the lock before doing I/O
                                                drop(downloading_files_guard);

                                                // Create parent directories if needed
                                                if let Some(parent) = path.parent() {
                                                    if !parent.exists() {
                                                        std::fs::create_dir_all(parent).ok();
                                                    }
                                                }

                                                // Save the file
                                                match File::create(&path) {
                                                    Ok(mut file) => {
                                                        if file.write_all(&data).is_ok() {
                                                            info!("Downloaded file {} saved to {:?}",
                                                                  id, path);
                                                        } else {
                                                            error!("Failed to write file data to {:?}",
                                                                   path);
                                                        }
                                                    }
                                                    Err(e) => {
                                                        error!("Failed to create file {:?}: {}",
                                                               path, e);
                                                    }
                                                }
                                            }
                                        }
                                    }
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

                        // Announce our files to the new peer
                        let files = shared_files.lock().await.clone();
                        if !files.is_empty() {
                            let file_list = files
                                .iter()
                                .map(|(id, path)| {
                                    format!("{}:{}",
                                           id,
                                           path.file_name()
                                               .unwrap_or_default()
                                               .to_string_lossy())
                                })
                                .collect::<Vec<_>>()
                                .join("\n");

                            node.publish("files/list", file_list.as_bytes()).await?;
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
        "share" => {
            if parts.len() < 2 {
                return Command::Unknown("share: missing file path".to_string());
            }

            let path = parts[1..].join(" ");
            Command::Share(PathBuf::from(path))
        }
        "download" => {
            if parts.len() < 3 {
                return Command::Unknown("download: missing file ID or save path".to_string());
            }

            let file_id = parts[1].to_string();
            let save_path = parts[2..].join(" ");
            Command::Download(file_id, PathBuf::from(save_path))
        }
        "list" => Command::List,
        "peers" => Command::Peers,
        "help" => Command::Help,
        "exit" => Command::Exit,
        _ => Command::Unknown(command),
    }
}

// Generate a unique ID for a file
fn generate_file_id(path: &PathBuf) -> String {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    let file_name = path.file_name().unwrap_or_default().to_string_lossy();
    let metadata = std::fs::metadata(path).unwrap_or_default();

    let mut hasher = DefaultHasher::new();
    file_name.hash(&mut hasher);
    metadata.len().hash(&mut hasher);
    metadata.modified().ok().hash(&mut hasher);

    format!("{:016x}", hasher.finish())
}

// Send a file in chunks
async fn send_file(node: &Node, file_id: &str, path: &PathBuf) -> Result<()> {
    // Open the file
    let mut file = File::open(path)?;

    // Get file size
    let file_size = file.metadata()?.len() as usize;
    let total_chunks = (file_size + CHUNK_SIZE - 1) / CHUNK_SIZE;

    info!("Sending file {} ({}) in {} chunks",
           file_id,
           format_size(file_size as u64),
           total_chunks);

    // Read and send chunks
    let mut buffer = vec![0u8; CHUNK_SIZE];
    let mut chunk_idx = 0;

    loop {
        let bytes_read = file.read(&mut buffer)?;
        if bytes_read == 0 {
            break;
        }

        // Send this chunk
        let topic = format!("files/data/{}/{}/{}", file_id, chunk_idx, total_chunks);
        node.publish(&topic, &buffer[0..bytes_read]).await?;

        // Add a small delay to avoid overwhelming the network
        time::sleep(Duration::from_millis(50)).await;

        chunk_idx += 1;

        if bytes_read < CHUNK_SIZE {
            break;
        }
    }

    info!("Finished sending file {}", file_id);

    Ok(())
}
