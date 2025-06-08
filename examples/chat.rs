use anyhow::Result;
use clap::Parser;
use colored::*;
use fmus_p2p::messaging::{Message, PubSub, Topic};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::io::{self, AsyncBufReadExt, BufReader};
use tokio::time::{sleep, Duration};
use uuid::Uuid;

// CLI arguments
#[derive(Parser, Debug)]
#[clap(author, version, about = "P2P Chat Example")]
struct Args {
    /// User's display name
    #[clap(short, long)]
    name: String,

    /// Chat room to join
    #[clap(short, long, default_value = "general")]
    room: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Setup logging
    tracing_subscriber::fmt::init();

    // Parse arguments
    let args = Args::parse();
    let user_id = Uuid::new_v4().to_string();
    let room_topic = format!("chat/{}", args.room);

    println!("{}", format!("Joining chat room: {}", args.room).green());
    println!("{}", "Type 'exit' to quit".yellow());
    println!("{}", "------------------------------".cyan());

    // Setup pub/sub system
    let pubsub = Arc::new(PubSub::new());
    let pubsub_clone = pubsub.clone();

    // Create a subscription to the room topic
    let (tx, mut rx) = mpsc::channel(100);
    let topic = Topic::new(&room_topic)?;
    let _subscription = pubsub.subscribe(topic.clone(), tx)?;

    // Clone user_id for the task
    let user_id_clone = user_id.clone();

    // Spawn a task to handle incoming messages
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            // Deserialize message content
            if let Ok(content) = serde_json::from_slice::<ChatMessage>(&msg.payload) {
                // Don't display our own messages
                if content.sender_id != user_id_clone {
                    println!("{}: {}",
                        content.sender_name.cyan(),
                        content.content
                    );
                }
            }
        }
    });

    // Send a join notification
    let join_msg = ChatMessage {
        sender_id: user_id.clone(),
        sender_name: args.name.clone(),
        content: "has joined the chat".to_string(),
        timestamp: chrono::Utc::now(),
        message_type: MessageType::Join,
    };

    let payload = serde_json::to_vec(&join_msg)?;
    pubsub_clone.publish(
        &topic,
        Message::new(payload),
    )?;

    // Sleep briefly to allow the message to be processed
    sleep(Duration::from_millis(100)).await;

    // Read user input asynchronously
    let mut stdin = BufReader::new(io::stdin()).lines();

    loop {
        println!("Enter message (or 'exit' to quit): ");
        let line = stdin.next_line().await?.unwrap_or_default();

        if line.trim() == "exit" {
            break;
        }

        // Create and send the message
        let chat_msg = ChatMessage {
            sender_id: user_id.clone(),
            sender_name: args.name.clone(),
            content: line,
            timestamp: chrono::Utc::now(),
            message_type: MessageType::Text,
        };

        let payload = serde_json::to_vec(&chat_msg)?;
        pubsub_clone.publish(
            &topic,
            Message::new(payload),
        )?;
    }

    // Send a leave notification
    let leave_msg = ChatMessage {
        sender_id: user_id,
        sender_name: args.name,
        content: "has left the chat".to_string(),
        timestamp: chrono::Utc::now(),
        message_type: MessageType::Leave,
    };

    let payload = serde_json::to_vec(&leave_msg)?;
    pubsub_clone.publish(
        &topic,
        Message::new(payload),
    )?;

    // Wait briefly for the message to be sent before exiting
    sleep(Duration::from_millis(200)).await;

    Ok(())
}

// Chat message structure
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
struct ChatMessage {
    sender_id: String,
    sender_name: String,
    content: String,
    timestamp: chrono::DateTime<chrono::Utc>,
    message_type: MessageType,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
enum MessageType {
    Text,
    Join,
    Leave,
}
