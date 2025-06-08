use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::sleep;

use fmus_p2p::error::Result;
use fmus_p2p::transport::{
    Connection, ConnectionOptions, Listener, Transport, TransportOptions, TransportProtocol
};
use fmus_p2p::transport::options::UdpOptions;
use fmus_p2p::transport::udp::UdpTransport;

#[tokio::main]
async fn main() -> Result<()> {
    // Set up UDP options
    let udp_options = UdpOptions {
        max_packet_size: 1500,
        use_dtls: false,
    };

    // Create a UDP transport
    let transport = UdpTransport::new(udp_options);

    // Start a listener on a random port
    let listener_addr = "127.0.0.1:0".parse::<SocketAddr>().unwrap();
    let listener = transport.listen(listener_addr).await?;
    let actual_addr = listener.local_addr();

    println!("Listener started on {}", actual_addr);

    // Spawn a task to accept connections
    let listener_task = tokio::spawn(async move {
        println!("Waiting for connections...");

        match listener.accept().await {
            Ok(Some(conn)) => {
                println!("Connection accepted from {}", conn.info().remote_addr);

                // Receive a message from the connection
                match conn.receive().await {
                    Ok(Some(data)) => {
                        let message = String::from_utf8_lossy(&data);
                        println!("Received message: {}", message);

                        // Send a response
                        let response = format!("Hello from the server! Received {} bytes", data.len());
                        conn.send(Bytes::from(response)).await.unwrap();
                    },
                    Ok(None) => println!("Connection closed by client"),
                    Err(e) => println!("Error receiving data: {}", e),
                }
            },
            Ok(None) => println!("No connection accepted"),
            Err(e) => println!("Error accepting connection: {}", e),
        }

        listener.close().await.unwrap();
    });

    // Wait a bit for the listener to start
    sleep(Duration::from_millis(100)).await;

    // Connect to the listener
    println!("Connecting to {}", actual_addr);
    let conn_options = ConnectionOptions::default();
    let connection = transport.connect(actual_addr, None, conn_options).await?;

    println!("Connected to {}", connection.info().remote_addr);

    // Send a message
    let message = "Hello from the client!";
    println!("Sending message: {}", message);
    connection.send(Bytes::from(message)).await?;

    // Wait for a response
    sleep(Duration::from_millis(100)).await;

    match connection.receive().await {
        Ok(Some(data)) => {
            let response = String::from_utf8_lossy(&data);
            println!("Received response: {}", response);
        },
        Ok(None) => println!("Connection closed by server"),
        Err(e) => println!("Error receiving response: {}", e),
    }

    // Close the connection
    connection.close().await?;

    // Wait for the listener task to complete
    listener_task.await.unwrap();

    println!("Example completed successfully");
    Ok(())
}
