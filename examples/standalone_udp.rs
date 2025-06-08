use std::error::Error;
use std::net::{SocketAddr, UdpSocket};
use std::thread;
use std::time::Duration;

fn main() -> Result<(), Box<dyn Error>> {
    // Set up a listener socket
    let listener = UdpSocket::bind("127.0.0.1:0")?;
    let listener_addr = listener.local_addr()?;
    println!("Listener started on {}", listener_addr);

    // Start a thread to handle incoming messages
    let listener_clone = listener.try_clone()?;
    let listener_thread = thread::spawn(move || {
        println!("Waiting for incoming messages...");
        let mut buf = [0u8; 1024];

        match listener_clone.recv_from(&mut buf) {
            Ok((size, sender)) => {
                println!("Received {} bytes from {}", size, sender);
                let message = String::from_utf8_lossy(&buf[..size]);
                println!("Message: {}", message);

                // Send a response
                let response = "Hello from the UDP server!";
                if let Err(e) = listener_clone.send_to(response.as_bytes(), sender) {
                    println!("Failed to send response: {}", e);
                } else {
                    println!("Response sent");
                }
            }
            Err(e) => {
                println!("Error receiving data: {}", e);
            }
        }
    });

    // Wait a bit to make sure the listener is ready
    thread::sleep(Duration::from_millis(100));

    // Create a client socket and send a message
    let client = UdpSocket::bind("127.0.0.1:0")?;
    println!("Client started on {}", client.local_addr()?);

    // Send a message to the listener
    let message = "Hello from the UDP client!";
    println!("Sending message: {}", message);
    client.send_to(message.as_bytes(), listener_addr)?;

    // Wait for a response
    let mut response_buf = [0u8; 1024];
    match client.recv_from(&mut response_buf) {
        Ok((size, sender)) => {
            println!("Received {} bytes from {}", size, sender);
            let response = String::from_utf8_lossy(&response_buf[..size]);
            println!("Response: {}", response);
        }
        Err(e) => {
            println!("Error receiving response: {}", e);
        }
    }

    // Wait for the listener thread to complete
    listener_thread.join().unwrap();

    println!("Example completed successfully");
    Ok(())
}
