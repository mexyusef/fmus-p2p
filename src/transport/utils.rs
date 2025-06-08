//! Utility functions for the transport module.

use std::io::{self, Read, Write};
use std::net::SocketAddr;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::{Error, Result};

/// Error type for transport-related errors.
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    /// I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    /// Message too large.
    #[error("Message too large: {0} > {1}")]
    MessageTooLarge(usize, usize),

    /// Timeout.
    #[error("Timeout: {0}")]
    Timeout(String),

    /// Invalid protocol.
    #[error("Invalid protocol: {0}")]
    InvalidProtocol(String),

    /// Connection error.
    #[error("Connection error: {0}")]
    Connection(String),

    /// Other error.
    #[error("Other error: {0}")]
    Other(String),
}

/// Split an address into its components.
pub fn split_addr(addr: &SocketAddr) -> (String, u16) {
    (addr.ip().to_string(), addr.port())
}

/// Read a length-prefixed message from a reader.
pub async fn read_length_prefixed<R>(reader: &mut R, max_size: usize) -> Result<Option<Bytes>>
where
    R: AsyncRead + Unpin,
{
    // Read the length prefix (4 bytes, big endian)
    let len = match reader.read_u32().await {
        Ok(len) => len as usize,
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            // End of stream
            return Ok(None);
        }
        Err(e) => return Err(Error::Io(e)),
    };

    // Check if the message is too large
    if len > max_size {
        return Err(Error::Transport(TransportError::MessageTooLarge(len, max_size)));
    }

    // Read the message
    let mut buf = BytesMut::with_capacity(len);
    buf.resize(len, 0);

    match reader.read_exact(&mut buf).await {
        Ok(_) => Ok(Some(buf.freeze())),
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            // Unexpected end of stream
            Err(Error::Transport(TransportError::Other(
                "Unexpected end of stream".to_string(),
            )))
        }
        Err(e) => Err(Error::Io(e)),
    }
}

/// Write a length-prefixed message to a writer.
pub async fn write_length_prefixed<W>(writer: &mut W, data: &[u8], max_size: usize) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    // Check if the message is too large
    if data.len() > max_size {
        return Err(Error::Transport(TransportError::MessageTooLarge(
            data.len(),
            max_size,
        )));
    }

    // Write the length prefix (4 bytes, big endian)
    writer.write_u32(data.len() as u32).await?;

    // Write the message
    writer.write_all(data).await?;

    // Flush the writer
    writer.flush().await?;

    Ok(())
}

/// Synchronous version of read_length_prefixed.
pub fn read_length_prefixed_sync<R>(reader: &mut R, max_size: usize) -> Result<Option<Bytes>>
where
    R: Read,
{
    // Read the length prefix (4 bytes, big endian)
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf) {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            // End of stream
            return Ok(None);
        }
        Err(e) => return Err(Error::Io(e)),
    }

    let len = u32::from_be_bytes(len_buf) as usize;

    // Check if the message is too large
    if len > max_size {
        return Err(Error::Transport(TransportError::MessageTooLarge(len, max_size)));
    }

    // Read the message
    let mut buf = vec![0u8; len];
    match reader.read_exact(&mut buf) {
        Ok(_) => Ok(Some(Bytes::from(buf))),
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            // Unexpected end of stream
            Err(Error::Transport(TransportError::Other(
                "Unexpected end of stream".to_string(),
            )))
        }
        Err(e) => Err(Error::Io(e)),
    }
}

/// Synchronous version of write_length_prefixed.
pub fn write_length_prefixed_sync<W>(writer: &mut W, data: &[u8], max_size: usize) -> Result<()>
where
    W: Write,
{
    // Check if the message is too large
    if data.len() > max_size {
        return Err(Error::Transport(TransportError::MessageTooLarge(
            data.len(),
            max_size,
        )));
    }

    // Write the length prefix (4 bytes, big endian)
    writer.write_all(&(data.len() as u32).to_be_bytes())?;

    // Write the message
    writer.write_all(data)?;

    // Flush the writer
    writer.flush()?;

    Ok(())
}
