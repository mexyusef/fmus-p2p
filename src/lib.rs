//! FMUS P2P Library
//!
//! A peer-to-peer networking library with a focus on developer experience.

pub mod constants;
pub mod error;
pub mod messaging;
pub mod routing;
pub mod transport;

// Re-export commonly used types
pub use error::{Error, Result};
pub use messaging::{Message, MessageId, PubSub, Topic};
pub use routing::PeerId;