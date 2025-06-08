//! Constants used throughout the FMUS-P2P library.

/// Protocol version for wire format.
pub const PROTOCOL_VERSION: u8 = 1;

/// Default connection timeout in seconds.
pub const DEFAULT_CONNECTION_TIMEOUT_SECS: u64 = 30;

/// Default idle timeout in seconds.
pub const DEFAULT_IDLE_TIMEOUT_SECS: u64 = 300; // 5 minutes

/// Default TTL for messages in seconds.
pub const DEFAULT_MESSAGE_TTL_SECS: u64 = 300; // 5 minutes

/// Maximum message size in bytes.
pub const MAX_MESSAGE_SIZE: usize = 1_048_576; // 1 MB

/// Default buffer size for reading and writing.
pub const DEFAULT_BUFFER_SIZE: usize = 64 * 1024; // 64 KB

/// Maximum number of peers in the routing table.
pub const MAX_PEERS_IN_ROUTING_TABLE: usize = 1000;

/// Default Kademlia k-bucket size.
pub const DEFAULT_KBUCKET_SIZE: usize = 20;

/// Default number of peers to return in find_node responses.
pub const DEFAULT_FIND_NODE_RESPONSE_COUNT: usize = 10;

/// Default ping interval in seconds.
pub const DEFAULT_PING_INTERVAL_SECS: u64 = 60; // 1 minute

/// Default replication factor for DHT storage.
pub const DEFAULT_REPLICATION_FACTOR: u8 = 3;

/// Default port for the P2P service.
pub const DEFAULT_P2P_PORT: u16 = 4001;

/// Default port for mDNS discovery.
pub const DEFAULT_MDNS_PORT: u16 = 5353;

/// Protocol magic bytes for identifying packets.
pub const PROTOCOL_MAGIC: &[u8; 4] = b"FMUS";

/// Default connection backlog size.
pub const DEFAULT_BACKLOG_SIZE: u32 = 128;

/// Maximum subscription topic length.
pub const MAX_TOPIC_LENGTH: usize = 256;

/// Default maximum number of subscribers per topic.
pub const DEFAULT_MAX_SUBSCRIBERS_PER_TOPIC: usize = 100;

/// Maximum number of concurrent connections per node.
pub const MAX_CONCURRENT_CONNECTIONS: usize = 5000;

/// Default path MTU size.
pub const DEFAULT_PATH_MTU: usize = 1400;

/// Protocol header size in bytes.
pub const PROTOCOL_HEADER_SIZE: usize = 20;

/// Default circuit length for onion routing.
pub const DEFAULT_CIRCUIT_LENGTH: usize = 3;

/// Default expiration time for DHT records in seconds.
pub const DEFAULT_DHT_RECORD_EXPIRATION_SECS: u64 = 86400; // 24 hours

/// Default cache size for frequently accessed data.
pub const DEFAULT_CACHE_SIZE: usize = 10000;

/// Maximum number of retries for failed operations.
pub const MAX_RETRIES: u8 = 3;

/// Default exponential backoff base in milliseconds.
pub const DEFAULT_BACKOFF_BASE_MS: u64 = 100;

/// Default maximum backoff in milliseconds.
pub const DEFAULT_MAX_BACKOFF_MS: u64 = 30000; // 30 seconds

/// Default chunk size for file transfer in bytes.
pub const DEFAULT_CHUNK_SIZE: usize = 16 * 1024; // 16 KB

/// Default TTL for messages (in seconds).
pub const DEFAULT_MESSAGE_TTL: u64 = 3600; // 1 hour

/// Default maximum number of entries in the routing table.
pub const DEFAULT_ROUTING_TABLE_SIZE: usize = 1000;

/// Default timeout for network operations (in milliseconds).
pub const DEFAULT_TIMEOUT_MS: u64 = 10000; // 10 seconds

/// Maximum number of hops for a message.
pub const MAX_MESSAGE_HOPS: u8 = 32;

/// Default interval for peer discovery (in seconds).
pub const DEFAULT_DISCOVERY_INTERVAL: u64 = 60; // 1 minute

/// Maximum number of known peers to exchange during discovery.
pub const MAX_PEERS_EXCHANGE: usize = 20;

/// Default interval for cleanup tasks (in seconds).
pub const DEFAULT_CLEANUP_INTERVAL: u64 = 300; // 5 minutes

/// Maximum number of subscribers per topic.
pub const MAX_SUBSCRIBERS_PER_TOPIC: usize = 1000;

/// Maximum number of connections per node.
pub const MAX_CONNECTIONS: usize = 50;

/// Default buffer size for message channels.
pub const DEFAULT_CHANNEL_BUFFER_SIZE: usize = 100;

/// Default timeout for network operations in seconds.
pub const DEFAULT_NETWORK_TIMEOUT_SECS: u64 = 30;

/// Default port for node connections.
pub const DEFAULT_PORT: u16 = 4001;