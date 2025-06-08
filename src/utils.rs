//! Utility functions and helpers.

use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Get the current time in milliseconds since the UNIX epoch.
pub fn current_time_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards")
        .as_millis() as u64
}

/// Get the current time in seconds since the UNIX epoch.
pub fn current_time_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards")
        .as_secs()
}

/// Format a duration as a human-readable string.
pub fn format_duration(duration: Duration) -> String {
    let total_secs = duration.as_secs();

    if total_secs < 60 {
        return format!("{}s", total_secs);
    }

    let mins = total_secs / 60;
    let secs = total_secs % 60;

    if mins < 60 {
        return format!("{}m {}s", mins, secs);
    }

    let hours = mins / 60;
    let mins = mins % 60;

    if hours < 24 {
        return format!("{}h {}m {}s", hours, mins, secs);
    }

    let days = hours / 24;
    let hours = hours % 24;

    format!("{}d {}h {}m {}s", days, hours, mins, secs)
}

/// Format a size in bytes as a human-readable string.
pub fn format_size(size: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;
    const TB: u64 = GB * 1024;

    if size < KB {
        return format!("{} B", size);
    } else if size < MB {
        return format!("{:.2} KB", (size as f64) / (KB as f64));
    } else if size < GB {
        return format!("{:.2} MB", (size as f64) / (MB as f64));
    } else if size < TB {
        return format!("{:.2} GB", (size as f64) / (GB as f64));
    } else {
        return format!("{:.2} TB", (size as f64) / (TB as f64));
    }
}

/// Check if an IP address is a private address.
pub fn is_private_ip(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(ipv4) => {
            ipv4.is_private() ||
            ipv4.is_loopback() ||
            ipv4.is_link_local() ||
            ipv4.is_documentation() ||
            ipv4.is_broadcast()
        }
        IpAddr::V6(ipv6) => {
            ipv6.is_loopback() ||
            ipv6.is_unspecified() ||
            ipv6.is_unicast_link_local() ||
            ipv6.is_documentation()
        }
    }
}

/// Check if a socket address is a private address.
pub fn is_private_addr(addr: &SocketAddr) -> bool {
    is_private_ip(&addr.ip())
}

/// Generate a random string of a given length.
pub fn random_string(length: usize) -> String {
    use rand::Rng;
    use rand::distributions::Alphanumeric;

    rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(length)
        .map(char::from)
        .collect()
}

/// Extract the host and port from a multiaddr.
pub fn multiaddr_to_socket_addr(addr: &str) -> Option<SocketAddr> {
    // Simple parsing for addresses like /ip4/127.0.0.1/tcp/4001
    let parts: Vec<&str> = addr.split('/').collect();

    if parts.len() < 5 {
        return None;
    }

    if parts[1] == "ip4" && parts[3] == "tcp" {
        let ip = parts[2].parse::<IpAddr>().ok()?;
        let port = parts[4].parse::<u16>().ok()?;
        Some(SocketAddr::new(ip, port))
    } else if parts[1] == "ip6" && parts[3] == "tcp" {
        let ip = parts[2].parse::<IpAddr>().ok()?;
        let port = parts[4].parse::<u16>().ok()?;
        Some(SocketAddr::new(ip, port))
    } else {
        None
    }
}

/// Convert a socket address to a multiaddr string.
pub fn socket_addr_to_multiaddr(addr: &SocketAddr) -> String {
    match addr.ip() {
        IpAddr::V4(ip) => format!("/ip4/{}/tcp/{}", ip, addr.port()),
        IpAddr::V6(ip) => format!("/ip6/{}/tcp/{}", ip, addr.port()),
    }
}

/// Clamp a value between min and max.
pub fn clamp<T: PartialOrd>(value: T, min: T, max: T) -> T {
    if value < min {
        min
    } else if value > max {
        max
    } else {
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_duration() {
        assert_eq!(format_duration(Duration::from_secs(30)), "30s");
        assert_eq!(format_duration(Duration::from_secs(90)), "1m 30s");
        assert_eq!(format_duration(Duration::from_secs(3600 + 60 + 5)), "1h 1m 5s");
        assert_eq!(format_duration(Duration::from_secs(86400 + 3600 + 60 + 5)), "1d 1h 1m 5s");
    }

    #[test]
    fn test_format_size() {
        assert_eq!(format_size(512), "512 B");
        assert_eq!(format_size(1024), "1.00 KB");
        assert_eq!(format_size(1024 * 1024), "1.00 MB");
        assert_eq!(format_size(1024 * 1024 * 1024), "1.00 GB");
        assert_eq!(format_size(1024 * 1024 * 1024 * 1024), "1.00 TB");
    }

    #[test]
    fn test_is_private_ip() {
        // Private IPv4
        assert!(is_private_ip(&"192.168.0.1".parse().unwrap()));
        assert!(is_private_ip(&"10.0.0.1".parse().unwrap()));
        assert!(is_private_ip(&"172.16.0.1".parse().unwrap()));

        // Public IPv4
        assert!(!is_private_ip(&"8.8.8.8".parse().unwrap()));

        // Private IPv6
        assert!(is_private_ip(&"::1".parse().unwrap()));
        assert!(is_private_ip(&"fe80::1".parse().unwrap()));

        // Public IPv6
        assert!(!is_private_ip(&"2001:db8::1".parse().unwrap()));
    }

    #[test]
    fn test_multiaddr_conversion() {
        let addr = SocketAddr::new("127.0.0.1".parse().unwrap(), 4001);
        let multiaddr = socket_addr_to_multiaddr(&addr);

        assert_eq!(multiaddr, "/ip4/127.0.0.1/tcp/4001");

        let parsed = multiaddr_to_socket_addr(&multiaddr).unwrap();
        assert_eq!(parsed, addr);
    }
}
