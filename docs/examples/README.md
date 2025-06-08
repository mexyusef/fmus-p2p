# FMUS-P2P Examples

This directory contains examples demonstrating how to use the FMUS-P2P library for various use cases.

## Available Examples

### Simple Chat

A basic chat application that allows multiple nodes to communicate with each other.

```bash
# Run in terminal 1 (server)
cargo run --example simple_chat -- --port 4001

# Run in terminal 2 (client)
cargo run --example simple_chat -- --port 4002 --connect 127.0.0.1:4001
```

[View Source](../../examples/simple_chat.rs)

### File Sharing

A peer-to-peer file sharing application that demonstrates how to transfer files between nodes.

```bash
# Run in terminal 1 (sharing a file)
cargo run --example file_sharing -- --port 4001 --share path/to/file.txt

# Run in terminal 2 (downloading the file)
cargo run --example file_sharing -- --port 4002 --connect 127.0.0.1:4001 --download file_id --output path/to/save.txt
```

[View Source](../../examples/file_sharing.rs)

### Key-Value Store

A distributed key-value store built on top of FMUS-P2P.

```bash
# Run in terminal 1
cargo run --example key_value_store -- --port 4001

# Run in terminal 2
cargo run --example key_value_store -- --port 4002 --connect 127.0.0.1:4001

# Store a value
cargo run --example key_value_store -- --port 4003 --connect 127.0.0.1:4001 --put mykey myvalue

# Get a value
cargo run --example key_value_store -- --port 4004 --connect 127.0.0.1:4002 --get mykey
```

[View Source](../../examples/key_value_store.rs)

### UDP Transport

Demonstrates how to use the UDP transport protocol instead of the default TCP.

```bash
# Run in terminal 1
cargo run --example udp_transport -- --port 4001

# Run in terminal 2
cargo run --example udp_transport -- --port 4002 --connect 127.0.0.1:4001
```

[View Source](../../examples/udp_transport.rs)

### Standalone UDP

A minimal example showing how to use the UDP transport directly.

```bash
# Run in terminal 1
cargo run --example standalone_udp -- --listen 127.0.0.1:4001

# Run in terminal 2
cargo run --example standalone_udp -- --connect 127.0.0.1:4001
```

[View Source](../../examples/standalone_udp.rs)

## Running the Examples

To run any of the examples, use the following command:

```bash
cargo run --example <example_name> -- [arguments]
```

Replace `<example_name>` with the name of the example you want to run, and provide any necessary arguments.

## Creating Your Own Examples

If you've created an interesting example using FMUS-P2P, we'd love to include it in our examples directory! Please submit a pull request with your example and a brief description of what it demonstrates.
