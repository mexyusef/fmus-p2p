# Contributing to FMUS-P2P

Thank you for your interest in contributing to FMUS-P2P! This document provides guidelines and instructions for contributing to this project.

## Code of Conduct

By participating in this project, you agree to abide by our code of conduct:

- Be respectful and inclusive
- Be patient and welcoming
- Be thoughtful
- Be collaborative
- When disagreeing, try to understand why

## How Can I Contribute?

### Reporting Bugs

Before submitting a bug report:
- Check the issue tracker to see if the bug has already been reported
- Collect information about the bug:
  - Steps to reproduce
  - Expected behavior
  - Actual behavior
  - Version of the library
  - Operating system and version
  - Any relevant logs or error messages

When submitting a bug report:
- Use a clear and descriptive title
- Describe the exact steps to reproduce the problem
- Explain the behavior you expected and what actually happened
- Include code samples if possible

### Suggesting Enhancements

When suggesting an enhancement:
- Use a clear and descriptive title
- Provide a detailed description of the suggested enhancement
- Explain why this enhancement would be useful to most users
- List some examples of how this enhancement would be used

### Pull Requests

- Fill in the required template
- Do not include issue numbers in the PR title
- Follow the Rust coding style
- Include tests for new features
- Update documentation for changes
- End all files with a newline

## Development Process

### Setting Up the Development Environment

1. Fork the repository
2. Clone your fork locally:
   ```
   git clone https://github.com/mexyusef/fmus-p2p.git
   cd fmus-p2p
   ```
3. Set up the upstream remote:
   ```
   git remote add upstream https://github.com/mexyusef/fmus-p2p.git
   ```
4. Create a branch for your changes:
   ```
   git checkout -b feature-or-fix-branch
   ```

### Making Changes

1. Make your changes to the codebase
2. Run tests to ensure your changes don't break existing functionality:
   ```
   cargo test
   ```
3. Format your code:
   ```
   cargo fmt
   ```
4. Check for common issues with clippy:
   ```
   cargo clippy
   ```

### Submitting Changes

1. Commit your changes:
   ```
   git commit -m "Brief description of your changes"
   ```
2. Push to your fork:
   ```
   git push origin feature-or-fix-branch
   ```
3. Submit a pull request from your branch to the main repository

## Coding Guidelines

### Rust Style

- Follow the [Rust Style Guide](https://doc.rust-lang.org/1.0.0/style/README.html)
- Use `cargo fmt` to format your code
- Use `cargo clippy` to catch common mistakes
- Write documentation comments for public API items

### Testing

- Write unit tests for new code
- Ensure all tests pass before submitting a pull request
- Consider adding integration tests for new features

### Documentation

- Update documentation to reflect your changes
- Document new features, options, and behaviors
- Include examples for new functionality

## Project Structure

- `src/`: Source code
  - `lib.rs`: Library entry point
  - `transport/`: Transport layer implementations
  - `routing/`: Routing and peer discovery
  - `messaging/`: Message types and pub/sub
  - `node/`: Node implementation and API
- `examples/`: Example applications
- `tests/`: Integration tests
- `benches/`: Benchmarks

## Getting Help

If you need help with the contribution process or have questions about the project:

- Open an issue with your question
- Contact the maintainers directly
- Join the community chat (if available)

Thank you for contributing to FMUS-P2P!
