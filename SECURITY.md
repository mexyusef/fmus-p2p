# Security Policy

## Supported Versions

Currently, we are providing security updates for the following versions:

| Version | Supported          |
| ------- | ------------------ |
| 0.0.1   | :white_check_mark: |

## Reporting a Vulnerability

We take the security of FMUS-P2P seriously. If you believe you've found a security vulnerability, please follow these steps:

1. **Do not disclose the vulnerability publicly**
2. **Email the maintainers directly** at [INSERT EMAIL HERE]
3. Include as much information as possible:
   - A description of the vulnerability
   - Steps to reproduce
   - Potential impact
   - Suggested fix (if any)

## What to Expect

- We will acknowledge receipt of your vulnerability report within 48 hours
- We will provide a more detailed response within 7 days
- We will work with you to understand and address the issue
- We will keep you informed of our progress

## Security Measures

FMUS-P2P implements several security measures:

- All connections can be encrypted using the Noise Protocol Framework
- Authentication of peers using public key cryptography
- Message signing for data integrity
- Regular security audits of the codebase

## Best Practices for Users

When using FMUS-P2P in your applications, we recommend:

1. Always enable encryption for production deployments
2. Keep your node's private keys secure
3. Implement proper access control in your application
4. Update to the latest version to benefit from security fixes
5. Follow the principle of least privilege when configuring nodes
