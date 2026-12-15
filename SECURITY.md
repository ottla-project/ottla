# Security policy

Report security issues privately through GitHub: Security → Report a vulnerability. Please do not open a public issue.
Allow up to 90 days for a fix before public disclosure. Only the latest release receives security fixes.

[RELEASING.md](RELEASING.md#verifying-a-release) says how to verify a release and where its SBOM is.

## Post-quantum cryptography

- Connections ottla opens (Kafka, HTTPS, LDAPS) offer the hybrid key exchange X25519MLKEM768 first over TLS 1.3, and
  fall back to X25519 or a NIST curve when the other side lacks it. Whether a connection is protected depends on that side.
- ottla serves plain HTTP. The key exchange with browsers is the ingress's or proxy's.
- Certificates, OIDC tokens and release signatures still use classical signatures (RSA, ECDSA), as their ecosystems do.
