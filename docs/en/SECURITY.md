# Security Policy

> [简体中文（默认）](../../SECURITY.md) | **English** | [Home](README.md)

## Supported Versions

Security fixes are maintained for the latest minor release (`0.25.x`).

## Reporting a Vulnerability

Please do **not** open public issues for security vulnerabilities. Report privately via **GitHub Security → Advisories → Report a vulnerability** with reproduction steps, affected version, and environment details. We acknowledge reports within **72 hours**.

## Default Security Boundaries

- **Request/Upload Caps**: `max_body_bytes = 1 MiB` and `max_upload_bytes = 64 MiB` by default.
- **Path Traversal Guard**: `StaticFiles` validates canonical paths in Rust.
- **Reverse Proxy Headers**: `proxy_headers` is disabled by default; when enabled, defaults to `127.0.0.1,::1`.
- **TLS Verification**: `Client` / `AsyncClient` verify TLS certificates against `webpki-roots` by default; never use `verify=False` in production.
- **Private Uploads**: Always attach authentication & ownership checks before serving private `/uploads` files.
