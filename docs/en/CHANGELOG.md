# Changelog

> [简体中文（默认）](../../CHANGELOG.md) | **English** | [Home](README.md)

## [0.25.4] - 2026-12-29

### Changed

- HutaoAPI serves `/docs` and `/openapi.json` by default. Registered HTTP routes appear automatically. Use the first line of a handler docstring for its summary and subsequent paragraphs for details, or set `summary=` and `description=` on the route. Built-in text defaults to Simplified Chinese. Set `HutaoAPI(docs_language="en")` to default to English.

## [0.25.3] - 2026-12-16

### Changed
- Updated all PyPI project URLs and documentation links to the new GitHub repository `https://github.com/zhangyuefeng-love-hutao/hutaoapi`.

## [0.25.2] - 2026-12-16

### Added
- **macOS `universal2` prebuilt wheel**: Added single-wheel support for both Apple Silicon (`arm64`) and Intel (`x86_64`) Macs along with `macos-latest` CI test verification.
- **Automated multi-platform release pipeline**: Tag releases automatically test, verify (`twine check --strict`), and publish Linux (`cp310-abi3` + `cp314t` No-GIL), Windows `x64`, macOS `universal2`, and `sdist` with `SHA256SUMS.txt` to PyPI and GitHub Releases.

### Fixed
- Widened `Scheduler` test sleep window in `tests/test_v0250.py` for Windows CI timer granularity stability.

## [0.25.1] - 2026-12-16

### Changed
- Upgraded PyPI & GitHub open-source documentation to full bilingual Chinese (default) + English, added MIT `LICENSE`, author metadata (`张越峰`), `[project.urls]`, and Python 3.14 classifier.
- Added source distribution (`sdist`) alongside cross-platform wheels, verified with `twine check --strict`.
- Added Operations & FastAPI Replacement Specification, Zero-to-Production Tutorial, and Compatibility Matrix.

## [0.25.0] - 2026-12-16

### Added
- Pure-Rust TLS 1.2/1.3 & HTTP/2 server (`rustls` + `rustls-rustcrypto` + ALPN `h2`/`http/1.1` + `--ssl-reload`).
- Off-GIL `Client`, `AsyncClient`, and `ServiceClient` (HTTPS, redirects, proxies, multipart, cookies, streaming SSE, failover + circuit breaker).
- Zero-alloc `DoneAwaitable`, reusable `NativeWaiter`, `DirectSocket.recv_batch()`, and `NativeLoopCore` (`ws@1` 1.13× and `ws@64` 1.03× faster than FastAPI+`uvloop`).
- Zero-copy Pydantic v2 serializer hook bridge + Starlette datastructures + opt-in `enable_fastapi_compat()`.
- Native ecosystem: `realtime`, `resilience`, `tasks`, `auth`, `telemetry`, offline bilingual `studio`, and CLI `gen-ts`/`doctor`/`bench`.

### Fixed
- Fixed `/docs` Copy cURL failure on non-HTTPS/HTTP origins via universal `copyText()` fallback (`navigator.clipboard` → off-screen `<textarea>` `execCommand("copy")` → `window.prompt`) and shell escaping.
