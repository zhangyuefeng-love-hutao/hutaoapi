# HutaoAPI

> [简体中文（默认）](../../README.md) | **English**

[![PyPI version](https://img.shields.io/pypi/v/hutaoapi.svg)](https://pypi.org/project/hutaoapi/)
[![Python versions](https://img.shields.io/pypi/pyversions/hutaoapi.svg)](https://pypi.org/project/hutaoapi/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](../../LICENSE)

**HutaoAPI** is an independent **Rust + Python** hybrid HTTP, WebSocket, TLS/HTTP2, and API framework.  
It ships with **zero Python runtime dependencies**, preserves familiar FastAPI core ergonomics, and offloads networking, routing, JSON codecs, validation, streaming multipart uploads, TLS termination, WebSocket fanout, and high-frequency resilience primitives to a pure-Rust native kernel.

> **Open-Source Positioning (Strict Boundaries)**  
> HutaoAPI is designed as a standalone, low-memory, high-throughput replacement for the `FastAPI + Uvicorn + Starlette` stack, alongside an opinionated Rust-first native ecosystem (HTTP client, cache, task queue, Ed25519 auth, realtime channels, and observability).  
> For projects relying on third-party FastAPI/Starlette extensions, HutaoAPI offers an opt-in `enable_fastapi_compat()` bridge and zero-copy Pydantic v2 serialization, with exact boundaries listed in the [Compatibility Matrix](COMPATIBILITY_MATRIX.md).

---

HutaoAPI serves `/docs` and `/openapi.json` by default. Registered HTTP routes appear automatically. Use the first line of a handler docstring for its summary and subsequent paragraphs for details, or set `summary=` and `description=` on the route. Built-in text defaults to Simplified Chinese. Set `HutaoAPI(docs_language="en")` to default to English.

## Core Features

1. **Pure-Rust Kernel & Zero Python Runtime Dependencies**: Single wheel for Linux `x86_64`, Windows `x64`, and macOS `universal2` (Apple Silicon + Intel) with no `fastapi`, `starlette`, `uvicorn`, `httptools`, `python-multipart`, or `pydantic` required. Compiles purely in Rust without a C compiler across CPython `3.10–3.14` (`cp310-abi3`) and experimental Free-Threaded No-GIL (`cp314t`).
2. **Native TLS 1.2/1.3, HTTP/2 & Off-GIL Client**: Server-side `rustls` ALPN `h2`/`http/1.1` negotiation with zero-downtime certificate hot-reload (`--ssl-certfile`, `--ssl-keyfile`, `--ssl-reload`); off-GIL `Client`, `AsyncClient`, and `ServiceClient` supporting HTTPS, redirects, proxies, multipart, cookies, streaming SSE (`iter_sse`/`aiter_sse`), failover, and Rust circuit breakers.
3. **Dual-Track Ecosystem**:
   - **Track B (Smooth FastAPI Replacement)**: `HutaoAPI`/`FastAPI`, `APIRouter`, `Depends`, `Security`, `BaseModel`/`BaseSettings`/`TypeAdapter`, `UploadFile`, `TestClient`, `status`; automatic zero-copy Pydantic v2 `__pydantic_serializer__.to_json()` bridge (`@field_serializer`, `@model_serializer`, `@computed_field`); opt-in `enable_fastapi_compat()`.
   - **Track A (Native Rust-First Ecosystem)**: `hutaoapi.realtime` (`WebSocketHub` 2.0, `EventStream`, `StreamPipeline`), `hutaoapi.resilience` (`NativeCache`, `@app.cached`, `CircuitBreaker`, `Bulkhead`, `IdempotencyGuard`, `KeysetPage`), `hutaoapi.tasks` (Rust Cron `Scheduler`, SQLite WAL `TaskQueue`), `hutaoapi.auth` (Ed25519/HS256 `TokenEngine`, `PolicyGuard`, `ApiKeyGateway`, `CSRFMiddleware`), `hutaoapi.telemetry` (W3C Trace, `Histogram`, `OTLPExporter`), offline bilingual `/docs` & `app.enable_studio(path="/_studio")`, and CLI `run` / `check` / `doctor` / `gen-ts` / `bench`.

---

## Quickstart

```bash
pip install hutaoapi
# Optional: if using Pydantic v2 models
pip install "hutaoapi[pydantic]"
```

```python
from hutaoapi import BaseModel, ConfigDict, Field, HutaoAPI

app = HutaoAPI(
    title="Orders API",
    version="1.0.0",
    max_body_bytes=4 * 1024 * 1024,
    max_upload_bytes=64 * 1024 * 1024,
    sync_concurrency=32,
)
app.add_json_route("/health", {"status": "ok"})


class CreateOrder(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    sku: str = Field(..., min_length=2, max_length=64)
    qty: int = Field(..., ge=1, le=999)


@app.post("/orders")
async def create_order(body: CreateOrder):
    return {"ok": True, "sku": body.sku, "qty": body.qty}
```

```bash
hutaoapi run main:app --host 127.0.0.1 --port 8000 --reload
hutaoapi check main:app
hutaoapi doctor main:app
hutaoapi gen-ts main:app -o client.ts
```

---

## Benchmark Summary (`0.25.x` vs FastAPI `0.168.1` + Uvicorn + `uvloop`)

> Same-host Linux `x86_64` Docker isolated run, Python `3.12.7`, `--no-access-log`. Measures framework overhead only; real workloads depend on database and upstream I/O.

| Scenario | HutaoAPI `0.25.x` | FastAPI + `uvloop` | Comparison |
| --- | ---: | ---: | --- |
| WebSocket echo `ws@1` | **11,448.6 msg/s** (P95 0.149 ms) | 10,132.5 msg/s (P95 0.165 ms) | **1.13× throughput**, 9.7% lower P95 |
| WebSocket echo `ws@8` | **33,022.1 msg/s** (P95 0.352 ms) | 33,487.6 msg/s (P95 0.355 ms) | **0.99× parity**, slightly lower P95 |
| WebSocket echo `ws@64` | **40,652.5 msg/s** (P95 1.851 ms, CPU 171.9) | 39,498.6 msg/s (P95 2.148 ms, CPU 187.5) | **1.03× faster**, 13.8% lower P95, 8.3% less CPU |
| 64-thread `http.client` → `/health` | **7,581.5 rps** (CPU 187.5 ms/10k) | 6,475.3 rps (CPU 1,268.7 ms/10k) | **1.17× throughput**, **6.77× less CPU** |
| 64-thread `hutaoapi.Client` → `/health` | **39,457.3 rps** (CPU 175.0 ms/10k) | 9,851.6 rps (CPU 1,014.1 ms/10k) | **4.01× throughput**, **5.79× less CPU** |
| 64-thread `hutaoapi.Client` → `/items/{id}` | **42,196.0 rps** (CPU 165.6 ms/10k) | 7,682.9 rps (CPU 1,300.0 ms/10k) | **5.49× throughput**, **7.85× less CPU** |
| 64-conn room broadcast (`WebSocketHub`) | **249,247 deliveries/s** (CPU 7.8 ms/10k) | — | **2.0× less CPU** vs Python loop broadcast |

---

## Documentation

| Document | 简体中文（默认） | English |
| --- | --- | --- |
| Operations & FastAPI Replacement Spec | [OPERATIONS_SPEC.md](../../OPERATIONS_SPEC.md) | [OPERATIONS_SPEC.md](OPERATIONS_SPEC.md) |
| Full Zero-to-Production Tutorial | [TUTORIAL.md](../../TUTORIAL.md) | [TUTORIAL.md](TUTORIAL.md) |
| FastAPI / Starlette Compatibility Matrix | [COMPATIBILITY_MATRIX.md](../../COMPATIBILITY_MATRIX.md) | [COMPATIBILITY_MATRIX.md](COMPATIBILITY_MATRIX.md) |
| Changelog | [CHANGELOG.md](../../CHANGELOG.md) | [CHANGELOG.md](CHANGELOG.md) |
| Contributing Guide | [CONTRIBUTING.md](../../CONTRIBUTING.md) | [CONTRIBUTING.md](CONTRIBUTING.md) |
| Security Policy | [SECURITY.md](../../SECURITY.md) | [SECURITY.md](SECURITY.md) |

## License

MIT License — Copyright (c) 2026 张越峰 (Zhang Yuefeng). See [LICENSE](../../LICENSE).
