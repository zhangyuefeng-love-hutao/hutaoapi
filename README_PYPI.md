# HutaoAPI

> **简体中文（默认）** | [English](#hutaoapi-english)

> GitHub 仓库：<https://github.com/zhangyuefeng-love-hutao/hutaoapi> · [工程操作规范](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/OPERATIONS_SPEC.md) · [完整实战教程](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/TUTORIAL.md) · [FastAPI 兼容性矩阵](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/COMPATIBILITY_MATRIX.md)

**HutaoAPI** 是一个独立的 **Rust + Python** 混合架构 HTTP、WebSocket、TLS/HTTP2 与 API 框架，提供与 FastAPI 核心编程模型高度一致的开发体验，同时保持 **零 Python 运行时依赖**（基础安装无需 `fastapi`、`starlette`、`uvicorn`、`httptools`、`python-multipart` 或 `pydantic`）。

> **架构定位**：在绝大多数 REST API、文件服务、实时 WebSocket/SSE、AI 流式网关与低内存容器部署场景中，HutaoAPI 可作为 **FastAPI + Uvicorn + Starlette 栈的独立替代方案**；对于依赖 Pydantic v2 高级钩子或第三方 FastAPI 扩展的项目，框架内置零拷贝 Pydantic v2 桥接与可选的惰性兼容垫片（`hutaoapi.compat.enable_fastapi_compat()`），并明确界定兼容性边界。

---

默认自动提供 `/docs` 和 `/openapi.json`。注册 HTTP 路由后即可查看文档。可以在处理函数的文档字符串首行写中文摘要，后续段落写详细说明，也可通过路由的 `summary=` 和 `description=` 显式指定。内置文案默认简体中文，可用 `HutaoAPI(docs_language="en")` 将默认语言设为英语。

## 核心特性

| 维度 | 能力说明 |
| --- | --- |
| **零依赖纯净内核** | 单一 wheel 安装（Linux `x86_64` / Windows `x64` / macOS `universal2` Apple Silicon + Intel），支持 CPython `3.10–3.14`（`cp310-abi3`）与实验性 Free-Threaded No-GIL（`cp314t`）；源码编译纯 Rust、无需 C 编译器。 |
| **Rust 底层热路径** | 基于 Tokio + Hyper + Axum + PyO3：内置 SWAR JSON 编解码、编译期 `SchemaValidator`、有界流式 multipart 与 O(1) 硬链接落盘 `UploadFile.save_to()`、安全静态文件直通、CORS、脱 GIL GZip、限流、Prometheus `/metrics`、反代头解析与文件监听热重载。 |
| **原生 TLS 1.2/1.3 与 HTTP/2** | 纯 Rust `rustls` 实现，支持服务端 `--ssl-certfile` / `--ssl-keyfile`、ALPN `h2` / `http/1.1` 自动协商与 `--ssl-reload` 证书无停机热重载。 |
| **FastAPI 风格开发与迁移** | 顶层导出 `HutaoAPI`/`FastAPI`、`APIRouter`、`Depends`、`Security`、`BaseModel`/`BaseSettings`/`Field`/`TypeAdapter`、`UploadFile`、`HTTPException`、`TestClient`、`status` 等；自动兼容 Pydantic v2（含 `@field_serializer` / `@model_serializer` / `@computed_field`）。 |
| **脱 GIL 原生 HTTP 客户端** | 内置 `Client`、`AsyncClient` 与 `ServiceClient`（支持 HTTPS、重定向、代理、multipart、Cookies、流式 SSE、多节点故障切换与熔断）。 |
| **零跳 WebSocket 与实时套件** | Unix 零跳 `DirectSocket` + `NativeWaiter`/`DoneAwaitable`、`WebSocketHub` 2.0（房间在线态、标签过滤与广播）、`EventStream`（SSE 心跳 + `Last-Event-ID` 环形重放）与 PCM16 `StreamPipeline`。 |
| **开箱即用原生生态** | `hutaoapi.resilience`（16 分片 Rust `NativeCache`、`@app.cached`、`CircuitBreaker`、`Bulkhead`、`IdempotencyGuard`、`KeysetPage`）、`hutaoapi.tasks`（Rust Cron `Scheduler` + SQLite WAL `TaskQueue`）、`hutaoapi.auth`（Ed25519/HS256 `TokenEngine`、`PolicyGuard`、`ApiKeyGateway`、`CSRFMiddleware`）、`hutaoapi.telemetry`（W3C Trace、`Histogram`、`OTLPExporter`）。 |
| **工程工具与离线调试台** | 内置零 CDN 离线双语 `/docs`（默认中文、一键切英文，支持 HTTP/HTTPS 全环境复制 cURL）、`app.enable_studio(path="/_studio")` 实时观测台，以及 CLI `run` / `check` / `doctor` / `gen-ts` / `bench`。 |

---

## 安装

要求 **Python >= 3.10**：

```bash
# 基础安装（零外部 Python 依赖）
pip install hutaoapi

# 可选：若业务需要使用 Pydantic v2 高级模型
pip install "hutaoapi[pydantic]"
```

---

## 快速开始

创建 `main.py`：

```python
from hutaoapi import BaseModel, ConfigDict, Field, HutaoAPI

app = HutaoAPI(
    title="Inventory API",
    version="1.0.0",
    max_body_bytes=4 * 1024 * 1024,
    max_upload_bytes=64 * 1024 * 1024,
    sync_concurrency=32,
)

app.add_json_route("/health", {"status": "ok"})


class ItemIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: str = Field(..., min_length=2, max_length=64)
    qty: int = Field(..., ge=1, le=1000)


@app.post("/items")
async def create_item(item: ItemIn):
    return {"ok": True, "name": item.name, "qty": item.qty}
```

启动与检查：

```bash
hutaoapi run main:app --host 127.0.0.1 --port 8000 --reload
hutaoapi check main:app
hutaoapi doctor main:app
hutaoapi gen-ts main:app -o client.ts
```

---

## 替代 FastAPI 生产必守操作规范

1. **显式声明上限**：默认 `max_body_bytes = 1 MiB`、`max_upload_bytes = 64 MiB`。大 JSON / 大文件业务必须在 `HutaoAPI(...)` 中显式配置，并使 `sync_concurrency` 与数据库连接池匹配。
2. **统一异常类型**：必须抛出 `hutaoapi.HTTPException`，不要混用其他框架异常。
3. **异步路由阻塞调用**：统一使用 `await asyncio.to_thread(fn, ...)`，避免阻塞事件循环。
4. **大文件落盘**：优先使用 `await upload_file.save_to(path)`（同分区 O(1) 硬链接），避免整块读入 Python 内存。
5. **反代头安全**：仅在受控反代之后开启 `proxy_headers=True` 并收窄 `--forwarded-allow-ips`。
6. **隔离测试**：使用 `from hutaoapi.testclient import TestClient`，建议在未安装 `fastapi`/`uvicorn` 的环境运行 CI。
7. **第三方扩展兼容**：仅当第三方包内部硬编码 `import fastapi`/`import starlette` 时，在入口显式调用 `from hutaoapi import enable_fastapi_compat; enable_fastapi_compat()`。

完整规范与兼容边界请见：[工程操作规范](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/OPERATIONS_SPEC.md) · [兼容性矩阵](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/COMPATIBILITY_MATRIX.md)。

---

## 同机基准实测摘要（vs FastAPI `0.168.1` + Uvicorn + `uvloop`）

> Linux `x86_64` Docker 隔离环境、Python `3.12.7`、`--no-access-log`。仅反映框架层开销，实际业务吞吐受数据库与上游 I/O 影响。

| 基准场景 | HutaoAPI `0.25.x` | FastAPI + `uvloop` | 对比 |
| --- | ---: | ---: | --- |
| WebSocket 逐帧回显 `ws@1` | **11,448.6 msg/s** (P95 0.149 ms) | 10,132.5 msg/s (P95 0.165 ms) | **1.13× 吞吐**，P95 低 9.7% |
| WebSocket 逐帧回显 `ws@64` | **40,652.5 msg/s** (P95 1.851 ms) | 39,498.6 msg/s (P95 2.148 ms) | **1.03× 吞吐**，P95 低 13.8%，CPU 省 8.3% |
| 64 线程 `http.client` → `/health` | **7,581.5 rps** (CPU 187.5 ms/10k) | 6,475.3 rps (CPU 1,268.7 ms/10k) | **1.17× 吞吐**，服务端省 **6.77× CPU** |
| 64 线程 `hutaoapi.Client` → `/items/{id}` | **42,196.0 rps** (CPU 165.6 ms/10k) | 7,682.9 rps (CPU 1,300.0 ms/10k) | **5.49× 吞吐**，服务端省 **7.85× CPU** |
| 64 连接房间广播（`WebSocketHub`） | **249,247 投递/s** (CPU 7.8 ms/10k) | — | 较 Python 循环广播省 **2.0× CPU** |

---

<a id="hutaoapi-english"></a>

# HutaoAPI (English)

> [简体中文（默认）](#hutaoapi) | **English**

> GitHub: <https://github.com/zhangyuefeng-love-hutao/hutaoapi> · [Operations Spec](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/docs/en/OPERATIONS_SPEC.md) · [Full Tutorial](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/docs/en/TUTORIAL.md) · [Compatibility Matrix](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/docs/en/COMPATIBILITY_MATRIX.md)

**HutaoAPI** is an independent **Rust + Python** hybrid HTTP, WebSocket, TLS/HTTP2, and API framework offering FastAPI-compatible ergonomics with **zero Python runtime dependencies** (no `fastapi`, `starlette`, `uvicorn`, `httptools`, `python-multipart`, or `pydantic` required).

> **Positioning**: Designed as a standalone, low-memory, high-throughput drop-in replacement for the `FastAPI + Uvicorn + Starlette` stack in REST APIs, file services, realtime WebSocket/SSE backends, AI streaming gateways, and containerized edge deployments. For projects relying on Pydantic v2 serializer hooks or third-party FastAPI extensions, HutaoAPI provides a zero-copy Pydantic v2 bridge and an opt-in lazy shim (`enable_fastapi_compat()`), with clear boundaries documented in the Compatibility Matrix.

HutaoAPI serves `/docs` and `/openapi.json` by default. Registered HTTP routes appear automatically. Use the first line of a handler docstring for its summary and subsequent paragraphs for details, or set `summary=` and `description=` on the route. Built-in text defaults to Simplified Chinese. Set `HutaoAPI(docs_language="en")` to default to English.

## Key Capabilities

- **Zero Python Runtime Dependencies & Pure-Rust Build**: Single wheel for Linux `x86_64`, Windows `x64`, and macOS `universal2` (Apple Silicon + Intel), supporting CPython `3.10–3.14` (`cp310-abi3`) and experimental Free-Threaded No-GIL (`cp314t`). Built with Tokio + Hyper + Axum + PyO3 + `rustls-rustcrypto` + `ed25519-dalek` (no C compiler required).
- **Native TLS 1.2/1.3 & HTTP/2**: Server-side ALPN `h2`/`http/1.1` negotiation and zero-downtime certificate hot-reload (`--ssl-certfile`, `--ssl-keyfile`, `--ssl-reload`).
- **Off-GIL Native HTTP Client**: `Client`, `AsyncClient`, and `ServiceClient` with HTTPS, redirects, proxies, multipart uploads, cookies, streaming SSE (`iter_sse`/`aiter_sse`), multi-upstream failover, and Rust circuit breakers.
- **Zero-Hop WebSocket & Realtime Suite**: Unix `DirectSocket` + `NativeWaiter`/`DoneAwaitable` (`ws@64`: 40,652.5 msg/s vs FastAPI+`uvloop` 39,498.6 msg/s), `WebSocketHub` 2.0 (presence, tags, filtered broadcast), `EventStream` (SSE heartbeat + `Last-Event-ID` ring replay), and PCM16 `StreamPipeline`.
- **Batteries-Included Native Ecosystem**: `hutaoapi.resilience` (`NativeCache`, `@app.cached`, `CircuitBreaker`, `Bulkhead`, `IdempotencyGuard`, `KeysetPage`), `hutaoapi.tasks` (Rust Cron `Scheduler`, SQLite WAL `TaskQueue`), `hutaoapi.auth` (Ed25519/HS256 `TokenEngine`, `PolicyGuard`, `ApiKeyGateway`, `CSRFMiddleware`), `hutaoapi.telemetry` (W3C Trace, `Histogram`, `OTLPExporter`), offline bilingual `/docs` & `app.enable_studio(path="/_studio")`, and CLI `run` / `check` / `doctor` / `gen-ts` / `bench`.

## Installation & Quickstart

```bash
pip install hutaoapi
# Optional: enable zero-copy Pydantic v2 integration
pip install "hutaoapi[pydantic]"
```

```python
from hutaoapi import BaseModel, ConfigDict, Field, HutaoAPI

app = HutaoAPI(
    title="Inventory API",
    version="1.0.0",
    max_body_bytes=4 * 1024 * 1024,
    max_upload_bytes=64 * 1024 * 1024,
    sync_concurrency=32,
)
app.add_json_route("/health", {"status": "ok"})

class ItemIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: str = Field(..., min_length=2, max_length=64)
    qty: int = Field(..., ge=1, le=1000)

@app.post("/items")
async def create_item(item: ItemIn):
    return {"ok": True, "name": item.name, "qty": item.qty}
```

```bash
hutaoapi run main:app --host 127.0.0.1 --port 8000 --reload
hutaoapi check main:app
hutaoapi doctor main:app
```

## Production Operating Rules (Replacing FastAPI)

1. Always set explicit `max_body_bytes`, `max_upload_bytes`, and `sync_concurrency` matching your DB pool.
2. Raise `hutaoapi.HTTPException` consistently; never mix external exception classes.
3. Offload blocking calls in `async def` routes with `await asyncio.to_thread(fn, ...)`.
4. Persist large uploads with `await upload_file.save_to(path)` (O(1) hard-link on the same filesystem).
5. Enable `proxy_headers=True` only behind trusted reverse proxies and restrict `--forwarded-allow-ips`.
6. Run CI with `from hutaoapi.testclient import TestClient` in a clean environment without `fastapi`/`uvicorn`.

## License

MIT License — Copyright (c) 2026 张越峰 (Zhang Yuefeng).
