# 变更日志（Changelog）

> **简体中文（默认）** | [English](docs/en/CHANGELOG.md) | [返回首页](README.md)

所有值得关注的变更都将记录在本文件中。格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/) 与语义化版本规范。

## [0.25.4] - 2026-12-29

### Changed

- 默认自动提供 `/docs` 和 `/openapi.json`。注册 HTTP 路由后即可查看文档。可以在处理函数的文档字符串首行写中文摘要，后续段落写详细说明，也可通过路由的 `summary=` 和 `description=` 显式指定。内置文案默认简体中文，可用 `HutaoAPI(docs_language="en")` 将默认语言设为英语。

## [0.25.3] - 2026-12-16

### Changed
- 更新全部 PyPI 元数据链接与文档地址至新 GitHub 仓库 `https://github.com/zhangyuefeng-love-hutao/hutaoapi`。

## [0.25.2] - 2026-12-16

### Added
- **macOS `universal2` 全架构预编译轮子**：通过 GitHub Actions 自动化流水线提供单轮同时兼容 Apple Silicon（M1–M4 `arm64`）与 Intel（`x86_64`）的 macOS 预编译包，并新增 `macos-latest` 自动化全量测试。
- **全平台自动发版流水线**：通过 PyPI Trusted Publishing 与 GitHub Releases 一次性自动发布 Linux（`cp310-abi3` + `cp314t` No-GIL）、Windows `x64`、macOS `universal2` 与源码包 `sdist`（附带 `SHA256SUMS.txt`）。

### Fixed
- 放宽 `test_v0250.py` 中 `Scheduler` 测试睡眠窗口以消除 Windows CI 定时器粒度抖动。

## [0.25.1] - 2026-12-16

### Changed
- 全面升级 PyPI 与 GitHub 开源文档体系（默认简体中文 + 完整英文对照），补齐 MIT `LICENSE`、`authors`（张越峰）、`[project.urls]` 与 Python 3.14 分类器。
- 新增源码发行包（`sdist`）及三端预编译 wheel，全套产物通过 `twine check --strict` 校验。
- 新增《工程操作与 FastAPI 替代规范》、《从零到生产完整实战教程》与《FastAPI/Starlette/Pydantic v2 兼容性边界矩阵》。

## [0.25.0] - 2026-12-16

### Added
- **原生 TLS 1.2/1.3 与 HTTP/2**：新增纯 Rust `rustls` + `rustls-rustcrypto` + `tokio-rustls` 服务端支持（`ssl_certfile`、`ssl_keyfile`、`ssl_reload` 无停机热重载与 ALPN `h2`/`http/1.1`）。
- **公网级脱 GIL 原生客户端**：升级 `Client` / `AsyncClient` 支持 HTTPS、重定向、HTTP/CONNECT 代理、multipart `files`、Cookies 与流式 SSE（`iter_sse`/`aiter_sse`）；新增内置熔断与多节点故障切换的 `ServiceClient`。
- **P1 零 Future WebSocket 与事件循环核心**：新增 Rust `DoneAwaitable`、单连接复用 `NativeWaiter`、`DirectSocket.recv_batch()` 与 `NativeLoopCore`（Rust 就绪队列 + 最小堆定时器），`ws@1`（1.13×）与 `ws@64`（40,653 msg/s，1.03×）全面反超 FastAPI + `uvloop`。
- **Pydantic v2 高级钩子零拷贝桥接与惰性兼容层**：直通 `__pydantic_serializer__.to_json()`（支持 `@field_serializer`/`@model_serializer`/`@computed_field`），补齐 `URL`/`QueryParams`/`MutableHeaders`/`app.router`/`APIRoute.dependant`，新增 `hutaoapi.compat.enable_fastapi_compat()`。
- **HutaoAPI 专属原生生态**：
  - `hutaoapi.realtime`：`WebSocketHub` 2.0、`EventStream`、`StreamPipeline`
  - `hutaoapi.resilience`：`NativeCache`、`@app.cached`、`CircuitBreaker`、`Bulkhead`、`IdempotencyGuard`、`KeysetPage`
  - `hutaoapi.tasks`：Rust Cron `Scheduler`、内存/SQLite WAL `TaskQueue`
  - `hutaoapi.auth`：纯 Rust Ed25519 / HS256 `TokenEngine`、`RevocationStore`、`PolicyGuard`、`ApiKeyGateway`、`CSRFMiddleware`
  - `hutaoapi.telemetry`：W3C `traceparent`、`Histogram`、`OTLPExporter`、`TelemetryMiddleware`
  - `hutaoapi.studio`：离线双语观测台 `app.enable_studio(path="/_studio")`
  - CLI：`hutaoapi gen-ts`、`hutaoapi doctor`、`hutaoapi bench`

### Fixed
- **修复 `/docs` 复制 cURL 失效**：新增跨 HTTP/HTTPS/iframe 的 `copyText()` 剪贴板回退（`navigator.clipboard` → 离屏 `<textarea>` + `document.execCommand("copy")` → `window.prompt`）与 Shell 单引号转义 `shEsc()`。

## [0.21.0] - 2026-12-16

### Added
- Unix 零跳单线程 Rust WebSocket 引擎（`DirectSocket` RawFd 移交）与原生 `WebSocketHub` / 脱 Python 心跳及 PCM16 静音滤波。
- 脱 GIL 原生 HTTP 客户端初版（`Client` / `AsyncClient`）。
- Linux Rust `NativeEpoll`（`hutaoloop`）与 Free-Threaded `cp314-cp314t` No-GIL 支持。
