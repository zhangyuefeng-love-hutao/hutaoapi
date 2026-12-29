# HutaoAPI

> **简体中文（默认）** | [English](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/docs/en/README.md)

[![PyPI version](https://img.shields.io/pypi/v/hutaoapi.svg)](https://pypi.org/project/hutaoapi/)
[![Python versions](https://img.shields.io/pypi/pyversions/hutaoapi.svg)](https://pypi.org/project/hutaoapi/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/LICENSE)

**HutaoAPI** 是一个独立的 **Rust + Python** 混合架构 HTTP、WebSocket、TLS/HTTP2 与 API 框架。  
框架基础安装 **零 Python 运行时依赖**，保留开发者熟悉的 FastAPI 核心编程模型，并将网络 I/O、路由解析、JSON 编解码、参数校验、文件流式落盘、TLS 终结、WebSocket 广播与高频治理原语下沉至纯 Rust 内核。

> **开源定位声明（严格边界）**  
> HutaoAPI 的目标是作为 **FastAPI + Uvicorn + Starlette 栈的独立、低内存、高性能替代方案**，并提供一套不背负历史包袱的原生 Rust 生态（客户端、缓存、任务队列、Ed25519 鉴权、实时通道与可观测性）。  
> 对于强依赖第三方 FastAPI/Starlette 扩展的项目，框架提供按需启用的 `enable_fastapi_compat()` 与零拷贝 Pydantic v2 桥接，并在 [兼容性与能力边界矩阵](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/COMPATIBILITY_MATRIX.md) 中如实列出全部支持项与限制。

---

默认自动提供 `/docs` 和 `/openapi.json`。注册 HTTP 路由后即可查看文档。可以在处理函数的文档字符串首行写中文摘要，后续段落写详细说明，也可通过路由的 `summary=` 和 `description=` 显式指定。内置文案默认简体中文，可用 `HutaoAPI(docs_language="en")` 将默认语言设为英语。

## 核心特性

### 1. 纯 Rust 内核与零 Python 运行时依赖
- **零外部 Python 包依赖**：安装单 wheel（支持 Linux `x86_64`、Windows `x64` 与 macOS `universal2` Apple Silicon + Intel）即可运行，不依赖 `fastapi`、`starlette`、`uvicorn`、`httptools`、`python-multipart` 或 `pydantic`。
- **零 C 编译器跨平台构建**：底层基于 Tokio + Hyper + Axum + PyO3 + `rustls-rustcrypto` + `ed25519-dalek`，纯 Rust 编译，覆盖 CPython `3.10–3.14`（`cp310-abi3`）与实验性 Free-Threaded No-GIL（`cp314t`）。
- **原生热路径优化**：SWAR JSON 编解码与键缓存、编译期单遍 `SchemaValidator`、有界流式 multipart 与 O(1) 硬链接 `UploadFile.save_to()`、静态文件安全直通、脱 GIL GZip/CORS/限流/Prometheus `/metrics`/反代头解析与文件监听热重载。

### 2. 原生 TLS 1.2/1.3、HTTP/2 与脱 GIL 客户端
- **服务端原生 TLS & HTTP/2**：支持 `--ssl-certfile`、`--ssl-keyfile`、`--ssl-reload`（无停机热重载证书）与 ALPN `h2` / `http/1.1` 自动协商。
- **公网级原生客户端**：`hutaoapi.Client` / `AsyncClient` / `ServiceClient` 全程释放 GIL，内置连接池、HTTPS、重定向、代理、multipart 上传、Cookies、流式 SSE（`iter_sse`/`aiter_sse`）、多节点故障切换与熔断。

### 3. 双轨生态架构（兼容 FastAPI + 原生 Rust 套件）
- **轨道 B（平滑替代 FastAPI）**：支持 `HutaoAPI`/`FastAPI`、`APIRouter`、`Depends`、`Security`、`BaseModel`/`BaseSettings`/`TypeAdapter`、`UploadFile`、`TestClient`、`status`；安装 `pydantic>=2` 时自动走 `__pydantic_serializer__.to_json()` 零拷贝路径（完整支持 `@field_serializer` / `@model_serializer` / `@computed_field`）；按需调用 `enable_fastapi_compat()` 桥接 `fastapi.*` / `starlette.*`。
- **轨道 A（HutaoAPI 原生生态）**：
  - `hutaoapi.realtime`：`WebSocketHub` 2.0（房间在线成员、标签过滤、排除广播）、`EventStream`（SSE 心跳 + `Last-Event-ID` 环形重放）、`StreamPipeline`（PCM16 VAD 与重采样）。
  - `hutaoapi.resilience`：16 分片 Rust `NativeCache`（LRU/TTL/`max_bytes`/Tag 失效/Singleflight + `@app.cached`）、`CircuitBreaker`、`Bulkhead`、`IdempotencyGuard`、`KeysetPage`。
  - `hutaoapi.tasks`：5 段 Rust Cron `Scheduler` + 内存/SQLite WAL 持久化 `TaskQueue`（重试退避/DLQ/租约恢复）。
  - `hutaoapi.auth`：纯 Rust Ed25519 / HS256 `TokenEngine`、`RevocationStore`、Rust 布尔 `PolicyGuard`、`ApiKeyGateway`、`CSRFMiddleware`。
  - `hutaoapi.telemetry` & `hutaoapi.studio`：W3C `traceparent`、无锁 `Histogram`、脱 GIL `OTLPExporter`、离线双语 `/docs`（支持 HTTP/HTTPS 复制 cURL）与 `app.enable_studio(path="/_studio")` 实时观测台。
  - 工程 CLI：`hutaoapi run` / `check` / `doctor` / `gen-ts` / `bench`。

---

## 快速开始

### 安装

```bash
pip install hutaoapi

# 可选：若需要与现有 Pydantic v2 模型联动
pip install "hutaoapi[pydantic]"
```

### 最小可运行服务

```python
from hutaoapi import BaseModel, ConfigDict, Field, HutaoAPI

app = HutaoAPI(
    title="Orders API",
    version="1.0.0",
    max_body_bytes=4 * 1024 * 1024,
    max_upload_bytes=64 * 1024 * 1024,
    sync_concurrency=32,
)

# 公开静态健康探针：纯 Rust 零 GIL 快路径
app.add_json_route("/health", {"status": "ok"})


class CreateOrder(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    sku: str = Field(..., min_length=2, max_length=64)
    qty: int = Field(..., ge=1, le=999)


@app.post("/orders")
async def create_order(body: CreateOrder):
    return {"ok": True, "sku": body.sku, "qty": body.qty}
```

### 运行、自检与生成前端 SDK

```bash
# 开发模式（热重载）
hutaoapi run main:app --host 127.0.0.1 --port 8000 --reload

# 静态路由、中间件与 OpenAPI 3.1 校验
hutaoapi check main:app

# 生产配置健康检查
hutaoapi doctor main:app

# 生成带类型的 TypeScript 客户端 SDK
hutaoapi gen-ts main:app -o client.ts

# 生产启动（HTTPS + HTTP/2 + 多进程 + JSON 日志）
hutaoapi run main:app --host 0.0.0.0 --port 8443 --workers 4 \
  --ssl-certfile cert.pem --ssl-keyfile key.pem --ssl-reload --log-format json
```

---

## 基准实测（`0.25.0` vs FastAPI `0.168.1` + Uvicorn + `uvloop`）

> 测试条件：同机 Linux `x86_64` Docker 隔离环境、Python `3.12.7`、关闭访问日志（`--no-access-log`）。基准测试衡量框架自身吞吐、尾延迟与服务端 CPU 成本，实际业务性能以包含数据库与外部 I/O 的端到端压测为准。

| 基准场景 | HutaoAPI `0.25.0` | FastAPI + `uvloop` | 对比 |
| --- | ---: | ---: | --- |
| WebSocket 逐帧回显 `ws@1` | **11,448.6 msg/s**（P95 0.149 ms） | 10,132.5 msg/s（P95 0.165 ms） | **1.13× 吞吐**，P95 低 9.7% |
| WebSocket 逐帧回显 `ws@8` | **33,022.1 msg/s**（P95 0.352 ms） | 33,487.6 msg/s（P95 0.355 ms） | **0.99× 持平**，P95 略优 |
| WebSocket 逐帧回显 `ws@64` | **40,652.5 msg/s**（P95 1.851 ms，CPU 171.9） | 39,498.6 msg/s（P95 2.148 ms，CPU 187.5） | **1.03× 反超**，P95 低 13.8%，CPU 省 8.3% |
| 64 线程 `http.client` → `/health` | **7,581.5 rps**（CPU 187.5 ms/10k） | 6,475.3 rps（CPU 1,268.7 ms/10k） | **1.17× 吞吐**，省 **6.77× CPU** |
| 64 线程 `hutaoapi.Client` → `/health` | **39,457.3 rps**（CPU 175.0 ms/10k） | 9,851.6 rps（CPU 1,014.1 ms/10k） | **4.01× 吞吐**，省 **5.79× CPU** |
| 64 线程 `hutaoapi.Client` → `/items/{id}` | **42,196.0 rps**（CPU 165.6 ms/10k） | 7,682.9 rps（CPU 1,300.0 ms/10k） | **5.49× 吞吐**，省 **7.85× CPU** |
| 64 连接 WS 房间广播（`WebSocketHub`） | **249,247 投递/s**（CPU 7.8 ms/10k） | — | 较 Python 循环广播省 **2.0× CPU** |

---

## 文档导航

| 文档 | 中文（默认） | English |
| --- | --- | --- |
| 工程操作与 FastAPI 替代规范 | [OPERATIONS_SPEC.md](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/OPERATIONS_SPEC.md) | [docs/en/OPERATIONS_SPEC.md](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/docs/en/OPERATIONS_SPEC.md) |
| 从零到生产完整实战教程 | [TUTORIAL.md](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/TUTORIAL.md) | [docs/en/TUTORIAL.md](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/docs/en/TUTORIAL.md) |
| FastAPI / Starlette 兼容性矩阵 | [COMPATIBILITY_MATRIX.md](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/COMPATIBILITY_MATRIX.md) | [docs/en/COMPATIBILITY_MATRIX.md](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/docs/en/COMPATIBILITY_MATRIX.md) |
| 变更日志 | [CHANGELOG.md](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/CHANGELOG.md) | [docs/en/CHANGELOG.md](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/docs/en/CHANGELOG.md) |
| 贡献指南 | [CONTRIBUTING.md](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/CONTRIBUTING.md) | [docs/en/CONTRIBUTING.md](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/docs/en/CONTRIBUTING.md) |
| 安全策略 | [SECURITY.md](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/SECURITY.md) | [docs/en/SECURITY.md](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/docs/en/SECURITY.md) |

---

## 本地测试

```bash
# 运行框架测试（建议在未安装 fastapi/uvicorn 的纯净环境中执行）
pytest tests/ -q

# 运行包含 Pydantic v2 钩子验证的完整测试
pip install pydantic>=2
pytest tests/test_v0250.py -q
```

---

## License

MIT License — Copyright (c) 2026 张越峰 (Zhang Yuefeng)，详见 [LICENSE](https://github.com/zhangyuefeng-love-hutao/hutaoapi/blob/main/LICENSE)。
