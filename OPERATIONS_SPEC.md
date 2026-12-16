# HutaoAPI 工程操作与 FastAPI 替代规范

> **简体中文（默认）** | [English](docs/en/OPERATIONS_SPEC.md) | [返回首页](README.md)

> 适用版本：**HutaoAPI `0.25.0+`**  
> 适用对象：希望使用 HutaoAPI 独立替代 `FastAPI + Uvicorn + Starlette + python-multipart` 栈的开发团队与个人项目。  
> 本文档定义 **必须遵守（MUST）**、**强烈推荐（SHOULD）** 与 **禁止事项（MUST NOT）**，可直接作为项目级编码与运维规范引入团队仓库。

---

## 一、环境与依赖管理规范

1. **[MUST] 清理冲突运行时依赖**：使用 HutaoAPI 替代 FastAPI 栈时，必须从 `requirements.txt` / `pyproject.toml` 移除 `fastapi`、`uvicorn`、`starlette` 与 `python-multipart`，防止出现同名符号混用或隐式回退。
2. **[MUST] 统一导入命名空间**：所有路由、依赖、响应、中间件、静态文件与测试客户端统一从 `hutaoapi` 及其子路径导入：
   - 核心应用与参数：`from hutaoapi import HutaoAPI, APIRouter, Depends, Security, Query, Path, Body, Form, File, Header, Cookie, UploadFile, HTTPException, status`
   - 响应与中间件：`hutaoapi.responses`、`hutaoapi.security`、`hutaoapi.middleware.cors`、`hutaoapi.middleware.gzip`、`hutaoapi.middleware.ratelimit`、`hutaoapi.middleware.session`、`hutaoapi.middleware.trustedhost`、`hutaoapi.staticfiles`
   - 测试客户端：`from hutaoapi.testclient import TestClient`
3. **[SHOULD] 理性选择数据模型**：
   - 新建零依赖服务优先使用内置 `from hutaoapi import BaseModel, ConfigDict, Field, TypeAdapter, field_validator, model_validator`。
   - 已有重度 Pydantic v2 业务模型可直接保留（安装 `hutaoapi[pydantic]`），HutaoAPI 自动走零拷贝 `__pydantic_serializer__.to_json()` 路径。
4. **[MAY] 兼容第三方 FastAPI 扩展**：仅当依赖包内部硬编码 `import fastapi` 或 `import starlette` 时，在入口最顶部调用 `from hutaoapi import enable_fastapi_compat; enable_fastapi_compat()`，并在迁移完成后用完整测试回归验证。

---

## 二、FastAPI 替代逐项映射与硬性红线

### 2.1 必须替换的写法对照

| 原 FastAPI / Starlette 写法 | HutaoAPI 规范写法 | 原因 |
| --- | --- | --- |
| `uvicorn app.main:app --host 0.0.0.0 --port 8000` | `hutaoapi run app.main:app --host 0.0.0.0 --port 8000` | 使用 Rust 原生 Tokio + Hyper 运行时 |
| `from fastapi import FastAPI, HTTPException` | `from hutaoapi import HutaoAPI, HTTPException` | 混用外部 `HTTPException` 会退化为 `500` |
| `from starlette.concurrency import run_in_threadpool` | `await asyncio.to_thread(fn, ...)` | 零第三方依赖，使用 Python 标准库 |
| `data = await upload_file.read()` 后写盘 | `await upload_file.save_to(target_path)` | 避免大文件整体进入 Python 堆，同分区 O(1) 硬链接 |
| 公开固定 JSON（如 `/health`）走普通路由 | `app.add_json_route("/health", {"status": "ok"})` | 直走纯 Rust 零 GIL 响应快路径 |
| 直接信任 `X-Forwarded-For` | 入口显式开启 `proxy_headers=True` 并限定 `--forwarded-allow-ips` | 防止公网客户端伪造来源 IP 绕过限流 |

### 2.2 入口上限与资源治理红线

1. **[MUST] 显式声明入口资源上限**：`HutaoAPI(...)` 默认值偏保守（`max_body_bytes = 1 MiB`、`max_upload_bytes = 64 MiB`）。任何上线服务都必须在构造时显式声明业务匹配值：
   ```python
   app = HutaoAPI(
       title="Service API",
       version="1.0.0",
       max_body_bytes=16 * 1024 * 1024,      # 按业务最大 JSON 载荷设置
       max_upload_bytes=256 * 1024 * 1024,   # 按业务最大文件上传设置
       sync_concurrency=32,                  # 与同步数据库连接池规模匹配
       proxy_headers=True,                   # 仅在受控反代之后开启
       metrics_url="/metrics",               # 无锁 Rust Prometheus 指标
       request_id=True,                      # 自动注入 X-Request-ID
   )
   ```
2. **[MUST] SQLite / 有限连接池服务严格匹配 `sync_concurrency`**：若后端使用 SQLite 或小型连接池（如 16 连接），不要将 `sync_concurrency` 设得远超连接池容量，避免线程空转争锁。
3. **[MUST] 禁止在 `async def` 路由中执行同步阻塞 I/O**：同步数据库、同步磁盘加解密、同步第三方 SDK 调用必须置于 `def` 路由或经 `await asyncio.to_thread(...)` 调度。
4. **[MUST] 所有内存缓存必须设置硬上限**：使用 `NativeCache(max_entries=..., max_bytes=...)` 或 `RevocationStore(max_entries=...)` 时必须配置有界容量，严禁无界全局 `dict` 缓存导致 RSS 持续增长。
5. **[MUST NOT] 禁止裸露私有上传目录**：若使用 `StaticFiles` 或文件路由提供 `/uploads` 访问，必须在其外层挂载鉴权中间件校验登录态与资源归属权，防止未授权下载他人文件。

---

## 三、开发、模块化与接口设计规范

1. **[SHOULD] 模块化路由拆分**：单路由文件建议控制在 300–500 行以内，按业务域使用 `APIRouter(prefix=..., tags=...)` 拆分并通过 `app.include_router(...)` 挂载。
2. **[MUST] 区分读接口与写接口并发策略**：
   - 高频幂等读接口可配合 `@app.cached(ttl=30, tags=["catalog"])`（Rust 16 分片 LRU + Singleflight 防击穿）。
   - 支付、下单等防重接口必须使用 `IdempotencyGuard` + 请求头 `Idempotency-Key`。
   - 列表分页优先使用 `KeysetPage` 游标分页，避免深分页 `OFFSET` 全表扫描。
3. **[MUST] 外部 HTTP 调用释放 GIL**：在服务内部请求外部 API 或微服务时，优先使用 `hutaoapi.Client` / `AsyncClient` / `ServiceClient`（纯 Rust 脱 GIL 连接池 + 自动熔断/故障切换），并始终保持默认 TLS 证书校验（禁止生产传 `verify=False`）。
4. **[SHOULD] 实时与后台任务统一治理**：
   - 多人广播使用 `WebSocketHub`（Rust 一次成帧 N 路扇出），避免在 Python 中 `for ws in conns: await ws.send_text(...)`。
   - AI 流式输出与事件推送使用 `EventStream`（自带心跳保活与 `Last-Event-ID` 断线重放）。
   - 单机定时任务与异步持久化任务优先使用 `Scheduler` + SQLite WAL `TaskQueue`，并在 `lifespan` 中配对执行 `start()` 与 `stop()`。

---

## 四、测试与 CI 验收规范

1. **[MUST] 无 FastAPI 隔离环境门禁**：CI 流水线必须包含一个 **未安装 `fastapi` / `uvicorn` / `starlette`** 的纯净虚拟环境测试阶段，确保项目已彻底脱离旧栈依赖：
   ```python
   import importlib.util
   assert importlib.util.find_spec("fastapi") is None
   assert importlib.util.find_spec("uvicorn") is None
   ```
2. **[MUST] 生命周期测试使用上下文管理器**：凡涉及 `lifespan`、`@app.on_event("startup")`、`Scheduler` 或 `TaskQueue` 的测试，必须使用 `with TestClient(app) as client:`。
3. **[MUST] 上线前执行静态自检与体检**：
   ```bash
   hutaoapi check app.main:app
   hutaoapi doctor app.main:app
   ```
   确认路由零冲突、OpenAPI 3.1 合法、无明显阻塞与安全配置缺陷。

---

## 五、生产部署与运维规范

1. **进程与内存治理（Linux Docker 推荐环境变量）**：
   - 设置 `MALLOC_ARENA_MAX=2`、`PYTHONDONTWRITEBYTECODE=1` 以显著降低 glibc 多线程内存碎片。
   - 多核机器使用 `--workers N`（POSIX 自动启用内核级 `SO_REUSEPORT` 负载均衡，支持 `SIGTERM` 优雅停机）。
   - 反向代理部署场景下保留 `--proxy-headers --forwarded-allow-ips "127.0.0.1,172.16.0.0/12"`（按实际反代网段收敛）。
2. **原生 HTTPS + HTTP/2 生产直出（可选）**：
   - 若直接由 HutaoAPI 终结公网 TLS，启用 `--ssl-certfile fullchain.pem --ssl-keyfile privkey.pem --ssl-reload`，证书续期替换文件后自动热加载，无需重启中断长连接。
3. **日志与可观测性**：
   - 生产启用 `--log-format json` 接入结构化日志采集。
   - 结合 `TelemetryMiddleware`（W3C `traceparent` + 无锁 `Histogram`）与 `/metrics` 对接 Prometheus / Grafana / OTLP 后端。
   - **安全注意**：`app.enable_studio(path="/_studio")` 实时观测台默认面向开发/内网调试，**生产环境禁止匿名暴露至公网**（必须加鉴权中间件或仅绑定内网端口）。
