# FastAPI / Starlette / Pydantic v2 兼容性与能力边界矩阵

> **简体中文（默认）** | [English](docs/en/COMPATIBILITY_MATRIX.md) | [返回首页](README.md)

本文档严格区分 **原生零依赖支持**、**按需兼容层支持** 与 **明确差异/不适用范围**，帮助工程团队在用 HutaoAPI 替代 FastAPI 前做出准确评估。

---

## 1. 核心接口与路由契约

| 能力项 | 支持级别 | 说明与注意事项 |
| --- | --- | --- |
| `HutaoAPI` / `FastAPI`、`APIRouter`、`include_router` | 原生完全支持 | 支持路由前缀、tags、空路径 `@router.get("")`、段内前后缀参数（如 `/{id}.wav`） |
| `Query` / `Path` / `Header` / `Cookie` / `Body` / `Form` / `File` | 原生完全支持 | 支持标量自动转换、默认值、约束校验与 OpenAPI 3.1 自动生成 |
| `Depends` / `Security` / 生成器 `yield` 依赖 / 请求级缓存 | 原生完全支持 | 同步依赖与同步路由自动复用工作线程减少调度抖动 |
| `HTTPException` / 自定义异常处理器 | 原生完全支持 | **注意**：必须抛出 `hutaoapi.HTTPException`，不要混用外部包的同名类 |
| `JSONResponse` / `ORJSONResponse` / `HTMLResponse` / `PlainTextResponse` / `RedirectResponse` / `StreamingResponse` / `FileResponse` / `EventSourceResponse` | 原生完全支持 | 响应头为大小写不敏感映射，提供 `.body` 与 `.body_iterator` 兼容属性 |
| `UploadFile` / `FormData` | 原生完全支持 | 推荐大文件使用 `await file.save_to(path)` 走 O(1) 硬链接落盘 |
| `BackgroundTasks` / `lifespan` / `on_event("startup"/"shutdown")` | 原生完全支持 | 测试涉及生命周期时请使用 `with TestClient(app) as client:` |
| `WebSocket` / `WebSocketDisconnect` | 原生完全支持 | Unix 平台自动启用零跳 `DirectSocket` + `NativeWaiter`/`DoneAwaitable` |
| `CORSMiddleware` / `GZipMiddleware` / `TrustedHostMiddleware` / `SessionMiddleware` / `BaseHTTPMiddleware` | 原生完全支持 | 其中 CORS / GZip / RateLimit 热路径由 Rust 执行 |
| `StaticFiles` / `Mount` | 原生完全支持 | Rust 侧内置路径穿越防护与 UTF-8 路径解析 |
| `TestClient` | 原生完全支持 | 导入路径为 `from hutaoapi.testclient import TestClient` |
| `/docs` 与 `/openapi.json` | 原生完全支持 | 离线双语 Swagger UI（零外网 CDN），内置 HTTP/HTTPS 通用复制 cURL |

---

## 2. 数据模型与序列化（内置模型 vs Pydantic v2）

| 能力项 | 支持级别 | 说明 |
| --- | --- | --- |
| 内置 `hutaoapi.BaseModel` / `ConfigDict` / `Field` / `TypeAdapter` / `Generic[T]` / `BaseSettings` | 原生零依赖支持 | 支持 `@field_validator`、`@model_validator`、`extra="forbid"`、`str_strip_whitespace`、嵌套泛型 |
| 安装 `pydantic>=2` 后的基础模型入参校验与响应序列化 | 原生透明支持 | 无需改写已有 Pydantic v2 模型定义 |
| Pydantic v2 高级钩子（`@field_serializer`、`@model_serializer`、`@computed_field`） | 原生零拷贝支持（需安装 `pydantic>=2`） | 响应热路径直通 `__pydantic_serializer__.to_json()`，不丢失自定义输出格式 |
| Pydantic v1（`pydantic<2`） | **不支持** | 仅支持内置零依赖模型或 Pydantic v2 |

---

## 3. Starlette 数据结构与第三方扩展垫片

| 能力项 | 支持级别 | 说明 |
| --- | --- | --- |
| `Request.url`（`URL`）、`Request.query_params`（`QueryParams`）、`Request.headers.mutablecopy()`（`MutableHeaders`） | 原生支持 | 补齐常见 Starlette 不可变/可变数据结构方法（如 `include_query_params`） |
| `app.router`、`APIRoute.dependant` | 原生支持 | 满足常见路由反射与依赖分析插件读取 |
| 第三方包内部写死 `import fastapi` / `import starlette` | 需启用 `enable_fastapi_compat()` | 通过 `sys.meta_path` 按需映射常见子模块；默认关闭，零额外开销 |
| `starlette.concurrency.run_in_threadpool` | **不推荐 / 请替换** | 统一改用 Python 标准库 `await asyncio.to_thread(fn, ...)` |
| 深度修改 Starlette 私有内部属性或底层 ASGI 协议栈的插件 | **需逐项实测验证** | HutaoAPI 并非基于 Starlette 源码二次封装，私有实现细节不保证 100% 等价 |

---

## 4. 明确差异与选型建议

1. **默认安全限制更严格**：HutaoAPI 默认限制 `max_body_bytes = 1 MiB`、`max_upload_bytes = 64 MiB`，防止未设限服务被大包打爆内存；大载荷接口必须显式声明上限。
2. **启动器一体化**：不再使用 `uvicorn main:app`，统一使用 `hutaoapi run main:app`（同时自带 TLS、HTTP/2、多进程与热重载）。
3. **不绑定 FastAPI 的专属能力**：`hutaoapi.realtime`、`resilience`、`tasks`、`auth`、`telemetry`、`studio` 与 `Client`/`ServiceClient` 为 HutaoAPI 原生生态能力，设计目标是以零额外依赖替代常见的 `httpx` + `cachetools` + `apscheduler` + `pyjwt` 组合，不强行模仿 FastAPI 风格。
