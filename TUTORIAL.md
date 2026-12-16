# HutaoAPI 从零到生产完整实战教程

> **简体中文（默认）** | [English](docs/en/TUTORIAL.md) | [返回首页](README.md)

本教程面向 Python 后端开发者，覆盖从 **零依赖安装**、**替代 FastAPI 迁移**、**核心 Web 与实时通信**、**原生生态组件实战** 到 **Docker 生产部署与压测验收** 的完整闭环。  
所有代码示例均基于 **HutaoAPI `0.25.0`** 真实 API 编写，可直接复制运行。

---

## 第 1 章：安装与第一个生产级接口

### 1.1 安装

```bash
# 1. 创建独立虚拟环境（Python >= 3.10）
python -m venv .venv
# Linux / macOS: source .venv/bin/activate
# Windows PowerShell: .\.venv\Scripts\Activate.ps1

# 2. 零依赖安装 HutaoAPI
pip install hutaoapi

# 3. 验证版本与内置编译特性
python -c "import hutaoapi; print(hutaoapi.__version__, hutaoapi.build_features())"
# 预期输出类似: 0.25.0 ['ws', 'gzip', 'watcher', 'tls', 'http2']
```

### 1.2 编写 `main.py`

```python
from hutaoapi import (
    APIRouter,
    BaseModel,
    ConfigDict,
    Depends,
    Field,
    HTTPException,
    HutaoAPI,
    Query,
    status,
)
from hutaoapi.middleware.cors import CORSMiddleware
from hutaoapi.middleware.gzip import GZipMiddleware
from hutaoapi.middleware.ratelimit import RateLimitMiddleware

app = HutaoAPI(
    title="Demo Store API",
    version="1.0.0",
    max_body_bytes=4 * 1024 * 1024,
    max_upload_bytes=64 * 1024 * 1024,
    sync_concurrency=32,
    metrics_url="/metrics",
    request_id=True,
)

# 1) Rust 边缘中间件
app.add_middleware(CORSMiddleware, allow_origins=["http://localhost:5173"], allow_methods=["*"], allow_headers=["*"])
app.add_middleware(GZipMiddleware, minimum_size=500)
app.add_middleware(RateLimitMiddleware, requests=300, window=60)

# 2) 纯 Rust 零 GIL 探针路由
app.add_json_route("/health", {"status": "ok"})


# 3) 内置零依赖数据模型（无需安装 Pydantic）
class ProductIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: str = Field(..., min_length=2, max_length=64)
    price_cents: int = Field(..., ge=1)


DB: dict[int, dict] = {}
NEXT_ID = 1


def get_actor(x_user: str = "anonymous") -> str:
    return x_user


router = APIRouter(prefix="/api/products", tags=["商品"])


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_product(payload: ProductIn, actor: str = Depends(get_actor)):
    global NEXT_ID
    pid = NEXT_ID
    NEXT_ID += 1
    item = {"id": pid, "name": payload.name, "price_cents": payload.price_cents, "created_by": actor}
    DB[pid] = item
    return item


@router.get("/{product_id}")
async def get_product(product_id: int, verbose: bool = Query(False)):
    item = DB.get(product_id)
    if not item:
        raise HTTPException(404, "Product not found")
    return {"item": item, "verbose": verbose}


app.include_router(router)
```

### 1.3 运行与交互调试

```bash
# 开发热重载启动
hutaoapi run main:app --host 127.0.0.1 --port 8000 --reload
```

访问以下地址：
- 离线双语 Swagger 文档：`http://127.0.0.1:8000/docs`（支持中英切换与一键复制 cURL）
- OpenAPI 3.1 描述：`http://127.0.0.1:8000/openapi.json`
- Prometheus 指标：`http://127.0.0.1:8000/metrics`

---

## 第 2 章：从 FastAPI 平滑迁移实战

### 2.1 四步替换清单

1. **替换依赖**：从 `requirements.txt` 删除 `fastapi`、`uvicorn`、`starlette`、`python-multipart`，改为 `hutaoapi>=0.25.0`。
2. **替换导入**：将 `from fastapi import ...` 改为 `from hutaoapi import ...`（`FastAPI` 别名也可直接使用）。
3. **替换阻塞与上传写法**：
   - `run_in_threadpool(fn, x)` → `await asyncio.to_thread(fn, x)`
   - 大文件上传落盘优先使用 `await file.save_to(dest_path)`：
     ```python
     from pathlib import Path
     from hutaoapi import File, UploadFile

     @app.post("/upload")
     async def upload(file: UploadFile = File(...)):
         dest = Path("uploads") / (file.filename or "blob.bin")
         dest.parent.mkdir(parents=True, exist_ok=True)
         await file.save_to(str(dest))
         return {"saved": str(dest), "size": dest.stat().st_size}
     ```
4. **替换启动命令与测试客户端**：
   - `uvicorn main:app` → `hutaoapi run main:app`
   - `from fastapi.testclient import TestClient` → `from hutaoapi.testclient import TestClient`

### 2.2 保留现有 Pydantic v2 高级模型（零拷贝）

若项目已有复杂的 Pydantic v2 序列化钩子，安装 `pip install "hutaoapi[pydantic]"` 后无需修改模型：

```python
from datetime import datetime
from pydantic import BaseModel, computed_field, field_serializer
from hutaoapi import HutaoAPI

app = HutaoAPI()

class OrderOut(BaseModel):
    id: int
    amount_cents: int
    created_at: datetime

    @field_serializer("created_at")
    def ser_dt(self, v: datetime) -> str:
        return v.strftime("%Y-%m-%dT%H:%M:%SZ")

    @computed_field
    @property
    def amount_yuan(self) -> float:
        return round(self.amount_cents / 100.0, 2)

@app.post("/orders", response_model=OrderOut)
async def echo_order(order: OrderOut):
    return order
```

### 2.3 兼容第三方 FastAPI 扩展

若使用了内部直接 `import fastapi` / `import starlette` 的第三方库，在入口最前面开启惰性兼容桥接：

```python
from hutaoapi import enable_fastapi_compat
enable_fastapi_compat()
```

---

## 第 3 章：HutaoAPI 原生生态核心功能实战

### 3.1 原生 HTTPS + HTTP/2 与证书热重载

```bash
# 生成测试用自签名 X.509 v3 证书（生产请使用 Let's Encrypt 或商业 CA 证书）
hutaoapi run main:app --host 0.0.0.0 --port 8443 \
  --ssl-certfile fullchain.pem \
  --ssl-keyfile privkey.pem \
  --ssl-reload
```

- 自动通过 ALPN 协商 `h2` / `http/1.1`。
- 续期替换 `fullchain.pem` / `privkey.pem` 时自动检测文件变更并热加载，不断开现有连接。

### 3.2 脱 GIL 原生 HTTP 客户端与多节点容错（`Client` / `AsyncClient` / `ServiceClient`）

```python
from hutaoapi import AsyncClient, Client, ServiceClient

# 同步高并发客户端（Rust 连接池，调用期间完全释放 GIL）
with Client(timeout=10.0) as client:
    r = client.get("https://httpbin.org/get", params={"k": "v"})
    print(r.status_code, r.json())

# 异步流式 SSE 消费（例如对接大模型流式接口）
async def read_llm_stream(url: str, token: str):
    async with AsyncClient(headers={"Authorization": f"Bearer {token}"}, timeout=60.0) as client:
        async with client.stream("POST", url, json={"stream": True}) as resp:
            async for event in resp.aiter_sse():
                print(event.event, event.data)

# 微服务多节点自动 Failover + 退避重试 + 熔断
svc = ServiceClient(
    ["https://node1.internal", "https://node2.internal"],
    retries=2,
    backoff_base=0.2,
    failure_threshold=5,
)
```

### 3.3 实时通信：`WebSocketHub` 2.0 与 SSE `EventStream`

```python
from hutaoapi import EventStream, HutaoAPI, Request, WebSocket, WebSocketDisconnect
from hutaoapi.realtime import WebSocketHub

app = HutaoAPI()
hub = WebSocketHub()
stream = EventStream(history_size=128, heartbeat_secs=15.0)


@app.websocket("/ws/{room}")
async def ws_room(ws: WebSocket, room: str, user: str = "guest", role: str = "member"):
    await ws.accept()
    hub.join(room, ws, meta={"user": user}, tags=[role])
    try:
        hub.broadcast_json(room, {"event": "join", "user": user, "online": len(hub.members(room))})
        while True:
            text = await ws.receive_text()
            # 1 次 Rust 成帧广播给房间内其他成员（可按 tag 过滤）
            hub.broadcast_text(room, f"{user}: {text}", exclude=ws)
    except WebSocketDisconnect:
        hub.leave_all(ws)


@app.get("/events")
async def sse_events(request: Request):
    # 自动支持 Last-Event-ID 断线重放与定时保活注释
    return stream.response(request)
```

### 3.4 缓存、熔断、幂等与游标分页（`hutaoapi.resilience`）

```python
from hutaoapi import HutaoAPI, IdempotencyGuard, KeysetPage, NativeCache, Request

app = HutaoAPI()
cache = NativeCache(max_entries=10_000, max_bytes=32 * 1024 * 1024)
idem = IdempotencyGuard(max_entries=50_000, lock_ttl=30.0, result_ttl=300.0)


# 装饰器路由缓存（Rust 16 分片 LRU + Tag 失效 + Singleflight 防击穿）
@app.cached(ttl=30.0, tags=["catalog"], cache=cache)
@app.get("/catalog")
async def list_catalog():
    return {"items": [{"id": 1, "name": "Tea"}]}


@app.post("/catalog/refresh")
async def refresh_catalog():
    removed = cache.invalidate_tag("catalog")
    return {"invalidated": removed}


# 支付/下单幂等防重（重放请求返回相同响应并带 X-Idempotent-Replay: true）
@app.post("/pay")
async def pay(request: Request):
    key = request.headers.get("idempotency-key", "")
    return await idem.execute(key, lambda: {"paid": True})


# 零 OFFSET 游标分页
def paginate_rows(rows: list[dict], limit: int = 20):
    return KeysetPage.build(rows, limit=limit, cursor_key=lambda row: {"id": row["id"]})
```

### 3.5 定时任务与 SQLite WAL 持久化异步队列（`hutaoapi.tasks`）

```python
from contextlib import asynccontextmanager
from hutaoapi import HutaoAPI, Scheduler, TaskQueue

scheduler = Scheduler()
queue = TaskQueue(db_path="./data/tasks.db", concurrency=4, lease_secs=60.0)


@scheduler.cron("*/5 * * * *", max_instances=1, jitter=2.0)
async def cleanup_expired():
    print("running 5-minute Rust Cron cleanup")


@queue.task("send_email")
async def send_email(payload: dict):
    print("sending email to:", payload["to"])
    return {"delivered": True}


@asynccontextmanager
async def lifespan(app: HutaoAPI):
    await scheduler.start()
    await queue.start()
    try:
        yield
    finally:
        await queue.stop()
        await scheduler.stop()


app = HutaoAPI(lifespan=lifespan)


@app.post("/notify")
async def notify(email: str):
    task_id = queue.enqueue("send_email", {"to": email}, max_retries=3)
    return {"task_id": task_id}
```

### 3.6 零依赖 Ed25519 JWT、RBAC 策略与 API Key 计费网关（`hutaoapi.auth`）

```python
from hutaoapi import ApiKeyGateway, Depends, HutaoAPI, PolicyGuard, TokenEngine

app = HutaoAPI()

# 纯 Rust Ed25519 密钥对（生产请从安全环境变量/密钥管理加载固定私钥）
sk, pk = TokenEngine.generate_ed25519_keypair()
tokens = TokenEngine(algorithm="EdDSA", private_key=sk, public_key=pk)

# 编译期 Rust 布尔策略引擎（支持 & | ! 括号表达式）
require_admin_read = PolicyGuard("role:admin & scope:users:read", tokens)

# 分片 Rust QPS + 窗口配额 API Key 网关
gateway = ApiKeyGateway()
gateway.register_key("demo-key-123", owner="acme", qps_limit=50, quota_limit=10_000, window_secs=86400)


@app.post("/login")
async def login():
    jwt_token = tokens.issue("user_42", roles=["admin"], scopes=["users:read"], expires_in=3600)
    return {"access_token": jwt_token, "token_type": "bearer"}


@app.get("/admin/users")
async def admin_users(claims: dict = Depends(require_admin_read)):
    return {"operator": claims["sub"], "roles": claims["roles"]}


@app.get("/v1/infer")
async def infer(info: dict = Depends(gateway.dependency(cost=1))):
    return {"owner": info["owner"], "remaining": info["remaining"]}
```

### 3.7 离线观测台（Hutao Studio）、W3C 链路追踪与工程 CLI

```python
from hutaoapi import HutaoAPI, TelemetryMiddleware

app = HutaoAPI(metrics_url="/metrics", request_id=True)
app.add_middleware(TelemetryMiddleware)

# 仅建议在开发或受控内网开启观测台（实时指标 + WS 调试 + SSE 监听）
app.enable_studio(path="/_studio")
```

实用工程 CLI 命令：

```bash
# 1. 路由与 OpenAPI 静态自检
hutaoapi check main:app

# 2. 性能与生产配置体检
hutaoapi doctor main:app

# 3. 根据 OpenAPI 生成 TypeScript 客户端 SDK
hutaoapi gen-ts main:app -o frontend/src/api/client.ts

# 4. 本地脱 GIL 压测
hutaoapi bench main:app --path /health --concurrency 32 --requests 5000
```

---

## 第 4 章：自动化测试与 Docker 生产部署

### 4.1 编写隔离单元测试

```python
from hutaoapi.testclient import TestClient
from main import app

def test_create_and_get_product():
    with TestClient(app) as client:
        assert client.get("/health").json() == {"status": "ok"}
        r = client.post("/api/products", json={"name": "Green Tea", "price_cents": 1990})
        assert r.status_code == 201
        pid = r.json()["id"]
        r2 = client.get(f"/api/products/{pid}")
        assert r2.status_code == 200
        assert r2.json()["item"]["name"] == "Green Tea"
```

### 4.2 最小化低内存生产 Dockerfile

```dockerfile
FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    MALLOC_ARENA_MAX=2

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
EXPOSE 8000

CMD ["hutaoapi", "run", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "4", "--log-format", "json", "--proxy-headers"]
```

上线前执行最终验收三步：
1. `hutaoapi check app.main:app` 与 `hutaoapi doctor app.main:app` 全部通过；
2. 确认容器内无 `fastapi`/`uvicorn` 残留，且 `pytest` 全绿；
3. 校验公网 `/health` 返回 `200`、鉴权接口未登录返回 `401`、私有资源目录无未授权暴露。
