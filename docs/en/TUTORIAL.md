# HutaoAPI Zero-to-Production Tutorial

> [简体中文（默认）](../../TUTORIAL.md) | **English** | [Home](README.md)

A practical guide covering installation, FastAPI replacement, native TLS/HTTP2, off-GIL clients, realtime WebSocket/SSE, resilience primitives, tasks, Ed25519 auth, CLI tools, testing, and Docker deployment using **HutaoAPI `0.25.1`**.

---

## 1. Installation & First Service

```bash
python -m venv .venv
pip install hutaoapi
python -c "import hutaoapi; print(hutaoapi.__version__, hutaoapi.build_features())"
```

```python
from hutaoapi import APIRouter, BaseModel, ConfigDict, Depends, Field, HTTPException, HutaoAPI, Query, status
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
app.add_middleware(CORSMiddleware, allow_origins=["http://localhost:5173"], allow_methods=["*"], allow_headers=["*"])
app.add_middleware(GZipMiddleware, minimum_size=500)
app.add_middleware(RateLimitMiddleware, requests=300, window=60)
app.add_json_route("/health", {"status": "ok"})


class ProductIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: str = Field(..., min_length=2, max_length=64)
    price_cents: int = Field(..., ge=1)


DB: dict[int, dict] = {}
router = APIRouter(prefix="/api/products", tags=["Products"])


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_product(payload: ProductIn):
    pid = len(DB) + 1
    DB[pid] = {"id": pid, "name": payload.name, "price_cents": payload.price_cents}
    return DB[pid]


@router.get("/{product_id}")
async def get_product(product_id: int, verbose: bool = Query(False)):
    if product_id not in DB:
        raise HTTPException(404, "Product not found")
    return {"item": DB[product_id], "verbose": verbose}


app.include_router(router)
```

```bash
hutaoapi run main:app --host 127.0.0.1 --port 8000 --reload
```

Open `http://127.0.0.1:8000/docs` for the offline bilingual interactive docs (Chinese default, one-click switch to English, HTTP/HTTPS Copy cURL).

---

## 2. Replacing FastAPI & Keeping Pydantic v2 Hooks

- Replace `fastapi`/`uvicorn`/`starlette`/`python-multipart` with `hutaoapi`.
- Replace `uvicorn main:app` with `hutaoapi run main:app`.
- Persist large uploads with `await file.save_to(dest_path)`.
- If your project uses Pydantic v2 `@field_serializer` / `@model_serializer` / `@computed_field`, install `pip install "hutaoapi[pydantic]"` — HutaoAPI routes directly through `__pydantic_serializer__.to_json()`.
- If third-party libraries execute `import fastapi` or `import starlette`, call `from hutaoapi import enable_fastapi_compat; enable_fastapi_compat()`.

---

## 3. Native Ecosystem Essentials

### Native HTTPS + HTTP/2 with Hot-Reload
```bash
hutaoapi run main:app --host 0.0.0.0 --port 8443 \
  --ssl-certfile fullchain.pem --ssl-keyfile privkey.pem --ssl-reload
```

### Off-GIL Client & Resilient `ServiceClient`
```python
from hutaoapi import AsyncClient, Client, ServiceClient

with Client(timeout=10.0) as client:
    print(client.get("https://httpbin.org/get").json())

svc = ServiceClient(
    ["https://node1.internal", "https://node2.internal"],
    retries=2,
    backoff_base=0.2,
    failure_threshold=5,
)
```

### Realtime `WebSocketHub` 2.0 & SSE `EventStream`
```python
from hutaoapi import EventStream, HutaoAPI, Request, WebSocket, WebSocketDisconnect
from hutaoapi.realtime import WebSocketHub

app = HutaoAPI()
hub = WebSocketHub()
stream = EventStream(history_size=128, heartbeat_secs=15.0)


@app.websocket("/ws/{room}")
async def ws_room(ws: WebSocket, room: str, user: str = "guest"):
    await ws.accept()
    hub.join(room, ws, meta={"user": user}, tags=["member"])
    try:
        while True:
            msg = await ws.receive_text()
            hub.broadcast_text(room, f"{user}: {msg}", exclude=ws)
    except WebSocketDisconnect:
        hub.leave_all(ws)


@app.get("/events")
async def sse_events(request: Request):
    return stream.response(request)
```

### Cache, Idempotency, Cron, TaskQueue & Ed25519 Auth
```python
from hutaoapi import (
    ApiKeyGateway, Depends, HutaoAPI, IdempotencyGuard, NativeCache,
    PolicyGuard, Request, Scheduler, TaskQueue, TelemetryMiddleware, TokenEngine,
)

app = HutaoAPI(metrics_url="/metrics", request_id=True)
app.add_middleware(TelemetryMiddleware)
app.enable_studio(path="/_studio")

cache = NativeCache(max_entries=10_000, max_bytes=32 * 1024 * 1024)
idem = IdempotencyGuard(max_entries=50_000, lock_ttl=30.0, result_ttl=300.0)
scheduler = Scheduler()
queue = TaskQueue(db_path="./data/tasks.db", concurrency=4)

sk, pk = TokenEngine.generate_ed25519_keypair()
tokens = TokenEngine(algorithm="EdDSA", private_key=sk, public_key=pk)
require_admin = PolicyGuard("role:admin & scope:users:read", tokens)
gateway = ApiKeyGateway()
gateway.register_key("demo-key", owner="acme", qps_limit=50, quota_limit=10_000, window_secs=86400)


@app.cached(ttl=30.0, tags=["catalog"], cache=cache)
@app.get("/catalog")
async def catalog():
    return {"items": [{"id": 1, "name": "Tea"}]}


@app.post("/pay")
async def pay(request: Request):
    return await idem.execute(request.headers.get("idempotency-key", ""), lambda: {"paid": True})


@app.get("/admin/users")
async def admin_users(claims: dict = Depends(require_admin)):
    return {"sub": claims["sub"]}
```

---

## 4. Testing, CLI & Docker Production

```bash
hutaoapi check main:app
hutaoapi doctor main:app
hutaoapi gen-ts main:app -o client.ts
hutaoapi bench main:app --path /health --concurrency 32 --requests 5000
```

```dockerfile
FROM python:3.12-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 MALLOC_ARENA_MAX=2
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
EXPOSE 8000
CMD ["hutaoapi", "run", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "4", "--log-format", "json", "--proxy-headers"]
```
