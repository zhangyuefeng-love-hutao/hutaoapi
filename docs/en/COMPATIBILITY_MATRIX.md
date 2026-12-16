# FastAPI / Starlette / Pydantic v2 Compatibility Matrix

> [简体中文（默认）](../../COMPATIBILITY_MATRIX.md) | **English** | [Home](README.md)

| Capability | Support Level | Notes |
| --- | --- | --- |
| `HutaoAPI` / `FastAPI`, `APIRouter`, `include_router` | Native (Zero-Dep) | Supports prefixes, tags, empty `@router.get("")`, and affix path params (`/{id}.wav`) |
| `Query`, `Path`, `Header`, `Cookie`, `Body`, `Form`, `File`, `UploadFile` | Native (Zero-Dep) | Use `await file.save_to(path)` for O(1) hard-link persistence of large uploads |
| `Depends`, `Security`, `yield` dependencies, request caching | Native (Zero-Dep) | Sync dependencies reuse the route worker thread to minimize scheduling overhead |
| `HTTPException` & custom exception handlers | Native (Zero-Dep) | Always raise `hutaoapi.HTTPException` |
| `JSONResponse`, `ORJSONResponse`, `StreamingResponse`, `FileResponse`, `EventSourceResponse` | Native (Zero-Dep) | Case-insensitive headers, `.body` and `.body_iterator` compatible |
| `BackgroundTasks`, `lifespan`, `on_event`, `TestClient` | Native (Zero-Dep) | Wrap lifespan tests in `with TestClient(app) as client:` |
| `WebSocket`, `WebSocketDisconnect` | Native (Zero-Dep) | Zero-hop Unix `DirectSocket` + `NativeWaiter` / `DoneAwaitable` |
| `CORSMiddleware`, `GZipMiddleware`, `RateLimitMiddleware`, `SessionMiddleware`, `TrustedHostMiddleware`, `StaticFiles` | Native (Zero-Dep) | CORS, GZip, RateLimit, and safe StaticFiles run in Rust |
| Built-in `BaseModel`, `BaseSettings`, `ConfigDict`, `Field`, `TypeAdapter`, `Generic[T]` | Native (Zero-Dep) | Supports `@field_validator` & `@model_validator` |
| Pydantic v2 (`@field_serializer`, `@model_serializer`, `@computed_field`) | Native Zero-Copy (requires `pydantic>=2`) | Direct `__pydantic_serializer__.to_json()` path |
| Pydantic v1 (`pydantic<2`) | **Not Supported** | Use built-in models or Pydantic v2 |
| `Request.url` (`URL`), `QueryParams`, `MutableHeaders`, `app.router`, `APIRoute.dependant` | Native | Matches common Starlette/FastAPI inspection contracts |
| Third-party packages executing `import fastapi` / `import starlette` | Opt-in via `enable_fastapi_compat()` | Disabled by default (zero overhead when unused) |
| `starlette.concurrency.run_in_threadpool` | **Deprecated / Replace** | Use standard library `await asyncio.to_thread(...)` |
| Plugins mutating private Starlette internals | **Verify Case-by-Case** | HutaoAPI is not a wrapper over Starlette source code |
