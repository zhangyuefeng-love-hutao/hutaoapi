# HutaoAPI Engineering Operations & FastAPI Replacement Specification

> [简体中文（默认）](../../OPERATIONS_SPEC.md) | **English** | [Home](README.md)

Applies to **HutaoAPI `0.25.0+`**. Defines **MUST**, **SHOULD**, and **MUST NOT** engineering rules for teams replacing the `FastAPI + Uvicorn + Starlette + python-multipart` stack with HutaoAPI.

---

## 1. Dependencies & Imports

1. **[MUST] Remove conflicting runtime packages**: Remove `fastapi`, `uvicorn`, `starlette`, and `python-multipart` from `requirements.txt` / `pyproject.toml` to prevent mixed exception types or accidental fallback imports.
2. **[MUST] Import uniformly from `hutaoapi`**: Use `hutaoapi`, `hutaoapi.responses`, `hutaoapi.security`, `hutaoapi.middleware.*`, `hutaoapi.staticfiles`, and `hutaoapi.testclient`.
3. **[SHOULD] Choose models intentionally**: Use built-in `hutaoapi.BaseModel`/`TypeAdapter` for zero-dependency services; install `hutaoapi[pydantic]` when retaining existing Pydantic v2 models (zero-copy `__pydantic_serializer__.to_json()` path).
4. **[MAY] Opt-in compatibility shim**: Call `enable_fastapi_compat()` at process startup only if third-party extensions hardcode `import fastapi` or `import starlette`.

---

## 2. Mandatory Migration Mapping & Resource Limits

| Legacy FastAPI / Starlette Pattern | HutaoAPI Standard | Reason |
| --- | --- | --- |
| `uvicorn app.main:app --host 0.0.0.0 --port 8000` | `hutaoapi run app.main:app --host 0.0.0.0 --port 8000` | Native Tokio + Hyper Rust server |
| `from fastapi import FastAPI, HTTPException` | `from hutaoapi import HutaoAPI, HTTPException` | External `HTTPException` degrades to `500` |
| `starlette.concurrency.run_in_threadpool` | `await asyncio.to_thread(fn, ...)` | Standard library, zero extra dependency |
| `await upload_file.read()` then write to disk | `await upload_file.save_to(target_path)` | Prevents large heap spikes; O(1) hard-link on same FS |
| Regular route for fixed public JSON (`/health`) | `app.add_json_route("/health", {"status": "ok"})` | Pure-Rust zero-GIL fast path |
| Blindly trusting `X-Forwarded-For` | `proxy_headers=True` + explicit `--forwarded-allow-ips` | Prevents client IP spoofing |

### Hard Resource Governance Rules

1. **[MUST] Declare explicit limits**: Defaults are intentionally conservative (`max_body_bytes = 1 MiB`, `max_upload_bytes = 64 MiB`). Explicitly configure `max_body_bytes`, `max_upload_bytes`, and `sync_concurrency` (aligned with DB pool size) on `HutaoAPI(...)`.
2. **[MUST] Never block the event loop**: Move blocking I/O or CPU work inside `async def` routes to `def` routes or `await asyncio.to_thread(...)`.
3. **[MUST] Bound all in-memory caches**: Always specify `max_entries` / `max_bytes` on `NativeCache` and `RevocationStore`.
4. **[MUST NOT] Expose private upload directories anonymously**: Always guard `/uploads` routes or static mounts with an authentication and ownership middleware.

---

## 3. Testing, CI Gates & Production Operations

1. **[MUST] Clean-environment CI gate**: Run tests in a virtual environment where `fastapi` and `uvicorn` are **not** installed (`assert importlib.util.find_spec("fastapi") is None`).
2. **[MUST] Use context-managed `TestClient`**: Use `with TestClient(app) as client:` whenever `lifespan`, `on_event`, `Scheduler`, or `TaskQueue` is involved.
3. **[MUST] Run pre-release CLI checks**: Run `hutaoapi check app.main:app` and `hutaoapi doctor app.main:app` before deployment.
4. **[SHOULD] Production Linux container tuning**: Set `MALLOC_ARENA_MAX=2` and `PYTHONDONTWRITEBYTECODE=1`, run `--workers N` (POSIX `SO_REUSEPORT` + graceful `SIGTERM`), enable `--log-format json`, and use `--ssl-certfile`/`--ssl-keyfile`/`--ssl-reload` when terminating TLS directly.
5. **[MUST NOT] Expose Studio anonymously to the public internet**: `app.enable_studio(path="/_studio")` is for development or authenticated internal admin networks only.
