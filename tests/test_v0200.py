"""Tests for HutaoAPI 0.20.0: native route plans, Rust plugins, tiered DI, and adaptive scheduling."""

import asyncio
import base64
import hashlib
import hmac
import http.client
import json
import threading
import time
import unittest

from hutaoapi import (
    ConfigDict,
    Depends,
    Field,
    HTTPException,
    HTTPFilter,
    HeaderRulesMiddleware,
    HutaoAPI,
    Model,
    NativeAuthMiddleware,
    PathGuardMiddleware,
    Request,
    ResponseCacheMiddleware,
    RouteRateLimitMiddleware,
    TestClient,
    WebSocket,
    WebSocketDisconnect,
    field_validator,
)


def _make_hs256_jwt(payload: dict, secret: bytes) -> str:
    hdr = base64.urlsafe_b64encode(json.dumps({"alg": "HS256", "typ": "JWT"}).encode()).rstrip(b"=").decode()
    pay = base64.urlsafe_b64encode(json.dumps(payload).encode()).rstrip(b"=").decode()
    signing = f"{hdr}.{pay}".encode()
    sig = base64.urlsafe_b64encode(hmac.new(secret, signing, hashlib.sha256).digest()).rstrip(b"=").decode()
    return f"{hdr}.{pay}.{sig}"


def _http_call(port: int, method: str, path: str, body: bytes | None = None, headers: dict | None = None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        hdrs = dict(headers or {})
        if body is not None and "Content-Type" not in hdrs:
            hdrs["Content-Type"] = "application/json"
        conn.request(method, path, body=body, headers=hdrs)
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, dict(resp.getheaders()), raw
    finally:
        conn.close()


class ItemCreate(Model):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: str = Field(..., min_length=2, max_length=32)
    qty: int = Field(1, ge=1, le=100)
    price: float = Field(..., gt=0)
    active: bool = True
    note: str | None = None


class ValidatedItem(Model):
    code: str

    @field_validator("code")
    @classmethod
    def upper_code(cls, v: str) -> str:
        return v.upper()


class V0200Tests(unittest.TestCase):
    def test_template_plan_and_validation_fallback(self):
        app = HutaoAPI()

        @app.get("/items/{item_id}")
        async def get_item(item_id: int, limit: int = 10, tag: str = "all", ok: bool = True):
            return {"item_id": item_id, "limit": limit, "tag": tag, "ok": ok}

        async def scenario():
            async with app.listen("127.0.0.1", 0) as port:
                status, _, raw = await asyncio.to_thread(_http_call, port, "GET", "/items/42?limit=25&tag=blue&ok=false")
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(raw), {"item_id": 42, "limit": 25, "tag": "blue", "ok": False})

                # Default values
                status, _, raw = await asyncio.to_thread(_http_call, port, "GET", "/items/7")
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(raw), {"item_id": 7, "limit": 10, "tag": "all", "ok": True})

                # Percent-encoded query falls back cleanly to Python decoder
                status, _, raw = await asyncio.to_thread(_http_call, port, "GET", "/items/9?tag=a%20b")
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(raw)["tag"], "a b")

                # Invalid int falls back cleanly to Python 422
                status, _, raw = await asyncio.to_thread(_http_call, port, "GET", "/items/notanint")
                self.assertEqual(status, 422)

                # Invalid query bool falls back to 422
                status, _, raw = await asyncio.to_thread(_http_call, port, "GET", "/items/1?ok=maybe")
                self.assertEqual(status, 422)

        asyncio.run(scenario())

    def test_off_gil_body_schema_and_custom_validator_parity(self):
        app = HutaoAPI()
        called = {"count": 0}

        @app.post("/items")
        async def create_item(item: ItemCreate):
            called["count"] += 1
            return {"name": item.name, "qty": item.qty, "price": item.price, "active": item.active, "note": item.note}

        @app.post("/custom")
        async def create_custom(item: ValidatedItem):
            return {"code": item.code}

        async def scenario():
            async with app.listen("127.0.0.1", 0) as port:
                # Valid payload with whitespace stripping and defaults
                status, _, raw = await asyncio.to_thread(
                    _http_call, port, "POST", "/items",
                    json.dumps({"name": "  apple  ", "price": 9.5}).encode(),
                )
                self.assertEqual(status, 200)
                self.assertEqual(
                    json.loads(raw),
                    {"name": "apple", "qty": 1, "price": 9.5, "active": True, "note": None},
                )
                self.assertEqual(called["count"], 1)

                # Invalid JSON rejected directly off-GIL without invoking handler
                status, _, raw = await asyncio.to_thread(_http_call, port, "POST", "/items", b"{bad json")
                self.assertEqual(status, 422)
                self.assertEqual(called["count"], 1)

                # Extra forbidden + min_length + gt violations rejected off-GIL
                status, _, raw = await asyncio.to_thread(
                    _http_call, port, "POST", "/items",
                    json.dumps({"name": "a", "price": -1, "unknown": 1}).encode(),
                )
                self.assertEqual(status, 422)
                detail = json.loads(raw)["detail"]
                types = {err["type"] for err in detail}
                self.assertIn("too_short", types)
                self.assertIn("greater_than", types)
                self.assertIn("extra_forbidden", types)
                self.assertEqual(called["count"], 1)

                # Model with custom @field_validator still executes Python validator
                status, _, raw = await asyncio.to_thread(
                    _http_call, port, "POST", "/custom",
                    json.dumps({"code": "ab12"}).encode(),
                )
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(raw), {"code": "AB12"})

        asyncio.run(scenario())

    def test_scoped_http_filter_pruning_and_conditional_bypass(self):
        app = HutaoAPI()
        filter_hits = []

        async def prepare(request: Request):
            filter_hits.append((request.method, request.path))
            if request.headers.get("authorization"):
                def after(status, headers):
                    headers["x-filter-ran"] = "yes"
                return after
            if request.method == "POST":
                def after_post(status, headers):
                    headers["x-post-checked"] = "1"
                return after_post
            return None

        app.add_middleware(
            HTTPFilter,
            prepare=prepare,
            when_any=(
                {"methods": ("POST",)},
                {"prefixes": ("/api/",), "headers": ("authorization",)},
            ),
        )

        @app.get("/public")
        async def public_route():
            return {"public": True}

        @app.get("/api/health")
        async def api_health():
            return {"status": "ok"}

        @app.post("/api/write")
        async def api_write():
            return {"written": True}

        async def scenario():
            async with app.listen("127.0.0.1", 0) as port:
                # /public statically pruned: filter never runs
                status, hdrs, raw = await asyncio.to_thread(_http_call, port, "GET", "/public")
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(raw), {"public": True})
                self.assertEqual(filter_hits, [])

                # /api/health without Authorization: dynamically bypassed in Rust!
                status, hdrs, raw = await asyncio.to_thread(_http_call, port, "GET", "/api/health")
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(raw), {"status": "ok"})
                self.assertNotIn("x-filter-ran", {k.lower() for k in hdrs})
                self.assertEqual(filter_hits, [])

                # /api/health WITH Authorization: filter runs and injects header!
                status, hdrs, raw = await asyncio.to_thread(
                    _http_call, port, "GET", "/api/health",
                    headers={"Authorization": "Bearer tok"},
                )
                self.assertEqual(status, 200)
                self.assertEqual({k.lower(): v for k, v in hdrs.items()}.get("x-filter-ran"), "yes")
                self.assertEqual(filter_hits, [("GET", "/api/health")])

                # POST /api/write: always runs filter
                status, hdrs, raw = await asyncio.to_thread(_http_call, port, "POST", "/api/write", b"{}")
                self.assertEqual(status, 200)
                self.assertEqual({k.lower(): v for k, v in hdrs.items()}.get("x-post-checked"), "1")
                self.assertEqual(filter_hits[-1], ("POST", "/api/write"))

        asyncio.run(scenario())

    def test_rust_native_plugins_suite(self):
        secret = b"super-secret-jwt-key"
        app = HutaoAPI()
        app.add_middleware(PathGuardMiddleware, block_traversal=True, blocked_prefixes=("/internal/",))
        app.add_middleware(
            HeaderRulesMiddleware,
            rules=[{"prefix": "/cached", "status_min": 200, "status_max": 299, "headers": {"X-Rule": "native"}}],
        )
        app.add_middleware(
            RouteRateLimitMiddleware,
            rules=[{"method": "POST", "prefix": "/limited", "key": "ip", "requests": 2, "window": 60, "detail": "Slow down"}],
        )
        app.add_middleware(
            NativeAuthMiddleware,
            rules=[
                {"prefix": "/protected", "kind": "jwt_hs256", "secret": secret, "required": True},
                {"prefix": "/apikey", "kind": "api_key", "keys": ["k-valid"], "header": "x-api-key", "required": True},
            ],
        )
        app.add_middleware(
            ResponseCacheMiddleware,
            rules=[{"prefix": "/cached", "ttl_ms": 5000}],
            max_entries=64,
            max_bytes=512 * 1024,
        )

        hits = {"cached": 0}

        @app.get("/cached")
        async def cached_ep(q: str = "x"):
            hits["cached"] += 1
            return {"q": q, "hits": hits["cached"]}

        @app.post("/limited")
        async def limited_ep():
            return {"ok": True}

        @app.get("/protected")
        async def protected_ep(request: Request):
            return {"auth": request.auth}

        @app.get("/apikey")
        async def apikey_ep(request: Request):
            return {"auth": request.auth}

        async def scenario():
            async with app.listen("127.0.0.1", 0) as port:
                # 1. PathGuard blocks traversal and blocked prefixes
                status, _, _ = await asyncio.to_thread(_http_call, port, "GET", "/cached/%2e%2e/secret")
                self.assertEqual(status, 400)
                status, _, _ = await asyncio.to_thread(_http_call, port, "GET", "/internal/debug")
                self.assertEqual(status, 404)

                # 2. ResponseCache + HeaderRules
                status, hdrs, raw1 = await asyncio.to_thread(_http_call, port, "GET", "/cached?q=a")
                self.assertEqual(status, 200)
                self.assertEqual({k.lower(): v for k, v in hdrs.items()}.get("x-rule"), "native")
                self.assertEqual(json.loads(raw1), {"q": "a", "hits": 1})

                status, _, raw2 = await asyncio.to_thread(_http_call, port, "GET", "/cached?q=a")
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(raw2), {"q": "a", "hits": 1})  # served from Rust cache!

                # Authorization bypasses shared cache (fail-closed account isolation)
                status, _, raw3 = await asyncio.to_thread(
                    _http_call, port, "GET", "/cached?q=a", headers={"Authorization": "Bearer any"},
                )
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(raw3), {"q": "a", "hits": 2})

                # Invalidate clears cache
                app.invalidate_cache("/cached")
                status, _, raw4 = await asyncio.to_thread(_http_call, port, "GET", "/cached?q=a")
                self.assertEqual(json.loads(raw4), {"q": "a", "hits": 3})

                # 3. RouteRateLimit
                for expected in (200, 200, 429):
                    status, _, raw = await asyncio.to_thread(_http_call, port, "POST", "/limited", b"{}")
                    self.assertEqual(status, expected)
                self.assertEqual(json.loads(raw)["detail"], "Slow down")

                # 4. NativeAuthMiddleware (JWT HS256 & APIKey)
                status, _, _ = await asyncio.to_thread(_http_call, port, "GET", "/protected")
                self.assertEqual(status, 401)
                expired = _make_hs256_jwt({"sub": "u1", "exp": int(time.time()) - 10}, secret)
                status, _, _ = await asyncio.to_thread(
                    _http_call, port, "GET", "/protected", headers={"Authorization": f"Bearer {expired}"},
                )
                self.assertEqual(status, 401)
                valid_jwt = _make_hs256_jwt({"sub": "u42", "role": "admin", "exp": int(time.time()) + 300}, secret)
                status, _, raw = await asyncio.to_thread(
                    _http_call, port, "GET", "/protected", headers={"Authorization": f"Bearer {valid_jwt}"},
                )
                self.assertEqual(status, 200)
                auth_data = json.loads(raw)["auth"]
                self.assertEqual(auth_data["scheme"], "jwt")
                self.assertEqual(auth_data["sub"], "u42")
                self.assertEqual(auth_data["claims"]["role"], "admin")

                status, _, _ = await asyncio.to_thread(_http_call, port, "GET", "/apikey", headers={"X-API-Key": "wrong"})
                self.assertEqual(status, 401)
                status, _, raw = await asyncio.to_thread(_http_call, port, "GET", "/apikey", headers={"X-API-Key": "k-valid"})
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(raw)["auth"]["scheme"], "api_key")

        asyncio.run(scenario())

    def test_flat_async_depends_and_coalesced_sync_depends(self):
        app = HutaoAPI(sync_concurrency=8)
        events = []

        async def get_actor(x: int = 1):
            return {"actor": x * 10}

        @app.get("/flat")
        async def flat_route(a=Depends(get_actor), b=Depends(get_actor)):
            return {"same": a is b, "actor": a["actor"]}

        def sync_db():
            tid = threading.get_ident()
            events.append(("enter", tid))
            try:
                yield {"tid": tid}
            finally:
                events.append(("exit", threading.get_ident()))

        @app.get("/coalesced")
        def coalesced_route(db=Depends(sync_db), fail: bool = False):
            tid = threading.get_ident()
            events.append(("handler", tid))
            if fail:
                raise HTTPException(400, "boom")
            return {"same_thread": db["tid"] == tid}

        async def scenario():
            async with app.listen("127.0.0.1", 0) as port:
                # Tier 2 flat DI caches per-request and skips ExitStack
                status, _, raw = await asyncio.to_thread(_http_call, port, "GET", "/flat?x=3")
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(raw), {"same": True, "actor": 30})

                # Tier 3 coalesced sync runs enter, handler, and exit on the EXACT same thread!
                events.clear()
                status, _, raw = await asyncio.to_thread(_http_call, port, "GET", "/coalesced")
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(raw), {"same_thread": True})
                self.assertEqual([e[0] for e in events], ["enter", "handler", "exit"])
                self.assertEqual(len({e[1] for e in events}), 1)

                # Teardown still runs on exception in same thread
                events.clear()
                status, _, raw = await asyncio.to_thread(_http_call, port, "GET", "/coalesced?fail=true")
                self.assertEqual(status, 400)
                self.assertEqual([e[0] for e in events], ["enter", "handler", "exit"])
                self.assertEqual(len({e[1] for e in events}), 1)

                # Adaptive scheduler stats stay within hard max_limit
                stats = app.scheduler_stats()
                self.assertTrue(stats["enabled"])
                self.assertEqual(stats["max_limit"], 8)
                self.assertLessEqual(stats["effective_limit"], 8)
                self.assertGreaterEqual(stats["fast_dispatches"] + stats["slow_dispatches"], 2)

        asyncio.run(scenario())

        # dependency_overrides still honored via fallback in TestClient
        app.dependency_overrides[get_actor] = lambda: {"actor": 999}
        with TestClient(app) as client:
            resp = client.get("/flat")
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.json(), {"same": True, "actor": 999})

    def test_adaptive_scheduling_can_be_disabled(self):
        app = HutaoAPI(sync_concurrency=4, adaptive_scheduling=False, adaptive_batch=False)

        @app.get("/sync")
        def sync_ep():
            return {"ok": True}

        async def scenario():
            async with app.listen("127.0.0.1", 0) as port:
                status, _, raw = await asyncio.to_thread(_http_call, port, "GET", "/sync")
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(raw), {"ok": True})
                self.assertFalse(app.scheduler_stats()["enabled"])

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()
