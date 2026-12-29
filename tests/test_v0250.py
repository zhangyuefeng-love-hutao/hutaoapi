"""Comprehensive tests for HutaoAPI 0.25.0:
- /docs copy cURL fix (HTTP/LAN clipboard fallback + shell escaping)
- P0: Native Rust TLS server + HTTPS Client + Streaming SSE + Redirects + ServiceClient
- P1: DirectWaiter / DoneAwaitable / receive_batch() + NativeLoopCore
- P2 Track B: Pydantic v2 complex hooks zero-copy bridge + Starlette/FastAPI compat shim
- P2 Track A: WebSocketHub 2.0, EventStream, StreamPipeline, NativeCache, CircuitBreaker,
  Bulkhead, IdempotencyGuard, KeysetPage, Scheduler, TaskQueue, TokenEngine (Ed25519+HS256),
  PolicyGuard, ApiKeyGateway, CSRFMiddleware, TelemetryMiddleware, Hutao Studio, CLI tools.
"""

import asyncio
import importlib.util
import json
import shutil
import struct
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

import hutaoapi
from hutaoapi import (
    APIRouter,
    ApiKeyGateway,
    AsyncClient,
    Bulkhead,
    CSRFMiddleware,
    CircuitBreaker,
    Client,
    Depends,
    EventSourceResponse,
    EventStream,
    Histogram,
    HutaoAPI,
    IdempotencyGuard,
    KeysetPage,
    NativeCache,
    PolicyGuard,
    RedirectResponse,
    Request,
    Scheduler,
    ServerSentEvent,
    ServiceClient,
    StreamPipeline,
    TaskQueue,
    TelemetryMiddleware,
    TestClient,
    TokenEngine,
    WebSocket,
    WebSocketDisconnect,
    WebSocketHub,
    build_features,
    disable_fastapi_compat,
    enable_fastapi_compat,
    hutaoloop,
)
from hutaoapi.cli_tools import bench_app, doctor_app, generate_typescript_sdk


class DocsCopyCurlFixTests(unittest.TestCase):
    def test_docs_html_contains_http_clipboard_fallback_and_shell_escaping(self):
        app = HutaoAPI(title="CopyTest")

        @app.get("/hello")
        async def hello():
            return {"ok": True}

        with TestClient(app) as tc:
            resp = tc.get("/docs")
            self.assertEqual(resp.status_code, 200)
            html = resp.text
            self.assertIn("async function copyText(text)", html)
            self.assertIn('document.execCommand("copy")', html)
            self.assertIn("window.isSecureContext", html)
            self.assertIn("shEsc", html)


class AutomaticDocsTests(unittest.TestCase):
    def test_default_docs_include_router_docstrings_and_chinese_responses(self):
        app = HutaoAPI()
        router = APIRouter()

        @router.get("/items/{item_id}")
        async def get_item(item_id: int):
            """获取条目

            根据编号返回条目详情。
            """
            return {"id": item_id}

        @router.get("/internal", include_in_schema=False)
        async def internal():
            return {}

        app.openapi()
        app.include_router(router, prefix="/api")
        with TestClient(app) as client:
            html = client.get("/docs").text
            self.assertIn('<html lang="zh-CN">', html)
            self.assertIn('window.__HUTAO_SCHEMA_URL__="/openapi.json"', html)
            paths = client.get("/openapi.json").json()["paths"]

        self.assertNotIn("/api/internal", paths)
        operation = paths["/api/items/{item_id}"]["get"]
        self.assertEqual(operation["summary"], "获取条目")
        self.assertEqual(operation["description"], "获取条目\n\n根据编号返回条目详情。")
        self.assertEqual(operation["responses"]["200"]["description"], "请求成功")
        self.assertEqual(operation["responses"]["422"]["description"], "请求参数校验失败")

    def test_english_default_and_explicit_route_metadata(self):
        app = HutaoAPI(docs_language="en", docs_url="/reference", openapi_url="/schema.json")

        @app.get("/items", summary="条目列表", description="查询可用条目。")
        async def list_items():
            """List items."""
            return []

        with TestClient(app) as client:
            self.assertIn('<html lang="en">', client.get("/reference").text)
            operation = client.get("/schema.json").json()["paths"]["/items"]["get"]

        self.assertEqual(operation["summary"], "条目列表")
        self.assertEqual(operation["description"], "查询可用条目。")
        self.assertEqual(operation["responses"]["200"]["description"], "Successful Response")


class P0TlsAndStreamingClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_https_tls_server_redirects_streaming_sse_and_service_client(self):
        app = HutaoAPI()

        @app.get("/ping")
        async def ping(v: int = 1):
            return {"ok": True, "v": v}

        @app.get("/old")
        async def old():
            return RedirectResponse("/ping?v=77", status_code=302)

        @app.get("/sse")
        async def sse():
            async def gen():
                yield ServerSentEvent(data="one", event="tick", id="1")
                yield ServerSentEvent(data="two", event="tick", id="2")

            return EventSourceResponse(gen())

        # 1. Plain HTTP: redirects + streaming SSE + ServiceClient failover
        async with app.listen(port=0) as port:
            base = f"http://127.0.0.1:{port}"

            def sync_checks():
                with Client(base_url=base, follow_redirects=True) as cli:
                    r = cli.get("/old")
                    assert r.status_code == 200 and r.json() == {"ok": True, "v": 77}

                    with cli.stream("GET", "/sse") as sresp:
                        events = list(sresp.iter_sse())
                    assert len(events) == 2
                    assert events[0] == {"event": "tick", "data": "one", "id": "1"}
                    assert events[1] == {"event": "tick", "data": "two", "id": "2"}

                # ServiceClient fails over from dead port to live server
                with ServiceClient(["http://127.0.0.1:1", base], retries=1, backoff_base=0.01, timeout=1.0) as sc:
                    r = sc.get("/ping?v=9")
                    assert r.status_code == 200 and r.json() == {"ok": True, "v": 9}

            await asyncio.to_thread(sync_checks)

            async with AsyncClient(base_url=base) as acli:
                async with acli.stream("GET", "/sse") as asresp:
                    ev = [item async for item in asresp.aiter_sse()]
                self.assertEqual(len(ev), 2)
                self.assertEqual(ev[1]["data"], "two")

        # 2. Native Rust TLS server + HTTPS off-GIL Client (when openssl CLI available to mint self-signed cert)
        if "tls" in build_features() and shutil.which("openssl"):
            with tempfile.TemporaryDirectory() as tmp:
                cert = Path(tmp) / "cert.pem"
                key = Path(tmp) / "key.pem"
                cnf = Path(tmp) / "openssl.cnf"
                cnf.write_text(
                    "[req]\ndistinguished_name=dn\nprompt=no\nx509_extensions=v3\n"
                    "[dn]\nCN=localhost\n"
                    "[v3]\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
                    encoding="ascii",
                )
                res = subprocess.run(
                    [
                        "openssl", "req", "-x509", "-newkey", "rsa:2048",
                        "-keyout", str(key), "-out", str(cert),
                        "-days", "1", "-nodes", "-config", str(cnf),
                    ],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                if res.returncode == 0 and cert.exists() and key.exists():
                    async with app.listen(
                        port=0, ssl_certfile=str(cert), ssl_keyfile=str(key), ssl_reload=True, http2=True
                    ) as tls_port:
                        def https_check():
                            with Client(base_url=f"https://127.0.0.1:{tls_port}", verify=False) as cli:
                                r = cli.get("/ping", params={"v": 2026})
                                assert r.status_code == 200 and r.json() == {"ok": True, "v": 2026}
                                with cli.stream("GET", "/sse") as sr:
                                    evs = list(sr.iter_sse())
                                assert [e["data"] for e in evs] == ["one", "two"]

                        await asyncio.to_thread(https_check)


class P1LoopAndBatchWsTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_loop_core_and_ws_receive_batch(self):
        core = hutaoloop.NativeLoopCore()
        ran = []

        class _H:
            _cancelled = False
            def __init__(self, v):
                self.v = v
            def _run(self):
                ran.append(self.v)

        core.push_ready(_H("a"))
        core.push_timer(0.0, _H("b"))
        core.drain_ready()
        self.assertEqual(ran, ["a", "b"])

        if importlib.util.find_spec("websockets"):
            from websockets.asyncio.client import connect

            app = HutaoAPI()

            @app.websocket("/batch")
            async def batch_ws(ws: WebSocket):
                await ws.accept()
                try:
                    while True:
                        frames = await ws.receive_batch(max_frames=16)
                        for kind, val in frames:
                            if kind == 1:
                                await ws.send_text("b:" + val)
                except WebSocketDisconnect:
                    pass

            async with app.listen(port=0) as port:
                async with connect(f"ws://127.0.0.1:{port}/batch") as client:
                    for i in range(6):
                        await client.send(f"m{i}")
                    got = [await client.recv() for _ in range(6)]
                    self.assertEqual(got, [f"b:m{i}" for i in range(6)])


class P2TrackBCompatAndPydanticV2Tests(unittest.TestCase):
    def test_request_url_headers_router_dependant_and_compat_shim(self):
        app = HutaoAPI()

        @app.get("/items/{item_id}")
        async def get_item(item_id: int, request: Request):
            u = request.url.include_query_params(page=2)
            mh = request.headers.mutablecopy()
            mh["X-Added"] = "yes"
            return {
                "item_id": item_id,
                "url_path": u.path,
                "url_query": u.query,
                "added": mh["x-added"],
            }

        self.assertIs(app.router, app)
        route = [r for r in app.routes if getattr(r, "path", "") == "/items/{item_id}"][0]
        self.assertEqual(route.dependant.path_params, ["item_id"])

        with TestClient(app) as tc:
            r = tc.get("/items/5?q=hi")
            self.assertEqual(r.status_code, 200)
            body = r.json()
            self.assertEqual(body["item_id"], 5)
            self.assertEqual(body["url_path"], "/items/5")
            self.assertIn("page=2", body["url_query"])
            self.assertEqual(body["added"], "yes")

        enable_fastapi_compat(override_installed=False)
        try:
            import hutaoapi.compat as compat
            import fastapi.middleware.cors as fcors
            import starlette.datastructures as sds
            self.assertTrue(hasattr(compat, "URL"))
            self.assertTrue(hasattr(compat, "MutableHeaders"))
            self.assertTrue(hasattr(fcors, "CORSMiddleware"))
            self.assertTrue(hasattr(sds, "URL"))
            self.assertTrue(hasattr(sds, "MutableHeaders"))
        finally:
            disable_fastapi_compat()

    @unittest.skipUnless(importlib.util.find_spec("pydantic"), "optional pydantic v2")
    def test_pydantic_v2_complex_hooks_zero_copy(self):
        from pydantic import BaseModel as PydModel, computed_field, field_serializer, field_validator

        class Product(PydModel):
            name: str
            price_cents: int

            @field_validator("name")
            @classmethod
            def strip_upper(cls, v: str) -> str:
                return v.strip().upper()

            @computed_field
            @property
            def price_yuan(self) -> float:
                return round(self.price_cents / 100.0, 2)

            @field_serializer("price_cents")
            def ser_cents(self, v: int) -> str:
                return f"{v}c"

        app = HutaoAPI()

        @app.post("/products")
        async def create_product(p: Product):
            return p

        with TestClient(app) as tc:
            r = tc.post("/products", json={"name": "  tea ", "price_cents": 1250})
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.json(), {"name": "TEA", "price_cents": "1250c", "price_yuan": 12.5})


class P2TrackANativeEcosystemTests(unittest.IsolatedAsyncioTestCase):
    async def test_cache_circuit_breaker_bulkhead_idempotency_and_keyset(self):
        cache = NativeCache(max_entries=128, max_bytes=1024 * 1024)
        cache.set_json("u:1", {"name": "hutao"}, ttl=60, tags=["users", "u:1"])
        cache.set_json("u:2", {"name": "furina"}, ttl=60, tags=["users"])
        self.assertEqual(cache.get_json("u:1"), {"name": "hutao"})
        self.assertEqual(cache.invalidate_tag("users"), 2)
        self.assertIsNone(cache.get_json("u:1"))

        cb = CircuitBreaker(failure_threshold=2, recovery_timeout=0.06)
        self.assertEqual(cb.state, "closed")
        for _ in range(2):
            with self.assertRaises(ValueError):
                cb.call(lambda: (_ for _ in ()).throw(ValueError("boom")))
        self.assertEqual(cb.state, "open")
        await asyncio.sleep(0.08)
        self.assertEqual(cb.call(lambda: "recovered"), "recovered")
        self.assertEqual(cb.state, "closed")

        guard = IdempotencyGuard()
        calls = [0]

        async def create_order():
            calls[0] += 1
            return {"order_id": calls[0]}

        r1 = await guard.execute("idem-1", create_order)
        r2 = await guard.execute("idem-1", create_order)
        self.assertEqual(calls[0], 1)
        self.assertEqual(r1.content, r2.content)
        self.assertEqual(r2.headers.get("x-idempotent-replay"), "true")

        page = KeysetPage.build([{"id": 1}, {"id": 2}, {"id": 3}], limit=2, cursor_key=lambda x: {"id": x["id"]})
        self.assertTrue(page["has_more"])
        self.assertEqual(KeysetPage.decode_cursor(page["next_cursor"]), {"id": 2})

        bh = Bulkhead(max_concurrent=1, max_waiting=0)
        async with bh:
            self.assertEqual(bh.stats()["active"], 1)

    async def test_auth_ed25519_policy_revocation_apikey_and_csrf(self):
        engine = TokenEngine(algorithm="EdDSA")
        tok_admin = engine.issue("u-1", roles=["admin"], scopes=["users:read"], expires_in=60)
        tok_guest = engine.issue("u-2", roles=["guest"], scopes=["users:read"], expires_in=60)

        guard = PolicyGuard("role:admin & (scope:users:read | scope:all)", engine)
        gw = ApiKeyGateway()
        gw.register_key("k-live", owner="alice", qps_limit=10, quota_limit=2, window_secs=60)

        app = HutaoAPI()
        app.add_middleware(CSRFMiddleware)

        @app.get("/admin/users")
        async def admin_users(claims: dict = Depends(guard)):
            return {"sub": claims["sub"]}

        @app.get("/api/quota")
        async def quota_ep(meta: dict = Depends(gw.dependency(cost=1))):
            return meta

        @app.post("/mutate")
        async def mutate():
            return {"ok": True}

        with TestClient(app) as tc:
            self.assertEqual(tc.get("/admin/users", headers={"Authorization": f"Bearer {tok_admin}"}).status_code, 200)
            self.assertEqual(tc.get("/admin/users", headers={"Authorization": f"Bearer {tok_guest}"}).status_code, 403)

            # Instant revocation
            claims = engine.verify(tok_admin)
            engine.revocation.revoke_jti(claims["jti"])
            self.assertEqual(tc.get("/admin/users", headers={"Authorization": f"Bearer {tok_admin}"}).status_code, 401)

            # API Key quota limit
            self.assertEqual(tc.get("/api/quota", headers={"X-API-Key": "k-live"}).status_code, 200)
            self.assertEqual(tc.get("/api/quota", headers={"X-API-Key": "k-live"}).status_code, 200)
            self.assertEqual(tc.get("/api/quota", headers={"X-API-Key": "k-live"}).status_code, 429)

            # CSRF double-submit check
            self.assertEqual(tc.post("/mutate").status_code, 403)
            self.assertEqual(
                tc.post("/mutate", headers={"Cookie": "hutao_csrf=tok123", "X-CSRF-Token": "tok123"}).status_code,
                200,
            )

    async def test_scheduler_task_queue_event_stream_pcm_studio_telemetry_and_cli(self):
        # 1. Scheduler (Rust Cron + interval)
        sched = Scheduler()
        ticks = [0]

        @sched.every(0.03)
        async def ticker():
            ticks[0] += 1

        @sched.cron("*/5 * * * *")
        async def five_min():
            pass

        await sched.start()
        await asyncio.sleep(0.18)
        await sched.stop()
        self.assertGreaterEqual(ticks[0], 2)

        # 2. Persistent SQLite TaskQueue (retries + DLQ)
        with tempfile.TemporaryDirectory() as tmp:
            q = TaskQueue(db_path=str(Path(tmp) / "tasks.db"), concurrency=2, poll_interval=0.01)
            attempts = {"flaky": 0}

            @q.task("flaky")
            async def flaky(payload):
                attempts["flaky"] += 1
                if attempts["flaky"] < 2:
                    raise RuntimeError("transient")
                return {"doubled": payload["n"] * 2}

            @q.task("always_fail")
            def always_fail(payload):
                raise RuntimeError("fatal")

            tid_ok = q.enqueue("flaky", {"n": 21}, max_retries=2)
            tid_dead = q.enqueue("always_fail", {}, max_retries=1)
            await q.start()
            for _ in range(80):
                st1 = q.get(tid_ok)["status"]
                st2 = q.get(tid_dead)["status"]
                if st1 == "completed" and st2 == "dead":
                    break
                await asyncio.sleep(0.02)
            await q.stop()
            self.assertEqual(q.get(tid_ok)["result"], {"doubled": 42})
            self.assertEqual(len(q.dead_letters()), 1)
            q.close()

        # 3. PCM16 StreamPipeline (VAD + resample + chunk)
        pipe = StreamPipeline(src_rate=16000, dst_rate=8000, silence_rms=0.05, frame_bytes=160)
        self.assertEqual(pipe.feed(b"\x00\x00" * 160), [])
        loud = struct.pack("<320h", *([15000, -15000] * 160))
        chunks = pipe.feed(loud)
        self.assertEqual(len(chunks), 2)
        self.assertEqual(len(chunks[0]), 160)

        # 4. EventStream (Last-Event-ID replay)
        stream = EventStream(history_size=16, heartbeat_secs=5.0)
        id1 = stream.publish({"msg": "first"}, event="chat")
        stream.publish({"msg": "second"}, event="chat")
        replayed = []
        gen = stream.subscribe(last_event_id=id1)
        replayed.append(await anext(gen))
        await gen.aclose()
        self.assertEqual(replayed[0].id, "2")
        self.assertIn("second", replayed[0].data)

        # 5. Studio + Telemetry + @app.cached + CLI tools
        app = HutaoAPI(title="EcoApp")
        hist = Histogram()
        app.add_middleware(TelemetryMiddleware, histogram=hist)
        hits = [0]

        @app.get("/health")
        @app.cached(ttl=30, tags=["sys"])
        async def health():
            hits[0] += 1
            return {"ok": True, "hits": hits[0]}

        app.enable_studio(path="/_studio", scheduler=sched)

        with TestClient(app) as tc:
            r1 = tc.get("/health")
            r2 = tc.get("/health")
            self.assertEqual(r1.status_code, 200)
            self.assertEqual(r1.json(), r2.json())
            self.assertEqual(hits[0], 1)
            self.assertIn("traceparent", r1.headers)
            self.assertGreaterEqual(hist.snapshot()["count"], 2)
            self.assertIn("hutaoapi_request_duration_ms_bucket", hist.render_prometheus())

            st_html = tc.get("/_studio")
            self.assertEqual(st_html.status_code, 200)
            self.assertIn("Hutao Studio", st_html.text)
            st_api = tc.get("/_studio/api/status")
            self.assertEqual(st_api.status_code, 200)
            self.assertEqual(st_api.json()["version"], hutaoapi.__version__)

        ts_sdk = generate_typescript_sdk(app)
        self.assertIn("export class HutaoClient", ts_sdk)
        doc = doctor_app(app)
        self.assertTrue(doc["ok"])

        if importlib.util.find_spec("websockets"):
            from websockets.asyncio.client import connect

            hub = WebSocketHub()
            ws_app = HutaoAPI()

            @ws_app.websocket("/r/{room}")
            async def room_ep(ws: WebSocket, room: str, role: str = "member"):
                await ws.accept()
                hub.join(room, ws, meta={"role": role}, tags=[role])
                try:
                    while True:
                        await ws.receive_text()
                except WebSocketDisconnect:
                    pass
                finally:
                    hub.leave(room, ws)

            async with ws_app.listen(port=0) as port:
                c1 = await connect(f"ws://127.0.0.1:{port}/r/vip?role=admin")
                c2 = await connect(f"ws://127.0.0.1:{port}/r/vip?role=guest")
                try:
                    for _ in range(40):
                        if hub.room_size("vip") == 2:
                            break
                        await asyncio.sleep(0.01)
                    self.assertEqual(len(hub.members("vip")), 2)
                    sent, _ = hub.broadcast_where("vip", "admin", {"only": "admin"})
                    self.assertEqual(sent, 1)
                    self.assertEqual(json.loads(await asyncio.wait_for(c1.recv(), 2)), {"only": "admin"})
                finally:
                    await asyncio.gather(c1.close(), c2.close(), return_exceptions=True)


if __name__ == "__main__":
    unittest.main()
