"""Tests for HutaoAPI 0.9.0: pure hutaoapi single-import, zero-dep Model/dataclass, uvicorn-style runner, and bilingual /docs."""

from dataclasses import dataclass
import http.client
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest

from hutaoapi import (
    APIRouter,
    AsyncReadGate,
    BackgroundTasks,
    BaseHTTPMiddleware,
    Body,
    CORSMiddleware,
    Depends,
    EventSourceResponse,
    FastAPI,
    Field,
    HTTPException,
    HutaoAPI,
    JSONResponse,
    Model,
    PlainTextResponse,
    ReadCache,
    ReadPool,
    Response,
    SQLiteReader,
    SQLiteWriter,
    ServerSentEvent,
    StaticFiles,
    SyncCallPool,
    TestClient,
    WebSocket,
    WebSocketDisconnect,
    run,
    status,
    uvicorn,
)
from hutaoapi.rust.runner import load_app


class TagModel(Model):
    label: str = Field(..., min_length=2, description="标签名称")


class CreateItem(Model):
    name: str = Field(..., min_length=2, max_length=40, description="商品名称")
    price: float = Field(..., gt=0, description="单价")
    qty: int = Field(1, ge=1, le=100)
    tags: list[TagModel] = Field(default_factory=list)
    note: str | None = None


class ItemOut(Model):
    id: int
    name: str
    total: float
    tags: list[TagModel]


@dataclass
class QuickNote:
    title: str
    pinned: bool = False


class V090Tests(unittest.TestCase):
    def test_top_level_one_stop_imports_and_status(self):
        self.assertIsNotNone(HutaoAPI)
        self.assertIsNotNone(APIRouter)
        self.assertIsNotNone(CORSMiddleware)
        self.assertIsNotNone(BaseHTTPMiddleware)
        self.assertIsNotNone(TestClient)
        self.assertIsNotNone(SQLiteReader)
        self.assertIsNotNone(SQLiteWriter)
        self.assertIsNotNone(ReadCache)
        self.assertIsNotNone(run)
        self.assertEqual(status.HTTP_200_OK, 200)
        self.assertEqual(status.HTTP_201_CREATED, 201)
        self.assertEqual(status.HTTP_422_UNPROCESSABLE_ENTITY, 422)

    def test_zero_dep_model_validation_coercion_and_openapi(self):
        app = HutaoAPI(title="胡桃接口服务", version="0.9.0")
        app.state.ready = True
        self.assertTrue(app.state.ready)
        app.add_middleware(CORSMiddleware, allow_origins=["*"])

        @app.post("/items", status_code=status.HTTP_201_CREATED, response_model=ItemOut, tags=["商品"])
        async def create_item(item: CreateItem):
            return ItemOut(
                id=101,
                name=item.name,
                total=round(item.price * item.qty, 2),
                tags=item.tags,
            )

        @app.post("/notes", tags=["笔记"])
        async def create_note(note: QuickNote):
            return note

        with TestClient(app) as client:
            ok = client.post(
                "/items",
                json={"name": "胡桃玩偶", "price": "99.5", "qty": "2", "tags": [{"label": "限定"}]},
            )
            self.assertEqual(ok.status_code, 201)
            self.assertEqual(
                ok.json(),
                {"id": 101, "name": "胡桃玩偶", "total": 199.0, "tags": [{"label": "限定"}]},
            )

            # Validation error: short name, negative price, short nested tag
            bad = client.post(
                "/items",
                json={"name": "a", "price": -5, "tags": [{"label": "x"}]},
            )
            self.assertEqual(bad.status_code, 422)
            locs = [tuple(err["loc"]) for err in bad.json()["detail"]]
            self.assertIn(("body", "name"), locs)
            self.assertIn(("body", "price"), locs)
            self.assertIn(("body", "tags", 0, "label"), locs)

            # Standard library @dataclass body & direct return
            dc = client.post("/notes", json={"title": "待办事项", "pinned": "true"})
            self.assertEqual(dc.status_code, 200)
            self.assertEqual(dc.json(), {"title": "待办事项", "pinned": True})

            # OpenAPI 3.1 schema includes generated native Model & dataclass schemas
            spec = client.get("/openapi.json").json()
            self.assertEqual(spec["info"]["title"], "胡桃接口服务")
            self.assertIn("/items", spec["paths"])
            self.assertIn("/notes", spec["paths"])
            schemas = spec["components"]["schemas"]
            self.assertTrue(any(name.endswith("_CreateItem") for name in schemas))
            self.assertTrue(any(name.endswith("_ItemOut") for name in schemas))
            self.assertTrue(any(name.endswith("_QuickNote") for name in schemas))

    def test_offline_bilingual_docs_ui_chinese_default_and_english_toggle(self):
        app = HutaoAPI(title="胡桃演示", version="0.9.0")

        @app.get("/ping", summary="健康检查", tags=["系统"])
        async def ping():
            return {"ok": True}

        with TestClient(app) as client:
            resp = client.get("/docs")
            self.assertEqual(resp.status_code, 200)
            html = resp.text
            self.assertIn('lang="zh-CN"', html)
            self.assertIn("接口文档", html)
            self.assertIn("发送请求", html)
            self.assertIn("身份认证", html)
            self.assertIn("English", html)
            self.assertIn("Send Request", html)
            self.assertIn("Authorize", html)
            self.assertIn("/openapi.json", html)
            # Zero external CDN & zero visible arrows
            self.assertNotIn("cdn.jsdelivr.net", html)
            for arrow in ("→", "←", "▶", "▼", "›", "‹"):
                self.assertNotIn(arrow, html)

    def test_uvicorn_style_string_loader_factory_and_cli_subprocess(self):
        with tempfile.TemporaryDirectory() as tmp:
            mod_file = Path(tmp) / "demo_srv_v090.py"
            mod_file.write_text(
                "from hutaoapi import HutaoAPI\n"
                "app = HutaoAPI(title='CLI Demo')\n"
                "@app.get('/hello')\n"
                "async def hello(name: str = 'world'):\n"
                "    return {'hello': name}\n"
                "def make_app():\n"
                "    return app\n",
                encoding="utf-8",
            )
            loaded = load_app("demo_srv_v090:app", app_dir=tmp)
            self.assertIsInstance(loaded, HutaoAPI)
            from_factory = load_app("demo_srv_v090:make_app", factory=True, app_dir=tmp)
            self.assertIs(from_factory, loaded)

            # Find free port and start real subprocess via `python -m hutaoapi`
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]

            proc = subprocess.Popen(
                [sys.executable, "-m", "hutaoapi", "demo_srv_v090:app",
                 "--host", "127.0.0.1", "--port", str(port), "--app-dir", tmp, "--log-level", "warning"],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            try:
                deadline = time.monotonic() + 8.0
                result = None
                while time.monotonic() < deadline:
                    try:
                        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
                        conn.request("GET", "/hello?name=hutao")
                        resp = conn.getresponse()
                        body = resp.read()
                        conn.close()
                        if resp.status == 200:
                            result = json.loads(body)
                            break
                    except OSError:
                        time.sleep(0.1)
                self.assertEqual(result, {"hello": "hutao"})
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()


    def test_universal_db_acceleration_mongo_mysql_pg_agnostic(self):
        import asyncio
        from contextlib import asynccontextmanager

        self.assertTrue(issubclass(FastAPI, HutaoAPI))
        self.assertEqual(uvicorn.run.__module__, "hutaoapi.rust.runner")

        mongo_calls = 0
        mysql_calls = 0

        async def fake_motor_find(user_id: int):
            nonlocal mongo_calls
            mongo_calls += 1
            await asyncio.sleep(0.01)
            return [{"_id": f"m{user_id}", "driver": "motor", "ok": True}]

        def fake_pymysql_query(user_id: int):
            nonlocal mysql_calls
            mysql_calls += 1
            return [{"id": user_id, "driver": "pymysql", "ok": True}]

        cache = ReadCache(ttl=5.0, max_entries=64)
        gate = AsyncReadGate(concurrency=8, max_pending=64)

        @asynccontextmanager
        async def lifespan(app: HutaoAPI):
            async with SyncCallPool(workers=2, max_pending=32) as sync_pool:
                app.state.sync_pool = sync_pool
                yield

        app = HutaoAPI(title="Universal DB Demo", lifespan=lifespan)

        @app.get("/mongo/{user_id}")
        async def get_mongo(user_id: int):
            return await gate.cached_json_response(cache, ("mongo", user_id), fake_motor_find, user_id)

        @app.get("/mysql/{user_id}")
        async def get_mysql(user_id: int):
            return await app.state.sync_pool.json_response(fake_pymysql_query, user_id)

        @app.post("/invalidate/{user_id}")
        async def invalidate(user_id: int):
            cache.invalidate_prefix(("mongo", user_id))
            return {"invalidated": user_id}

        with TestClient(app) as client:
            r1 = client.get("/mongo/7")
            r2 = client.get("/mongo/7")
            self.assertEqual(r1.status_code, 200)
            self.assertEqual(r1.json(), [{"_id": "m7", "driver": "motor", "ok": True}])
            self.assertEqual(r2.json(), r1.json())
            self.assertEqual(mongo_calls, 1)

            client.post("/invalidate/7")
            client.get("/mongo/7")
            self.assertEqual(mongo_calls, 2)

            m1 = client.get("/mysql/9")
            self.assertEqual(m1.status_code, 200)
            self.assertEqual(m1.json(), [{"id": 9, "driver": "pymysql", "ok": True}])
            self.assertEqual(mysql_calls, 1)

    def test_platform_default_io_workers_and_override(self):
        default_app = HutaoAPI()
        expected = 2 if sys.platform == "win32" else 1
        self.assertEqual(default_app._io_workers, expected)
        self.assertEqual(HutaoAPI(io_workers=1)._io_workers, 1)
        self.assertEqual(HutaoAPI(io_workers=4)._io_workers, 4)

    def test_singleflight_cache_hit_fastpath_and_sync_pool_kwargs(self):
        import asyncio
        from contextlib import asynccontextmanager

        async def run_check():
            calls = 0

            async def slow_loader(uid: int):
                nonlocal calls
                calls += 1
                await asyncio.sleep(0.02)
                return {"uid": uid, "items": ["胡桃", "芙宁娜"]}

            cache = ReadCache(ttl=5.0, max_entries=32)
            gate = AsyncReadGate(concurrency=8, max_pending=64)

            # 20 concurrent cache misses must coalesce into 1 loader call
            responses = await asyncio.gather(*(
                gate.cached_json_response(cache, ("u", 1), slow_loader, 1)
                for _ in range(20)
            ))
            self.assertEqual(calls, 1)
            for resp in responses:
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.media_type, "application/json")
                self.assertEqual(json.loads(resp.content), {"uid": 1, "items": ["胡桃", "芙宁娜"]})

            # Subsequent fast-path cache hit does not invoke loader
            hit = await gate.cached_json_response(cache, ("u", 1), slow_loader, 1)
            self.assertEqual(calls, 1)
            self.assertEqual(json.loads(hit.content), {"uid": 1, "items": ["胡桃", "芙宁娜"]})

            # SyncCallPool handles both positional and keyword arguments
            def sync_fn(a: int, *, label: str = "ok"):
                return {"a": a, "label": label}

            async with SyncCallPool(workers=2, max_pending=16) as pool:
                r_pos = await pool.json_response(sync_fn, 7)
                r_kw = await pool.json_response(sync_fn, 8, label="测试")
                self.assertEqual(json.loads(r_pos.content), {"a": 7, "label": "ok"})
                self.assertEqual(json.loads(r_kw.content), {"a": 8, "label": "测试"})

        asyncio.run(run_check())

    def test_json_edge_cases_unicode_malformed_and_body_limit(self):
        app = HutaoAPI(max_body_bytes=128)

        @app.post("/echo")
        async def echo(item: CreateItem):
            return item

        @app.get("/bad-float")
        async def bad_float():
            return {"value": float("nan")}

        with TestClient(app) as client:
            # Malformed JSON -> 422
            bad_json = client.post("/echo", content=b'{"name": ', headers={"Content-Type": "application/json"})
            self.assertEqual(bad_json.status_code, 422)

            # Unicode / emoji round-trip
            ok = client.post("/echo", json={"name": "胡桃🔥", "price": 12.5, "qty": 2})
            self.assertEqual(ok.status_code, 200)
            self.assertEqual(ok.json()["name"], "胡桃🔥")

            # NaN rejected (allow_nan=False) -> 500
            nan_resp = client.get("/bad-float")
            self.assertEqual(nan_resp.status_code, 500)

    def test_buffered_upload_seek_tell_readline_and_concurrent_sync_dispatch(self):
        import asyncio
        from concurrent.futures import ThreadPoolExecutor
        from contextlib import closing
        from hutaoapi import File, UploadFile

        async def run_check():
            app = HutaoAPI(spool_threshold=64)

            @app.post("/parse")
            def parse_upload(file: UploadFile = File(...)):
                f = file.file
                line1 = f.readline()
                pos = f.tell()
                f.seek(0)
                head = f.read(5)
                f.seek(pos)
                rest = f.read()
                return {
                    "filename": file.filename,
                    "rolled": f.rolled,
                    "line1": line1.decode(),
                    "head": head.decode(),
                    "total": len(line1) + len(rest),
                }

            def send_one(port: int, payload: bytes, name: str):
                boundary = b"----TestBound"
                body = (
                    b"--" + boundary + b"\r\n"
                    b'Content-Disposition: form-data; name="file"; filename="' + name.encode() + b'"\r\n'
                    b"Content-Type: application/octet-stream\r\n\r\n"
                    + payload
                    + b"\r\n--" + boundary + b"--\r\n"
                )
                with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
                    conn.request("POST", "/parse", body=body,
                                 headers={"Content-Type": "multipart/form-data; boundary=----TestBound"})
                    resp = conn.getresponse()
                    return resp.status, json.loads(resp.read())

            async with app.listen("127.0.0.1", 0) as port:
                # In-memory (<64 bytes) and disk-spooled (>64 bytes) concurrent sync requests
                small = b"hello\nworld"
                large = b"line0\n" + (b"0123456789\n" * 30)

                def _batch():
                    with ThreadPoolExecutor(max_workers=4) as pool:
                        futs = [pool.submit(send_one, port, small, "s.txt") for _ in range(8)]
                        futs += [pool.submit(send_one, port, large, "l.txt") for _ in range(8)]
                        return [f.result() for f in futs]

                results = await asyncio.to_thread(_batch)
                for status_code, data in results[:8]:
                    self.assertEqual(status_code, 200)
                    self.assertFalse(data["rolled"])
                    self.assertEqual(data["line1"], "hello\n")
                    self.assertEqual(data["head"], "hello")
                    self.assertEqual(data["total"], len(small))
                for status_code, data in results[8:]:
                    self.assertEqual(status_code, 200)
                    self.assertTrue(data["rolled"])
                    self.assertEqual(data["line1"], "line0\n")
                    self.assertEqual(data["head"], "line0")
                    self.assertEqual(data["total"], len(large))

        asyncio.run(run_check())

    def test_failed_seek_preserves_cursor_and_read_buffer(self):
        import asyncio
        from contextlib import closing
        from hutaoapi import File, UploadFile

        async def run_check():
            app = HutaoAPI(spool_threshold=16)

            @app.post("/upload-asset")
            def inspect_asset(asset: UploadFile = File(...)):
                f = asset.file
                first = f.read(1)
                pos_after_first = f.tell()
                errors = []
                for args in ((-2, 1), (-1, 0), (-999999, 2), (0, 99)):
                    try:
                        f.seek(*args)
                    except (ValueError, OSError) as exc:
                        errors.append(type(exc).__name__)
                    else:
                        errors.append("NO_ERROR")
                pos_after_failed = f.tell()
                second = f.read(1)
                rest = f.read()
                return {
                    "rolled": f.rolled,
                    "first": first.decode("latin1"),
                    "second": second.decode("latin1"),
                    "pos_after_first": pos_after_first,
                    "pos_after_failed": pos_after_failed,
                    "errors": errors,
                    "rest_len": len(rest),
                    "tail": rest[-4:].decode("latin1"),
                }

            def post_asset(port: int, payload: bytes, filename: str):
                boundary = b"----AssetSeekBound"
                body = (
                    b"--" + boundary + b"\r\n"
                    b'Content-Disposition: form-data; name="asset"; filename="' + filename.encode() + b'"\r\n'
                    b"Content-Type: application/octet-stream\r\n\r\n"
                    + payload
                    + b"\r\n--" + boundary + b"--\r\n"
                )
                with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
                    conn.request(
                        "POST",
                        "/upload-asset",
                        body=body,
                        headers={"Content-Type": "multipart/form-data; boundary=----AssetSeekBound"},
                    )
                    resp = conn.getresponse()
                    return resp.status, json.loads(resp.read())

            async with app.listen("127.0.0.1", 0) as port:
                # 1. In-memory upload (<=16 bytes)
                # 2. Disk-rolled small binary (<64 KiB, fits inside Python _rbuf)
                # 3. Disk-rolled large binary (>64 KiB, spans Python _rbuf + Rust BufReader)
                cases = [
                    (False, b"abcdefgh", "mem.bin"),
                    (True, b"abcdefgh" + (b"\x00\x01\x02\x03" * 20) + b"WXYZ", "rolled_small.bin"),
                    (True, b"abcdefgh" + (b"\x04\x05\x06\x07" * 25000) + b"TAIL", "rolled_large.bin"),
                ]
                for expected_rolled, payload, fname in cases:
                    status_code, data = await asyncio.to_thread(post_asset, port, payload, fname)
                    self.assertEqual(status_code, 200, fname)
                    self.assertEqual(data["rolled"], expected_rolled, fname)
                    self.assertEqual(data["first"], "a", fname)
                    self.assertEqual(data["pos_after_first"], 1, fname)
                    self.assertEqual(data["pos_after_failed"], 1, fname)
                    self.assertNotIn("NO_ERROR", data["errors"], fname)
                    self.assertEqual(data["second"], "b", fname)
                    self.assertEqual(data["rest_len"], len(payload) - 2, fname)
                    self.assertEqual(data["tail"], payload[-4:].decode("latin1"), fname)

                # Also verify raw Rust Upload (when present) preserves BufReader on failed seek.
                @app.post("/upload-raw")
                def inspect_raw(asset: UploadFile = File(...)):
                    raw = asset.file._raw
                    first = raw.read(1)
                    errs = []
                    for args in ((-2, 1), (-1, 0), (-999999, 2), (0, 99)):
                        try:
                            raw.seek(*args)
                        except (ValueError, OSError) as exc:
                            errs.append(type(exc).__name__)
                        else:
                            errs.append("NO_ERROR")
                    second = raw.read(1)
                    rest = raw.read(-1)
                    return {
                        "rolled": raw.rolled,
                        "first": first.decode("latin1"),
                        "second": second.decode("latin1"),
                        "errs": errs,
                        "rest_len": len(rest),
                    }

            async with app.listen("127.0.0.1", 0) as port2:
                boundary = b"----AssetRawBound"
                payload = b"abcdefgh" + (b"\x07\x08\x09\x0a" * 50)
                body = (
                    b"--" + boundary + b"\r\n"
                    b'Content-Disposition: form-data; name="asset"; filename="raw_rolled.bin"\r\n'
                    b"Content-Type: application/octet-stream\r\n\r\n"
                    + payload
                    + b"\r\n--" + boundary + b"--\r\n"
                )
                def _post_raw():
                    with closing(http.client.HTTPConnection("127.0.0.1", port2, timeout=5)) as conn:
                        conn.request(
                            "POST",
                            "/upload-raw",
                            body=body,
                            headers={"Content-Type": "multipart/form-data; boundary=----AssetRawBound"},
                        )
                        resp = conn.getresponse()
                        return resp.status, json.loads(resp.read())

                status_code, data = await asyncio.to_thread(_post_raw)
                self.assertEqual(status_code, 200)
                self.assertTrue(data["rolled"])
                self.assertEqual(data["first"], "a")
                self.assertNotIn("NO_ERROR", data["errs"])
                self.assertEqual(data["second"], "b")
                self.assertEqual(data["rest_len"], len(payload) - 2)

        asyncio.run(run_check())

    def test_fastapi_adaptive_uploads_forms_params_response_and_docs(self):
        import io
        from enum import Enum
        from typing import Literal, Optional
        from uuid import UUID
        from hutaoapi import (
            Body, FastAPI, File, Form, HTTPException, JSONResponse, Model, Query, Request, Response, TestClient, UploadFile,
        )

        class Mode(str, Enum):
            FAST = "fast"
            ACCURATE = "accurate"

        class OptPayload(Model):
            name: str

        app = FastAPI(
            title="Adaptive Demo",
            redoc_url=None,
            openapi_tags=[{"name": "upload"}],
            default_response_class=JSONResponse,
            max_body_bytes=256,
            spool_threshold=32,
            max_upload_bytes=1024 * 1024,
        )

        @app.post("/multi-files", tags=["upload"])
        async def multi_files(files: list[UploadFile], note: str = Form("default", title="备注", example="ok")):
            out = []
            for f in files:
                data = await f.read()
                out.append({"name": f.filename, "len": len(data), "closed": f.file.closed})
            return {"count": len(out), "note": note, "files": out}

        @app.post("/opt-file")
        async def opt_file(file: Optional[UploadFile] = None):
            if file is None:
                return {"present": False}
            return {"present": True, "name": file.filename, "size": len(await file.read())}

        @app.post("/unannotated-and-rolled-bytes")
        async def bytes_upload(
            raw=File(..., media_type="application/octet-stream", title="原始文件"),
            big: bytes = File(..., description="大于落盘阈值的字节上传"),
        ):
            return {"raw_len": len(raw), "big_len": len(big)}

        @app.post("/request-form")
        async def request_form(request: Request):
            form = await request.form()
            up = form["doc"]
            content = await up.read()
            return {"title": form.get("title"), "tags": form.getlist("tag"), "name": up.filename, "len": len(content)}

        @app.post("/text-wrapper")
        def text_wrapper(file: UploadFile):
            file.file.flush()
            self.assertFalse(file.file.closed)
            self.assertTrue(file.file.writable())
            wrapper = io.TextIOWrapper(file.file, encoding="utf-8")
            lines = wrapper.readlines()
            wrapper.detach()
            return {"lines": [ln.strip() for ln in lines]}

        @app.post("/opt-body")
        async def opt_body(item: OptPayload | None = None):
            return {"name": item.name if item is not None else None}

        @app.post("/embed-body")
        async def embed_body(item: dict = Body(..., embed=True)):
            return item

        @app.get("/rich/{uid}")
        async def rich_params(
            uid: UUID,
            mode: Mode = Mode.FAST,
            level: Literal["low", "high"] = "low",
            limit: int = Query(10, ge=1, le=50, title="条数", deprecated=True),
        ):
            return {"uid": str(uid), "mode": mode, "level": level, "limit": limit}

        @app.get("/raw-response")
        async def raw_response():
            return Response(b"%PDF-1.7", status_code=200, media_type="application/pdf")

        @app.get("/bare-http-error")
        async def bare_http_error():
            raise HTTPException(400)

        with TestClient(app) as client:
            # 1. list[UploadFile] without = File(...) + Form metadata kwargs
            r = client.post(
                "/multi-files",
                data={"note": "batch"},
                files=[("files", ("a.txt", b"hello")), ("files", ("b.txt", b"world!"))],
            )
            self.assertEqual(r.status_code, 200, r.text)
            self.assertEqual(r.json(), {
                "count": 2,
                "note": "batch",
                "files": [
                    {"name": "a.txt", "len": 5, "closed": False},
                    {"name": "b.txt", "len": 6, "closed": False},
                ],
            })

            # 2. Optional[UploadFile] = None (both absent & present)
            r_none = client.post("/opt-file")
            self.assertEqual(r_none.status_code, 200, r_none.text)
            self.assertEqual(r_none.json(), {"present": False})
            r_some = client.post("/opt-file", files={"file": ("c.bin", b"xyz")})
            self.assertEqual(r_some.status_code, 200, r_some.text)
            self.assertEqual(r_some.json(), {"present": True, "name": "c.bin", "size": 3})

            # 3. Unannotated File(...) + disk-rolled bytes = File(...) (> spool_threshold=32)
            r_bytes = client.post(
                "/unannotated-and-rolled-bytes",
                files=[("raw", ("r.bin", b"12345")), ("big", ("big.bin", b"Z" * 1024))],
            )
            self.assertEqual(r_bytes.status_code, 200, r_bytes.text)
            self.assertEqual(r_bytes.json(), {"raw_len": 5, "big_len": 1024})

            # 4. await request.form() on Request-only route with payload > max_body_bytes(256)
            r_form = client.post(
                "/request-form",
                data={"title": "invoice", "tag": ["a", "b"]},
                files={"doc": ("inv.pdf", b"P" * 2048, "application/pdf")},
            )
            self.assertEqual(r_form.status_code, 200, r_form.text)
            self.assertEqual(r_form.json(), {"title": "invoice", "tags": ["a", "b"], "name": "inv.pdf", "len": 2048})

            # 5. io.TextIOWrapper + flush/closed/writable on UploadFile.file
            r_wrap = client.post("/text-wrapper", files={"file": ("lines.txt", b"l1\nl2\n" + b"x" * 64 + b"\n")})
            self.assertEqual(r_wrap.status_code, 200, r_wrap.text)
            self.assertEqual(r_wrap.json()["lines"][:2], ["l1", "l2"])

            # 6. Optional JSON body & Body(embed=True)
            self.assertEqual(client.post("/opt-body").json(), {"name": None})
            self.assertEqual(client.post("/opt-body", json={"name": "hutao"}).json(), {"name": "hutao"})
            self.assertEqual(client.post("/embed-body", json={"item": {"k": 1}}).json(), {"k": 1})

            # 7. UUID / Enum / Literal / constrained Query
            uid = "12345678-1234-5678-1234-567812345678"
            r_rich = client.get(f"/rich/{uid}?mode=accurate&level=high&limit=25")
            self.assertEqual(r_rich.status_code, 200, r_rich.text)
            self.assertEqual(r_rich.json(), {"uid": uid, "mode": "accurate", "level": "high", "limit": 25})
            self.assertEqual(client.get(f"/rich/{uid}?limit=999").status_code, 422)

            # 8. Positional Response(content, ...) & bare HTTPException(400)
            r_pdf = client.get("/raw-response")
            self.assertEqual(r_pdf.status_code, 200)
            self.assertEqual(r_pdf.content, b"%PDF-1.7")
            self.assertEqual(r_pdf.headers["content-type"], "application/pdf")
            r_err = client.get("/bare-http-error")
            self.assertEqual(r_err.status_code, 400)
            self.assertEqual(r_err.json(), {"detail": "Bad Request"})

            # 9. OpenAPI schema & /docs UI support multipart/form-data file uploads
            schema = client.get("/openapi.json").json()
            body_ref = schema["paths"]["/multi-files"]["post"]["requestBody"]["content"]["multipart/form-data"]["schema"]["$ref"]
            mp = schema["components"]["schemas"][body_ref.rsplit("/", 1)[-1]]
            self.assertEqual(mp["properties"]["files"]["type"], "array")
            self.assertEqual(mp["properties"]["files"]["items"]["format"], "binary")
            docs_html = client.get("/docs").text
            self.assertIn("multipart/form-data", docs_html)
            self.assertIn('type="file"', docs_html)
            self.assertIn("new FormData()", docs_html)

    def test_native_access_log_and_startup_banner(self):
        with tempfile.TemporaryDirectory() as tmp:
            mod_file = Path(tmp) / "log_srv_v091.py"
            mod_file.write_text(
                "from hutaoapi import HutaoAPI\n"
                "app = HutaoAPI(title='Log Demo')\n"
                "app.add_json_route('/health', {'status': 'ok'})\n"
                "@app.get('/ping')\n"
                "async def ping():\n"
                "    return {'pong': True}\n",
                encoding="utf-8",
            )

            def run_and_collect(extra_args):
                with socket.socket() as sock:
                    sock.bind(("127.0.0.1", 0))
                    port = sock.getsockname()[1]
                proc = subprocess.Popen(
                    [sys.executable, "-m", "hutaoapi", "log_srv_v091:app",
                     "--host", "127.0.0.1", "--port", str(port), "--app-dir", tmp, *extra_args],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
                )
                try:
                    deadline = time.monotonic() + 8.0
                    while time.monotonic() < deadline:
                        try:
                            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
                            conn.request("GET", "/health")
                            r1 = conn.getresponse()
                            r1.read()
                            conn.request("GET", "/ping")
                            r2 = conn.getresponse()
                            r2.read()
                            conn.request("GET", "/not-found")
                            r3 = conn.getresponse()
                            r3.read()
                            conn.close()
                            if r1.status == 200 and r2.status == 200 and r3.status == 404:
                                break
                        except OSError:
                            time.sleep(0.1)
                    time.sleep(0.15)
                finally:
                    proc.terminate()
                    try:
                        out, err = proc.communicate(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        out, err = proc.communicate()
                return out, err

            # Default: startup banner + access logs (when native binary supports access_log)
            out_on, _ = run_and_collect(["--log-level", "info"])
            self.assertIn("HutaoAPI running on http://127.0.0.1:", out_on)
            # Detect whether current _native binary accepts the 14th access_log argument
            import inspect
            from hutaoapi.rust import _native
            if "access_log" in (getattr(_native.start, "__text_signature__", "") or ""):
                self.assertIn('"GET /health HTTP/1.1" 200 OK', out_on)
                self.assertIn('"GET /ping HTTP/1.1" 200 OK', out_on)
                self.assertIn('"GET /not-found HTTP/1.1" 404 Not Found', out_on)

            # --no-access-log suppresses HTTP access lines while keeping startup banner
            out_off, _ = run_and_collect(["--log-level", "info", "--no-access-log"])
            self.assertIn("HutaoAPI running on http://127.0.0.1:", out_off)
            self.assertNotIn('"GET /health HTTP/1.1"', out_off)
            self.assertNotIn('"GET /ping HTTP/1.1"', out_off)


if __name__ == "__main__":
    unittest.main()
