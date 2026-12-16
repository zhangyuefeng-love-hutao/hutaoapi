"""Architectural regression tests for HutaoAPI 0.17.0."""

import asyncio
import hashlib
import json
import subprocess
import sys
import unittest
from typing import Annotated, Generic, TypeVar
from urllib import error as urlerror, request as urlrequest

import hutaoapi
from hutaoapi import (
    APIRoute,
    APIRouter,
    APIWebSocketRoute,
    BaseModel,
    Field,
    File,
    HutaoAPI,
    HTTPException,
    Mount,
    Request,
    StreamingResponse,
    TypeAdapter,
    UploadFile,
)
from hutaoapi.rust import _native
from hutaoapi.rust.runner import check_app
from hutaoapi.testclient import TestClient

T = TypeVar("T")
K = TypeVar("K")
V = TypeVar("V")


class TestV0170Architecture(unittest.TestCase):
    def test_modular_split_and_strict_lazy_loading(self):
        code = (
            "import sys, hutaoapi\n"
            "app = hutaoapi.HutaoAPI()\n"
            "forbidden = [\n"
            "    'hutaoapi.rust.testclient', 'hutaoapi.rust._openapi', 'hutaoapi.rust._docs_ui',\n"
            "    'hutaoapi.rust.security', 'hutaoapi.rust._schema_json', 'hutaoapi.rust.middleware',\n"
            "    'hutaoapi.rust.env', 'hutaoapi.rust._mount', 'hutaoapi.rust._inprocess',\n"
            "    'hutaoapi.database', 'hutaoapi.sqlite',\n"
            "]\n"
            "eager = [m for m in forbidden if m in sys.modules]\n"
            "assert eager == [], f'Eagerly loaded: {eager}'\n"
            "for core in ('hutaoapi.rust._app', 'hutaoapi.rust._routing', 'hutaoapi.rust._di',\n"
            "             'hutaoapi.rust._request', 'hutaoapi.rust._responses', 'hutaoapi.rust._execution',\n"
            "             'hutaoapi.rust._schema_coerce'):\n"
            "    assert core in sys.modules, f'Missing core module: {core}'\n"
            "from importlib.metadata import version; assert hutaoapi.__version__ == version('hutaoapi')\n"
            "print('MODULAR_LAZY_OK')\n"
        )
        proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
        self.assertIn("MODULAR_LAZY_OK", proc.stdout)

    def test_zero_dep_generic_models_and_openapi(self):
        class Item(BaseModel):
            id: int = Field(ge=1)
            name: str = Field(min_length=1)

        class Page(BaseModel, Generic[T]):
            items: list[T]
            total: int = Field(ge=0)
            first: T | None = None

        class Pair(BaseModel, Generic[K, V]):
            key: K
            value: V

        class ItemPage(Page[Item]):
            cursor: str = ""

        # Concrete specialization caching & validation
        self.assertIs(Page[Item], Page[Item])
        page = Page[Item].model_validate_json(
            b'{"items":[{"id":1,"name":"a"},{"id":2,"name":"b"}],"total":2,"first":{"id":1,"name":"a"}}'
        )
        self.assertEqual(len(page.items), 2)
        self.assertEqual(page.items[0].name, "a")
        self.assertEqual(page.first.id, 1)

        # Multi-parameter generic + subclassing
        pair = Pair[str, int](key="age", value="42")
        self.assertEqual((pair.key, pair.value), ("age", 42))
        sub = ItemPage.model_validate({"items": [{"id": 3, "name": "c"}], "total": 1, "cursor": "next"})
        self.assertEqual(sub.cursor, "next")
        self.assertEqual(sub.items[0].id, 3)

        # Route & OpenAPI 3.1 schema with generic body and response
        app = HutaoAPI()

        @app.post("/pages", response_model=Page[Item])
        async def echo_page(body: Page[Item]):
            return body

        with TestClient(app) as client:
            resp = client.post("/pages", json={"items": [{"id": 7, "name": "ok"}], "total": 1})
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.json(), {"items": [{"id": 7, "name": "ok"}], "total": 1, "first": None})

            bad = client.post("/pages", json={"items": [{"id": 0, "name": "ok"}], "total": 1})
            self.assertEqual(bad.status_code, 422)

        schema = app.openapi()
        schemas = schema["components"]["schemas"]
        self.assertTrue(any("Page" in name and "Item" in name for name in schemas))

    def test_type_adapter_collections_annotated_and_custom_validator(self):
        class UpperTag:
            def __init__(self, text: str):
                self.text = text

            @classmethod
            def __hutao_validate__(cls, value):
                if not isinstance(value, str) or not value.strip():
                    raise ValueError("tag must be non-empty string")
                return cls(value.strip().upper())

        set_adapter = TypeAdapter(set[int])
        self.assertEqual(set_adapter.validate_json(b'[1, "2", 2, 3]'), {1, 2, 3})

        tuple_adapter = TypeAdapter(tuple[str, int])
        self.assertEqual(tuple_adapter.validate_json(b'["x", "9"]'), ("x", 9))
        with self.assertRaises(hutaoapi.SchemaValidationError):
            tuple_adapter.validate_json(b'["x"]')

        ann_adapter = TypeAdapter(Annotated[str, Field(min_length=3)])
        self.assertEqual(ann_adapter.validate_python("abcd"), "abcd")
        with self.assertRaises(hutaoapi.SchemaValidationError):
            ann_adapter.validate_python("ab")

        tag_adapter = TypeAdapter(UpperTag)
        self.assertEqual(tag_adapter.validate_python("  hello ").text, "HELLO")

    def test_optional_pydantic_interop_when_installed(self):
        try:
            import pydantic
        except ImportError:
            self.skipTest("pydantic not installed (zero-dep environment)")

        class PydItem(pydantic.BaseModel):
            sku: str
            qty: int = pydantic.Field(ge=1)

        ta = TypeAdapter(list[PydItem])
        items = ta.validate_json(b'[{"sku":"A1","qty":3}]')
        self.assertIsInstance(items[0], PydItem)
        self.assertEqual(items[0].qty, 3)

    def test_fast_zero_task_coroutine_driver_and_suspending_routes(self):
        app = HutaoAPI()

        @app.get("/instant")
        async def instant():
            return {"mode": "instant"}

        @app.get("/scalars/{item_id}")
        async def scalars(item_id: int, q: str = "def"):
            return {"id": item_id, "q": q}

        @app.get("/suspend")
        async def suspend(delay_ms: int = 2):
            await asyncio.sleep(delay_ms / 1000.0)
            return {"slept": delay_ms}

        @app.get("/suspend_err")
        async def suspend_err():
            await asyncio.sleep(0)
            raise HTTPException(418, "teapot")

        @app.get("/stream_fast")
        async def stream_fast():
            async def gen():
                yield b"part1-"
                await asyncio.sleep(0)
                yield b"part2"
            return StreamingResponse(gen(), media_type="text/plain")

        async def run():
            async with app.listen("127.0.0.1", 0) as port:
                def get_json(path):
                    with urlrequest.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as resp:
                        return resp.status, json.loads(resp.read())

                def get_text(path):
                    with urlrequest.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as resp:
                        return resp.status, resp.read().decode("utf-8")

                self.assertEqual(await asyncio.to_thread(get_json, "/instant"), (200, {"mode": "instant"}))
                self.assertEqual(
                    await asyncio.to_thread(get_json, "/scalars/42?q=hi"),
                    (200, {"id": 42, "q": "hi"}),
                )
                self.assertEqual(
                    await asyncio.to_thread(get_json, "/suspend?delay_ms=5"),
                    (200, {"slept": 5}),
                )
                self.assertEqual(await asyncio.to_thread(get_text, "/stream_fast"), (200, "part1-part2"))

                def get_err():
                    try:
                        urlrequest.urlopen(f"http://127.0.0.1:{port}/suspend_err", timeout=5)
                    except urlerror.HTTPError as exc:
                        return exc.code, json.loads(exc.read())
                    raise AssertionError("expected 418")

                self.assertEqual(await asyncio.to_thread(get_err), (418, {"detail": "teapot"}))

        asyncio.run(run())

    def test_starlette_fastapi_route_and_request_scope_compat(self):
        app = HutaoAPI(title="CompatApp")
        router = APIRouter(prefix="/v1")

        @router.get("/users/{user_id}", name="get_user", tags=["users"])
        async def get_user(user_id: int, request: Request):
            msg = await request.receive()
            return {
                "scope_type": request.scope["type"],
                "scope_path": request.scope["path"],
                "app_title": request.app.title,
                "self_url": request.url_for("get_user", user_id=user_id),
                "received_type": msg["type"],
            }

        @app.websocket("/ws")
        async def ws_endpoint():
            pass

        app.include_router(router)
        sub = HutaoAPI()
        app.mount("/sub", sub, name="subapp")

        routes = app.routes
        self.assertEqual(len(routes), len(app.router.routes))
        http_routes = [r for r in routes if isinstance(r, APIRoute)]
        ws_routes = [r for r in routes if isinstance(r, APIWebSocketRoute)]
        mounts = [r for r in routes if isinstance(r, Mount)]
        self.assertEqual(len(http_routes), 1)
        self.assertEqual(http_routes[0].path, "/v1/users/{user_id}")
        self.assertEqual(http_routes[0].methods, frozenset({"GET"}))
        self.assertEqual(len(ws_routes), 1)
        self.assertEqual(len(mounts), 1)
        self.assertEqual(app.url_path_for("get_user", user_id=99), "/v1/users/99")

        with TestClient(app) as client:
            resp = client.get("/v1/users/7")
            self.assertEqual(resp.status_code, 200)
            body = resp.json()
            self.assertEqual(body["scope_type"], "http")
            self.assertEqual(body["scope_path"], "/v1/users/7")
            self.assertEqual(body["app_title"], "CompatApp")
            self.assertTrue(body["self_url"].endswith("/v1/users/7"))
            self.assertEqual(body["received_type"], "http.request")

    def test_zero_copy_disk_upload_read_and_build_features(self):
        features = _native.build_features()
        self.assertIsInstance(features, list)
        self.assertIn("ws", features)
        self.assertIn("gzip", features)
        self.assertIn("watcher", features)

        app = HutaoAPI(spool_threshold=4096, max_upload_buffer_bytes_in_flight=4096)
        payload = (b"0123456789abcdef" * 8192)  # 128 KiB > 4 KiB threshold -> guaranteed disk spool
        expected_sha = hashlib.sha256(payload).hexdigest()

        @app.post("/upload")
        async def upload(file: UploadFile = File(...)):
            full = await file.read()
            await file.seek(0)
            part1 = await file.read(1000)
            part2 = await file.read(9999999)  # intentionally larger than remaining -> tests short EOF read
            return {
                "rolled": file.file._raw.rolled,
                "len": len(full),
                "sha": hashlib.sha256(full).hexdigest(),
                "part_match": (part1 + part2) == full,
            }

        async def run():
            async with app.listen("127.0.0.1", 0) as port:
                boundary = "----Hutao0170Boundary"
                body = (
                    f"--{boundary}\r\n"
                    f'Content-Disposition: form-data; name="file"; filename="blob.bin"\r\n'
                    f"Content-Type: application/octet-stream\r\n\r\n"
                ).encode() + payload + f"\r\n--{boundary}--\r\n".encode()

                def send():
                    req = urlrequest.Request(
                        f"http://127.0.0.1:{port}/upload",
                        data=body,
                        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
                        method="POST",
                    )
                    with urlrequest.urlopen(req, timeout=10) as resp:
                        return json.loads(resp.read())

                res = await asyncio.to_thread(send)
                self.assertTrue(res["rolled"])
                self.assertEqual(res["len"], len(payload))
                self.assertEqual(res["sha"], expected_sha)
                self.assertTrue(res["part_match"])

        asyncio.run(run())
        info = check_app(app)
        self.assertIn("compiled_features", info)
        self.assertEqual(info["compiled_features"], features)

    def test_lazy_direct_disk_writer_and_cursor_tracking(self):
        app = HutaoAPI(spool_threshold=0, max_upload_bytes=2 * 1024 * 1024)

        @app.post("/direct")
        def direct(file: UploadFile = File(...)):
            raw = file.file._raw
            rolled = raw.rolled
            initial_tell = raw.tell()
            chunks = []
            while part := raw.read(65536):
                chunks.append(part)
            data = b"".join(chunks)
            eof_tell = raw.tell()
            if len(data) >= 200:
                p1 = raw.seek(100, 0)
                p2 = raw.seek(50, 1)
                t2 = raw.tell()
                sample = raw.read(16)
                try:
                    raw.seek(-5, 0)
                    failed_seek_ok = False
                except (ValueError, OSError):
                    failed_seek_ok = (raw.tell() == 166)
                tail_pos = raw.seek(-10, 2)
                tail = raw.read(10)
                raw.seek(10, 0)
                written = raw.write(b"ABCD")
                after_write_tell = raw.tell()
                raw.seek(10, 0)
                patched = raw.read(4)
            else:
                p1 = p2 = t2 = tail_pos = after_write_tell = written = 0
                sample = tail = patched = b""
                failed_seek_ok = True
            return {
                "rolled": rolled,
                "initial_tell": initial_tell,
                "eof_tell": eof_tell,
                "len": len(data),
                "sha": hashlib.sha256(data).hexdigest(),
                "p1": p1,
                "p2": p2,
                "t2": t2,
                "sample_match": sample == data[150:166] if len(data) >= 200 else True,
                "failed_seek_ok": failed_seek_ok,
                "tail_pos": tail_pos,
                "tail_match": tail == data[-10:] if len(data) >= 200 else True,
                "written": written,
                "after_write_tell": after_write_tell,
                "patched_ok": patched == b"ABCD" if len(data) >= 200 else True,
            }

        async def run():
            async with app.listen("127.0.0.1", 0) as port:
                for label, payload in [
                    ("empty", b""),
                    ("small", b"xyz123" * 200),
                    ("multi_128k", bytes(range(256)) * 1200),  # 307,200 bytes > 2 * 128 KiB
                ]:
                    boundary = f"----Direct{label}"
                    body = (
                        f"--{boundary}\r\n"
                        f'Content-Disposition: form-data; name="file"; filename="{label}.bin"\r\n'
                        f"Content-Type: application/octet-stream\r\n\r\n"
                    ).encode() + payload + f"\r\n--{boundary}--\r\n".encode()

                    def send(data=body, bnd=boundary):
                        req = urlrequest.Request(
                            f"http://127.0.0.1:{port}/direct",
                            data=data,
                            headers={"Content-Type": f"multipart/form-data; boundary={bnd}"},
                            method="POST",
                        )
                        with urlrequest.urlopen(req, timeout=10) as resp:
                            return json.loads(resp.read())

                    res = await asyncio.to_thread(send)
                    self.assertTrue(res["rolled"], label)
                    self.assertEqual(res["initial_tell"], 0, label)
                    self.assertEqual(res["eof_tell"], len(payload), label)
                    self.assertEqual(res["len"], len(payload), label)
                    self.assertEqual(res["sha"], hashlib.sha256(payload).hexdigest(), label)
                    self.assertTrue(res["sample_match"], label)
                    self.assertTrue(res["failed_seek_ok"], label)
                    self.assertTrue(res["tail_match"], label)
                    self.assertTrue(res["patched_ok"], label)
                    if len(payload) >= 200:
                        self.assertEqual(res["p1"], 100, label)
                        self.assertEqual(res["p2"], 150, label)
                        self.assertEqual(res["t2"], 150, label)
                        self.assertEqual(res["tail_pos"], len(payload) - 10, label)
                        self.assertEqual(res["written"], 4, label)
                        self.assertEqual(res["after_write_tell"], 14, label)

        asyncio.run(run())

    def test_run_hutaoloop_import_resolution(self):
        from hutaoapi import hutaoloop, hutao_uvloop

        self.assertIs(hutao_uvloop.run, hutaoloop.run)
        app = HutaoAPI()
        seen = []
        original_run = hutaoloop.run

        def fake_run(coro, *, batch_size=8):
            seen.append(batch_size)
            coro.close()

        hutaoloop.run = fake_run
        try:
            app.run(loop="hutaoloop", batch_size=4)
            app.run(loop="hutao_uvloop", batch_size=6)
        finally:
            hutaoloop.run = original_run
        self.assertEqual(seen, [4, 6])


if __name__ == "__main__":
    unittest.main()
