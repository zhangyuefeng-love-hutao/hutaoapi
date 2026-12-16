import asyncio
import importlib.util
import json
import subprocess
import sys
import threading
import unittest
from typing import Literal
from types import ModuleType
from unittest.mock import patch

from hutaoapi import (
    APIRouter, BaseModel, DependencyLimiter, Depends, Field, HutaoAPI, StreamingResponse,
)
from test_execution_policy import exchange


class Card(BaseModel):
    kind: Literal["card", "debit"]
    values: list[int]


class Wire(BaseModel):
    kind: Literal["wire"]
    reference: str


class Batch(BaseModel):
    payment: Card | Wire = Field(discriminator="kind")
    groups: dict[str, list[int | None]]


class CompositionTests(unittest.IsolatedAsyncioTestCase):
    async def test_cleanup_runs_even_when_normal_workers_are_blocked(self):
        app = HutaoAPI(sync_concurrency=2, request_timeout=1.5)
        pool = threading.Semaphore(1)
        acquired = asyncio.Event()
        busy = asyncio.Event()
        loop = asyncio.get_running_loop()
        borrow_count = 0
        lock = threading.Lock()

        def resource():
            with pool:
                yield True

        @app.get("/hold")
        async def hold(value=Depends(resource)):
            acquired.set()
            await busy.wait()
            return {"held": value}

        @app.get("/borrow")
        def borrow():
            nonlocal borrow_count
            with lock:
                borrow_count += 1
                if borrow_count == 2:
                    loop.call_soon_threadsafe(busy.set)
            if not pool.acquire(timeout=2):
                raise RuntimeError("resource was not returned")
            pool.release()
            return {"borrowed": True}

        async with app.listen(port=0) as port:
            holder = asyncio.create_task(exchange(port, "GET", "/hold"))
            await asyncio.wait_for(acquired.wait(), 1.5)
            replies = await asyncio.gather(holder, *(exchange(port, "GET", "/borrow") for _ in range(2)))
        self.assertEqual([status for status, _ in replies], [200, 200, 200])

    async def test_limited_provider_at_64_concurrent_connections(self):
        app = HutaoAPI(sync_concurrency=4, request_timeout=3)
        pool = threading.BoundedSemaphore(2)
        lock = threading.Lock()
        current = peak = 0

        def resource():
            nonlocal current, peak
            with pool:
                with lock:
                    current += 1
                    peak = max(peak, current)
                try:
                    yield "resource"
                finally:
                    with lock:
                        current -= 1

        budget = Depends(resource, limiter=DependencyLimiter(2))

        @app.get("/use")
        def use(left=budget, right=budget):
            return {"same": left == right}

        async with app.listen(port=0) as port:
            results = await asyncio.gather(*(exchange(port, "GET", "/use") for _ in range(64)))
        self.assertEqual(results, [(200, b'{"same":true}')] * 64)
        self.assertEqual(current, 0)
        self.assertLessEqual(peak, 2)

    async def test_waiting_cancellation_does_not_lose_or_release_a_live_lease(self):
        app = HutaoAPI(sync_concurrency=2, request_timeout=0.15)
        entered = threading.Event()
        release = threading.Event()
        finished = threading.Event()

        def resource():
            try:
                yield True
            finally:
                finished.set()

        lease = Depends(resource, limiter=DependencyLimiter(1))

        @app.get("/hold")
        def hold(active=lease):
            entered.set()
            release.wait(2)
            return active

        @app.get("/try")
        async def attempt(active=lease):
            return active

        async with app.listen(port=0) as port:
            first = asyncio.create_task(exchange(port, "GET", "/hold"))
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 1))
                self.assertEqual((await first)[0], 504)
                self.assertEqual((await exchange(port, "GET", "/try"))[0], 504)
                self.assertFalse(finished.is_set())
            finally:
                release.set()
            self.assertTrue(await asyncio.to_thread(finished.wait, 1))
            self.assertEqual(await exchange(port, "GET", "/try"), (200, b"true"))

    async def test_cleanup_remains_available_after_transport_shutdown(self):
        app = HutaoAPI(graceful_timeout=0.1)
        entered = asyncio.Event()
        resume = asyncio.Event()
        cleaned = threading.Event()

        def resource():
            try:
                yield "resource"
            finally:
                cleaned.set()

        @app.get("/")
        async def hold(value=Depends(resource)):
            entered.set()
            await resume.wait()
            return value

        async with app.listen(port=0) as port:
            client = asyncio.create_task(exchange(port, "GET", "/"))
            await asyncio.wait_for(entered.wait(), 2)
        resume.set()
        self.assertTrue(await asyncio.to_thread(cleaned.wait, 2))
        await asyncio.gather(client, return_exceptions=True)

    async def test_asgi_disconnect_does_not_close_resource_inside_running_sync_handler(self):
        app = HutaoAPI()
        entered = threading.Event()
        release = threading.Event()
        events = []

        def resource():
            try:
                yield "open"
            finally:
                events.append("closed")

        @app.get("/")
        def hold(value=Depends(resource)):
            entered.set()
            release.wait(2)
            events.append("finished")
            return value

        incoming = asyncio.Queue()
        incoming.put_nowait({"type": "http.request", "body": b""})
        sent = []

        async def send(message):
            sent.append(message)

        request = asyncio.create_task(app({
            "type": "http", "method": "GET", "path": "/", "headers": [], "query_string": b"",
        }, incoming.get, send))
        try:
            self.assertTrue(await asyncio.to_thread(entered.wait, 1))
            incoming.put_nowait({"type": "http.disconnect"})
            await asyncio.sleep(0.04)
            self.assertEqual(events, [])
        finally:
            release.set()
        await asyncio.wait_for(request, 2)
        self.assertEqual(events, ["finished", "closed"])
        self.assertEqual(sent, [])

    async def test_function_scope_closes_before_output_and_overrides_keep_scope(self):
        app = HutaoAPI()
        events = []
        finished = asyncio.Event()

        def local():
            raise AssertionError("override was not used")

        def replacement():
            try:
                yield "局部"
            finally:
                events.append("function-close")

        async def request():
            try:
                yield "request"
            finally:
                events.append("request-close")
                finished.set()

        app.dependency_overrides[local] = replacement

        @app.get("/")
        async def root(value=Depends(local, scope="function"), outer=Depends(request)):
            self.assertEqual(outer, "request")
            async def body():
                self.assertEqual(events, ["function-close"])
                yield value.encode()
            return StreamingResponse(body())

        async with app.listen(port=0) as port:
            self.assertEqual(await exchange(port, "GET", "/"), (200, "局部".encode()))
            await asyncio.wait_for(finished.wait(), 2)
        self.assertEqual(events, ["function-close", "request-close"])

    async def test_native_discriminator_and_collection_errors_keep_locations(self):
        app = HutaoAPI()

        @app.post("/", response_model=Batch)
        async def submit(payload: Batch):
            return payload

        good = {"payment": {"kind": "debit", "values": ["3", 4]}, "groups": {"a": [None, "2"]}}
        bad = {"payment": {"kind": "card", "values": ["bad", {}]}, "groups": {"a": ["bad", []]}}
        async with app.listen(port=0) as port:
            status, body = await exchange(port, "POST", "/", json.dumps(good).encode())
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(body), {"payment": {"kind": "debit", "values": [3, 4]},
                                                "groups": {"a": [None, 2]}})
            status, body = await exchange(port, "POST", "/", json.dumps(bad).encode())
            self.assertEqual(status, 422)
            self.assertEqual([item["loc"] for item in json.loads(body)["detail"]], [
                ["body", "payment", "values", 0], ["body", "payment", "values", 1],
                ["body", "groups", "a", 0], ["body", "groups", "a", 1],
            ])
            status, body = await exchange(port, "POST", "/", b'{"payment":{"kind":[]},"groups":{}}')
            self.assertEqual(status, 422)
            self.assertEqual(json.loads(body)["detail"][0]["type"], "union_tag_invalid")
        document = app.openapi()
        schemas = document["components"]["schemas"]
        response = document["paths"]["/"]["post"]["responses"]["200"]
        ref = response["content"]["application/json"]["schema"]["$ref"]
        schema = schemas[ref.rsplit("/", 1)[-1]]
        tag = schema["properties"]["payment"]["discriminator"]
        self.assertEqual(schemas[tag["mapping"]["debit"].rsplit("/", 1)[-1]]["title"], "Card")

    async def test_router_modules_and_standard_asgi_plugins(self):
        module = ModuleType("sample_routes")
        module.router = APIRouter(prefix="/items")

        @module.router.get("/{item_id}")
        async def item(item_id: int):
            return {"item": item_id, "text": "胡桃"}

        async def plugin(scope, receive, send):
            message = await receive()
            self.assertEqual(message["type"], "http.request")
            self.assertIsNotNone(scope["client"])
            self.assertEqual(scope["http_version"], "1.1")
            await send({"type": "http.response.start", "status": 201,
                        "headers": [(b"set-cookie", b"left=1"), (b"set-cookie", b"right=2")]})
            await send({"type": "http.response.body", "body": b"plugin"})
            self.assertEqual(await receive(), {"type": "http.disconnect"})

        module.app = plugin
        app = HutaoAPI()
        with patch.dict(sys.modules, {module.__name__: module}):
            with self.assertRaises(ValueError):
                app.include_module("sample_routes", module, prefix="/collision")
            app.include_module("sample_routes:router", prefix="/v1")
            app.mount_asgi("/extension", "sample_routes:app")

        async def wire(path):
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            try:
                writer.write(f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".encode())
                await writer.drain()
                return await asyncio.wait_for(reader.read(), 3)
            finally:
                writer.close()
                await writer.wait_closed()

        async with app.listen(port=0) as port:
            self.assertEqual(await exchange(port, "GET", "/v1/items/7"),
                             (200, '{"item":7,"text":"胡桃"}'.encode()))
            self.assertEqual((await exchange(port, "GET", "/collision/items/7"))[0], 404)
            response = (await wire("/extension/path")).lower()
            self.assertIn(b"201 created", response)
            self.assertIn(b"set-cookie: left=1", response)
            self.assertIn(b"set-cookie: right=2", response)
            self.assertTrue(response.endswith(b"plugin"))

    @unittest.skipUnless(importlib.util.find_spec("starlette"), "optional third-party middleware")
    async def test_application_asgi_composition_accepts_starlette_middleware(self):
        from functools import partial
        from starlette.middleware.cors import CORSMiddleware

        app = HutaoAPI()
        app.add_json_route("/", {"public": True})
        wrapped = app.asgi(partial(CORSMiddleware, allow_origins=["https://sample.example"]))
        incoming = asyncio.Queue()
        incoming.put_nowait({"type": "http.request", "body": b""})
        messages = []

        async def send(message):
            messages.append(message)

        await wrapped({"type": "http", "method": "GET", "path": "/", "headers": [
            (b"origin", b"https://sample.example")], "query_string": b""}, incoming.get, send)
        self.assertIn((b"access-control-allow-origin", b"https://sample.example"), messages[0]["headers"])
        self.assertEqual(messages[1]["body"], b'{"public":true}')


class PackageBoundaryTests(unittest.TestCase):
    def test_standalone_import_loads_no_database_driver(self):
        subprocess.run([sys.executable, "-c", "import sys; import hutaoapi; "
                        "assert 'sqlite3' not in sys.modules; "
                        "assert hutaoapi.SQLiteReader.__name__ == 'SQLiteReader'"], check=True)
