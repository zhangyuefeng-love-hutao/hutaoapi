import asyncio
import http.client
import importlib.util
import json
import threading
import time
import unittest

from hutaoapi.rust.native import HTTPException, HutaoAPI, Request, Response


class HTTPTests(unittest.IsolatedAsyncioTestCase):
    async def call(self, port, method, path, body=None):
        def request():
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
            try:
                connection.request(method, path, body, {"X-Sample": "test"})
                response = connection.getresponse()
                return response.status, dict(response.getheaders()), response.read()
            finally:
                connection.close()

        return await asyncio.to_thread(request)

    async def test_routing_sync_async_and_types(self):
        app = HutaoAPI()

        @app.get("/items/{item_id}")
        async def get_item(item_id: int, active: bool, tag: str = "默认"):
            return {"item": item_id, "active": active, "tag": tag}

        @app.get("/items/latest")
        def latest():
            return {"item": "latest"}

        @app.post("/items/{item_id}", status_code=201)
        async def create(item_id: int, request: Request):
            return [request.method, item_id, await request.json(), request.headers["X-Sample"]]

        async with app.listen(port=0) as port:
            status, headers, data = await self.call(
                port, "GET", "/items/42?active=yes&tag=%E8%83%A1%E6%A1%83"
            )
            self.assertEqual(status, 200)
            self.assertEqual(headers["content-type"], "application/json")
            self.assertEqual(json.loads(data), {"item": 42, "active": True, "tag": "胡桃"})
            self.assertEqual((await self.call(port, "HEAD", "/items/42?active=no"))[2], b"")
            self.assertEqual(json.loads((await self.call(port, "GET", "/items/latest"))[2]),
                             {"item": "latest"})
            status, _, data = await self.call(port, "POST", "/items/2", b'{"name":"test"}')
            self.assertEqual((status, json.loads(data)), (201, ["POST", 2, {"name": "test"}, "test"]))
            self.assertEqual((await self.call(port, "GET", "/items/bad?active=yes"))[0], 422)
            self.assertEqual((await self.call(port, "GET", "/items/2?active=bad"))[0], 422)
            self.assertEqual((await self.call(port, "GET", "/items/2"))[0], 422)
            self.assertEqual((await self.call(port, "GET", "/missing"))[0], 404)
            self.assertEqual((await self.call(port, "PUT", "/items/2"))[0], 405)

    async def test_errors_payload_limit_and_restart(self):
        app = HutaoAPI(max_body_bytes=32)

        @app.post("/echo")
        async def echo(request: Request):
            return await request.json()

        @app.get("/problem")
        async def problem():
            raise HTTPException(409, "conflict")

        @app.get("/error")
        async def error():
            raise RuntimeError("private details")

        @app.get("/empty", status_code=204)
        async def empty():
            return None

        async with app.listen(port=0) as port:
            status, _, data = await self.call(port, "GET", "/problem")
            self.assertEqual((status, json.loads(data)), (409, {"detail": "conflict"}))
            self.assertEqual((await self.call(port, "POST", "/echo", b"{"))[0], 400)
            self.assertEqual((await self.call(port, "POST", "/echo", b"x" * 33))[0], 413)
            with self.assertLogs("hutaoapi", level="ERROR"):
                status, _, data = await self.call(port, "GET", "/error")
            self.assertEqual((status, json.loads(data)), (500, {"detail": "Internal Server Error"}))
            status, _, data = await self.call(port, "GET", "/empty")
            self.assertEqual((status, data), (204, b""))

        async with app.listen(port=port) as restarted:
            self.assertEqual(restarted, port)
            self.assertEqual((await self.call(port, "GET", "/problem"))[0], 409)

    async def test_async_requests_share_the_running_python_loop(self):
        app = HutaoAPI()
        waiting = asyncio.Event()
        release = asyncio.Event()
        main_loop = asyncio.get_running_loop()

        @app.get("/wait")
        async def wait():
            waiting.set()
            await release.wait()
            return asyncio.get_running_loop() is main_loop

        @app.get("/release")
        async def finish():
            release.set()
            return True

        async with app.listen(port=0) as port:
            pending = asyncio.create_task(self.call(port, "GET", "/wait"))
            try:
                await asyncio.wait_for(waiting.wait(), timeout=2)
                self.assertEqual((await self.call(port, "GET", "/release"))[0], 200)
                self.assertTrue(json.loads((await pending)[2]))
            finally:
                release.set()
                await pending

    def test_rejects_invalid_registration(self):
        app = HutaoAPI()
        handler = lambda: None
        app.get("/items/{item_id}")(handler)
        with self.assertRaises(ValueError):
            app.get("/items/{item_id}")(handler)
        with self.assertRaises(ValueError):
            app.post("/items/{other_name}")(handler)
        with self.assertRaises(ValueError):
            app.get("/items/{broken")(handler)
        with self.assertRaises(ValueError):
            app.route("CONNECT", "/items")

        async def invalid_handler(value: list):
            return value

        with self.assertRaises(TypeError):
            app.get("/invalid")(invalid_handler)

    async def test_burst_and_response_metadata(self):
        app = HutaoAPI()

        @app.get("/batch/{number}")
        async def batch(number: int, response: Response, label: str | None = None):
            response.headers["X-Route"] = "batch"
            response.status_code = 201
            await asyncio.sleep(0)
            return {"number": number, "label": label}

        async with app.listen(port=0) as port:
            results = await asyncio.gather(*(self.call(port, "GET", f"/batch/{n}") for n in range(32)))
        for number, (status, headers, body) in enumerate(results):
            self.assertEqual((status, headers["x-route"]), (201, "batch"))
            self.assertEqual(json.loads(body), {"number": number, "label": None})

    async def test_sync_concurrency_is_bounded(self):
        with self.assertRaises(ValueError):
            HutaoAPI(sync_concurrency=0)
        app = HutaoAPI(sync_concurrency=2)
        lock = threading.Lock()
        running = peak = 0

        @app.get("/sync")
        def handler():
            nonlocal running, peak
            with lock:
                running += 1
                peak = max(peak, running)
            time.sleep(0.025)
            with lock:
                running -= 1
            return True

        async with app.listen(port=0) as port:
            results = await asyncio.gather(*(self.call(port, "GET", "/sync") for _ in range(12)))
        self.assertTrue(all(status == 200 for status, _, _ in results))
        self.assertEqual(peak, 2)

    @unittest.skipUnless(importlib.util.find_spec("pydantic"), "optional Pydantic support")
    async def test_pydantic_body_and_response_model(self):
        from pydantic import BaseModel, Field

        class Item(BaseModel):
            name: str = Field(min_length=2)

        app = HutaoAPI()

        @app.post("/items", response_model=Item, status_code=201)
        async def create(body: Item):
            return {"name": body.name, "internal": "filtered out"}

        async with app.listen(port=0) as port:
            status, _, body = await self.call(port, "POST", "/items", b'{"name":"test"}')
            self.assertEqual((status, json.loads(body)), (201, {"name": "test"}))
            status, _, body = await self.call(port, "POST", "/items", b'{"name":"x"}')
            self.assertEqual(status, 422)
            self.assertEqual(json.loads(body)["detail"][0]["loc"], ["body", "name"])
