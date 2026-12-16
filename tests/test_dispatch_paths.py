import asyncio
from contextvars import ContextVar
import http.client
import json
import threading
import unittest
from unittest.mock import patch

from hutaoapi import BackgroundTasks, HutaoAPI, Request, Response, StreamingResponse
from hutaoapi.rust import _native


def call(port, path, body=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
    try:
        conn.request("GET" if body is None else "POST", path, body)
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


class DispatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_worker_response_and_continuations(self):
        app = HutaoAPI()
        owner = threading.get_ident()
        context = ContextVar("value", default="base")
        finished = asyncio.Event()

        @app.get("/simple")
        def simple():
            before = context.get()
            context.set("local")
            return {"in_pool": owner != threading.get_ident(), "before": before}

        @app.get("/done")
        def done():
            tasks = BackgroundTasks()

            async def complete():
                finished.set()

            tasks.add_task(complete)
            return Response("done", status_code=202, background=tasks)

        @app.get("/stream")
        def stream():
            return StreamingResponse(iter([b"one", b"two"]))

        @app.get("/error")
        def error():
            raise ValueError("internal")

        @app.exception_handler(ValueError)
        async def recover(request, exc):
            return Response(request.path, status_code=409)

        async with app.listen(port=0) as port:
            for _ in range(3):
                status, data = await asyncio.to_thread(call, port, "/simple")
                self.assertEqual((status, json.loads(data)), (200, {"in_pool": True, "before": "base"}))
            self.assertEqual(await asyncio.to_thread(call, port, "/done"), (202, b"done"))
            await asyncio.wait_for(finished.wait(), 2)
            self.assertEqual(await asyncio.to_thread(call, port, "/stream"), (200, b"onetwo"))
            self.assertEqual(await asyncio.to_thread(call, port, "/error"), (409, b"/error"))

    async def test_controlled_execution_keeps_limits(self):
        for settings in ({"sync_concurrency": 1}, {"max_in_flight": 2}, {"cancel_on_disconnect": True},
                         {"metrics_url": "/metrics"}, {"request_timeout": 3}):
            app = HutaoAPI(**settings)

            @app.get("/sync")
            def sync():
                return [1, 2]

            with patch("hutaoapi.rust._app._install_direct_workers") as install:
                async with app.listen(port=0) as port:
                    self.assertEqual(await asyncio.to_thread(call, port, "/sync"), (200, b"[1,2]"))
                install.assert_not_called()

    async def test_json_request_lifetime_and_raw_binding(self):
        app = HutaoAPI()
        value = {"key": [True, None, [], 2 ** 73, "汉字", -0.125]}
        raw = json.dumps(value).encode()

        @app.post("/request/{key}")
        async def request_only(*, incoming: Request):
            decoded = await incoming.json()
            self.assertNotIn("_body", incoming.__dict__)
            self.assertIs(incoming.app, app)
            self.assertEqual(incoming.client.host, "127.0.0.1")
            self.assertEqual(incoming.path_params["key"], "abc")
            self.assertEqual(await incoming.body(), raw)
            decoded.clear()
            return await incoming.json()

        @app.post("/dict")
        async def raw_dict(payload: dict):
            return payload

        async with app.listen(port=0) as port:
            for path in ("/request/abc", "/dict"):
                status, body = await asyncio.to_thread(call, port, path, raw)
                self.assertEqual((status, json.loads(body)), (200, value))
            for path, code in (("/request/abc", 400), ("/dict", 422)):
                for malformed in (b"", b"{}1", b"[0,]"):
                    self.assertEqual((await asyncio.to_thread(call, port, path, malformed))[0], code)

    def test_shared_decoder(self):
        for raw in (b'[]', b'{"a":1,"a":2}', b'[1,2,3]', b'\xef\xbb\xbf[{}]'):
            job = _native.local_request("POST", "/", "", [], [], raw)
            self.assertEqual(job.decode_json(), json.loads(raw))
            self.assertEqual(job.decode_json(), _native.json_loads(raw))
            self.assertEqual(job.body(), raw)
            self.assertIsNone(job.client())
