"""Transparent native GET and WebSocket waiter contracts."""

import asyncio
import http.client
import importlib.util
import json
import unittest
from unittest.mock import patch

from hutaoapi import Depends, HutaoAPI, WebSocket
from hutaoapi.rust import _native
from hutaoapi.rust._literal import literal_bytes, literal_plans


def get(port, path, body=None, *, chunked=False):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        conn.request("GET", path, body=body, encode_chunked=chunked)
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


class TransparentPlans(unittest.IsolatedAsyncioTestCase):
    async def test_literal_detection_does_not_execute_endpoints(self):
        app = HutaoAPI()
        calls = []

        @app.get("/constant")
        async def constant():
            return {"ok": True, "n": 7, "name": "雪", "extra": None}

        async def check():
            calls.append("check")

        @app.get("/depends", dependencies=[Depends(check)])
        async def protected():
            return {"ok": True}

        @app.get("/dynamic")
        async def dynamic():
            calls.append("request")
            return {"count": len(calls)}

        @app.get("/arg")
        async def argument(x: int):
            return {"ok": True}

        @app.get("/nested")
        async def nested():
            return {"ok": []}

        self.assertIsNone(literal_bytes(dynamic))
        self.assertIsNone(literal_bytes(nested))
        native = app._native_routes()[0]
        plans = literal_plans(native) or []
        self.assertEqual([native[i][0][1] for i, _ in plans], ["/constant"])
        self.assertEqual(calls, [])
        async with app.listen(port=0) as port:
            status, body = await asyncio.to_thread(get, port, "/constant")
            self.assertEqual((status, body), (200, literal_bytes(constant)))
            self.assertEqual((await asyncio.to_thread(get, port, "/arg"))[0], 422)
            self.assertEqual((await asyncio.to_thread(get, port, "/depends"))[0], 200)
            _, body = await asyncio.to_thread(get, port, "/dynamic")
            self.assertEqual(json.loads(body), {"count": 2})
            self.assertEqual(calls, ["check", "request"])

    async def test_body_limits_and_handler_replacement(self):
        app = HutaoAPI(max_body_bytes=4)

        @app.get("/public")
        async def public():
            return {"v": 1}

        async def replaced():
            return {"v": 2}

        async with app.listen(port=0) as port:
            for data, chunked in ((b"12345", False), (iter([b"123", b"45"]), True)):
                status, _ = await asyncio.to_thread(get, port, "/public", data, chunked=chunked)
                self.assertEqual(status, 413)
            public.__code__ = replaced.__code__
            await asyncio.sleep(0.7)
            status, body = await asyncio.to_thread(get, port, "/public")
            self.assertEqual((status, json.loads(body)), (200, {"v": 2}))

    async def test_managed_routes_and_middleware_stay_on_dispatch(self):
        for kwargs in ({"max_in_flight": 2}, {"metrics_url": "/metrics"},
                       {"request_timeout": 1}, {"cancel_on_disconnect": True}, {}):
            app = HutaoAPI(**kwargs)
            seen = []

            @app.get("/public")
            async def public():
                return {"v": 1}

            if not kwargs:
                @app.middleware("http")
                async def audit(request, call_next):
                    seen.append(True)
                    return await call_next(request)

            with patch.object(_native, "start", wraps=_native.start) as start:
                async with app.listen(port=0) as port:
                    self.assertFalse(start.call_args.args[-1])
                    self.assertEqual((await asyncio.to_thread(get, port, "/public"))[0], 200)
            if not kwargs:
                self.assertEqual(len(seen), 1)

    @unittest.skipUnless(importlib.util.find_spec("websockets"), "optional WebSocket client")
    async def test_waiter_cancellation_does_not_lose_next_frame(self):
        from websockets.asyncio.client import connect
        app = HutaoAPI()

        @app.websocket("/socket")
        async def echo(socket: WebSocket):
            await socket.accept()
            waiter = asyncio.create_task(socket.receive_text())
            await asyncio.sleep(0)
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
            await socket.send_text("ready")
            await socket.send_text(await socket.receive_text())

        async with app.listen(port=0) as port:
            async with connect(f"ws://127.0.0.1:{port}/socket") as client:
                self.assertEqual(await asyncio.wait_for(client.recv(), 3), "ready")
                await client.send("next")
                self.assertEqual(await asyncio.wait_for(client.recv(), 3), "next")
