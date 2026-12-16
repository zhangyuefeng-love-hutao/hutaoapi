import asyncio
import importlib.util
import json
import unittest

from hutaoapi.rust import APIRouter, Depends, HutaoAPI, RedirectResponse, Request, WebSocket
from test_features import read_http
from test_m2 import fetch


class RoutingTests(unittest.IsolatedAsyncioTestCase):
    async def test_default_response_class_and_direct_openapi_cache(self):
        router = APIRouter(default_response_class=RedirectResponse)

        @router.get("/old")
        async def old():
            return "/new"

        app = HutaoAPI()
        schema = app.openapi()
        self.assertIs(app.openapi(), schema)
        app.include_router(router)
        self.assertIsNot(app.openapi(), schema)
        async with app.listen(port=0) as port:
            status, headers, body = await asyncio.to_thread(fetch, port, "GET", "/old")
            self.assertEqual((status, headers["location"], body), (307, "/new", b""))

    async def test_nested_router_dependencies_metadata_and_schema_refresh(self):
        calls = []

        async def audit():
            calls.append("audit")

        nested = APIRouter(prefix="/items", tags=["items"], dependencies=[Depends(audit)],
                           responses={403: {"description": "Forbidden"}})

        @nested.get("/{number}")
        async def item(number: int):
            return {"number": number}

        api = APIRouter(prefix="/api", tags=["api"])
        api.include_router(nested)
        app = HutaoAPI()
        app.include_router(api, prefix="/v1")

        async with app.listen(port=0) as port:
            status, _, body = await asyncio.to_thread(read_http, port, "/v1/api/items/12")
            self.assertEqual((status, json.loads(body)), (200, {"number": 12}))
            self.assertEqual(calls, ["audit"])
            _, _, schema = await asyncio.to_thread(read_http, port, "/openapi.json")
            operation = json.loads(schema)["paths"]["/v1/api/items/{number}"]["get"]
            self.assertEqual(operation["tags"], ["api", "items"])
            self.assertEqual(operation["responses"]["403"]["description"], "Forbidden")
            app.get("/later")(audit)
            _, _, schema = await asyncio.to_thread(read_http, port, "/openapi.json")
            self.assertIn("/later", json.loads(schema)["paths"])

    async def test_native_and_asgi_mounts_strip_prefix(self):
        child = HutaoAPI()

        @child.get("/items/{number}")
        async def native(number: int, request: Request):
            return [number, request.path, request.root_path]

        async def generic(scope, receive, send):
            request = await receive()
            body = json.dumps([scope["root_path"], scope["path"], scope["query_string"].decode(),
                               request["body"].decode()]).encode()
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-type", b"application/json")]})
            await send({"type": "http.response.body", "body": body[:6], "more_body": True})
            await send({"type": "http.response.body", "body": body[6:]})

        app = HutaoAPI()
        app.mount("/native", child, "child")
        app.mount("/native/other", generic)
        async with app.listen(port=0) as port:
            status, _, body = await asyncio.to_thread(read_http, port, "/native/items/7")
            self.assertEqual((status, json.loads(body)), (200, [7, "/items/7", "/native"]))
            status, _, body = await asyncio.to_thread(read_http, port, "/native/other/u%20s?a=1", "POST", b"body")
            self.assertEqual((status, json.loads(body)), (200, ["/native/other", "/u s", "a=1", "body"]))
        with self.assertRaises(ValueError):
            child.mount("/cycle", app)

    @unittest.skipUnless(importlib.util.find_spec("websockets"), "optional WebSocket test client")
    async def test_protocol_trees_resolve_overlapping_patterns(self):
        from websockets.asyncio.client import connect

        app = HutaoAPI()

        @app.get("/chat")
        async def http():
            return "http"

        @app.websocket("/chat")
        async def websocket(socket: WebSocket):
            await socket.accept()
            await socket.send_text("socket")

        @app.get("/elsewhere")
        async def other():
            return "elsewhere"

        @app.websocket("/{room}")
        async def room(socket: WebSocket, room: str):
            await socket.accept()
            await socket.send_text(room)

        async with app.listen(port=0) as port:
            status, _, body = await asyncio.to_thread(read_http, port, "/chat")
            self.assertEqual((status, json.loads(body)), (200, "http"))
            async with connect(f"ws://127.0.0.1:{port}/chat") as ws:
                self.assertEqual(await ws.recv(), "socket")
            async with connect(f"ws://127.0.0.1:{port}/elsewhere") as ws:
                self.assertEqual(await ws.recv(), "elsewhere")
