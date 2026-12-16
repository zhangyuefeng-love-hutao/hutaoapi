import unittest
from contextlib import asynccontextmanager
from unittest.mock import patch

from hutaoapi.rust import APIRouter, Depends, File, Form, Header, HutaoAPI, Security, SecurityScopes, UploadFile, WebSocket
from hutaoapi.rust.responses import EventSourceResponse
from hutaoapi.rust.testclient import TestClient


class ClientTests(unittest.TestCase):
    def test_overrides_apply_to_groups_security_and_nested_lifetimes(self):
        events = []

        @asynccontextmanager
        async def lifecycle(app):
            events.append("startup")
            try:
                yield {"ready": True}
            finally:
                events.append("shutdown")

        async def original():
            raise AssertionError("Original dependency ran")

        async def replacement():
            events.append("enter")
            try:
                yield "replacement"
            finally:
                events.append("exit")

        async def nested(scopes: SecurityScopes, value=Depends(original)):
            return [value, scopes.scopes]

        app = HutaoAPI(dependencies=[Depends(original)], lifespan=lifecycle)
        api = APIRouter(dependencies=[Depends(original)])

        @api.get("/check")
        async def route(value=Security(nested, scopes=["read"])):
            return value

        app.include_router(api, dependencies=[Depends(original)])
        app.dependency_overrides[original] = replacement
        with patch("hutaoapi.rust.native._native.start", side_effect=AssertionError("No socket")), TestClient(app) as client:
            reply = client.get("/check")
            self.assertEqual(reply.json(), ["replacement", ["read"]])
            self.assertEqual(events, ["startup", "enter", "enter", "exit", "exit"])
        self.assertEqual(events[-1], "shutdown")

    def test_methods_params_cookies_files_sse_and_websocket(self):
        app = HutaoAPI(spool_threshold=2)

        @app.post("/form")
        async def form(name: str = Form()):
            return name

        @app.post("/upload")
        async def upload(file: UploadFile = File()):
            return [file.filename, (await file.read()).decode()]

        @app.get("/params")
        async def params(q: int, x_example: str = Header()):
            return [q, x_example]

        @app.get("/events")
        async def events():
            return EventSourceResponse(["one", "two"])

        @app.websocket("/chat")
        async def chat(socket: WebSocket):
            await socket.accept("demo")
            await socket.send_json({"value": await socket.receive_text()})

        with TestClient(app, cookies={"theme": "dark"}) as client:
            self.assertEqual(client.post("/form", data={"name": "茶"}).json(), "茶")
            self.assertEqual(client.post("/upload", files={"file": ("demo.txt", b"hello")}).json(),
                             ["demo.txt", "hello"])
            self.assertEqual(client.get("/params", params={"q": 7}, headers={"X-Example": "bar"}).json(), [7, "bar"])
            self.assertEqual(client.delete("/params").status_code, 405)
            self.assertEqual(client.options("/missing").status_code, 404)
            with client.stream("GET", "/events") as response:
                self.assertEqual(list(response.iter_lines()), ["data: one", "", "data: two", ""])
            with client.websocket_connect("/chat", subprotocols=["demo"]) as socket:
                self.assertEqual(socket.accepted_subprotocol, "demo")
                socket.send_text("hello")
                self.assertEqual(socket.receive_json(), {"value": "hello"})
