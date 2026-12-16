import asyncio
import http.client
import importlib.util
import json
import unittest
from typing import Annotated

from hutaoapi.rust import Depends, FastAPI, HTTPException, WebSocket
from hutaoapi.rust.responses import EventSourceResponse, ServerSentEvent, StreamingResponse
from hutaoapi.rust.websockets import WebSocketDisconnect


def read_http(port, path, method="GET", payload=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
    try:
        connection.request(method, path, payload, {"Content-Type": "application/json"})
        response = connection.getresponse()
        return response.status, response.getheader("Content-Type"), response.read()
    finally:
        connection.close()


class FeatureTests(unittest.IsolatedAsyncioTestCase):
    async def test_structured_sse_matches_openapi_media_type(self):
        app = FastAPI()

        @app.get("/events", response_class=EventSourceResponse)
        async def events():
            return EventSourceResponse([ServerSentEvent("line1\nline2", event="note", id="7", retry=2000)])

        async with app.listen(port=0) as port:
            status, content_type, data = await asyncio.to_thread(read_http, port, "/events")
        self.assertEqual((status, content_type), (200, "text/event-stream"))
        self.assertEqual(data, b"event: note\nid: 7\nretry: 2000\ndata: line1\ndata: line2\n\n")
        self.assertIn("text/event-stream", app.openapi()["paths"]["/events"]["get"]["responses"]["200"]["content"])

    def test_bounded_loop_drains_an_active_burst(self):
        from hutaoapi import hutaoloop

        async def exercise():
            app = FastAPI(io_workers=2)

            @app.get("/test")
            async def endpoint():
                return {"ok": True}

            async with app.listen(port=0) as port:
                replies = await asyncio.gather(*(asyncio.to_thread(read_http, port, "/test") for _ in range(64)))
            self.assertTrue(all(reply == (200, "application/json", b'{"ok":true}') for reply in replies))

        hutaoloop.run(exercise(), batch_size=2)
    async def test_dependencies_cache_and_finalize(self):
        app = FastAPI()
        calls = []
        finished = asyncio.Event()

        async def step(offset: int = 1):
            calls.append(offset)
            return len(calls) + offset

        def resource(value=Depends(step)):
            calls.append("opened")
            try:
                yield value * 2
            finally:
                calls.append("closed")

        async def lifetime(value=Depends(resource)):
            try:
                yield value
            finally:
                finished.set()

        @app.get("/depends")
        async def endpoint(first: Annotated[int, Depends(step)], scoped=Depends(lifetime),
                           fresh=Depends(step, use_cache=False)):
            return [first, scoped, fresh]

        async with app.listen(port=0) as port:
            status, _, content = await asyncio.to_thread(read_http, port, "/depends?offset=4")
            self.assertEqual((status, json.loads(content)), (200, [5, 10, 7]))
            await asyncio.wait_for(finished.wait(), timeout=2)
        self.assertEqual(calls, [4, "opened", 4, "closed"])

    @unittest.skipUnless(importlib.util.find_spec("pydantic"), "optional Pydantic support")
    async def test_openapi_schema_and_docs(self):
        from pydantic import BaseModel

        class Tag(BaseModel):
            name: str

        class Item(BaseModel):
            tag: Tag

        app = FastAPI(title="Packet API", version="2")

        @app.post("/items/{number}", response_model=Item, tags=["items"])
        async def put(number: int, body: Item, verbose: bool = False):
            return body

        @app.get("/internal", include_in_schema=False)
        async def internal():
            return {}

        async with app.listen(port=0) as port:
            code, content_type, content = await asyncio.to_thread(read_http, port, "/openapi.json")
            self.assertEqual((code, content_type), (200, "application/json"))
            schema = json.loads(content)
            self.assertEqual(schema["info"]["title"], "Packet API")
            self.assertNotIn("/internal", schema["paths"])
            put = schema["paths"]["/items/{number}"]["post"]
            self.assertEqual([item["in"] for item in put["parameters"]], ["path", "query"])
            self.assertIn("components", schema)
            if importlib.util.find_spec("openapi_spec_validator"):
                from openapi_spec_validator import validate

                await asyncio.to_thread(validate, schema)
            code, content_type, content = await asyncio.to_thread(read_http, port, "/docs")
            self.assertEqual((code, content_type), (200, "text/html; charset=utf-8"))
            self.assertIn(b"/openapi.json", content)
            code, _, content = await asyncio.to_thread(
                read_http, port, "/items/7", "POST", b'{"tag":{"name":"demo"}}'
            )
            self.assertEqual((code, json.loads(content)), (200, {"tag": {"name": "demo"}}))

    async def test_stream_delivers_first_sse_event_before_producer_finishes(self):
        app = FastAPI()
        resume = asyncio.Event()
        finished = asyncio.Event()

        async def resource():
            try:
                yield "ready"
            finally:
                finished.set()

        @app.get("/events", response_class=StreamingResponse)
        async def events(value=Depends(resource)):
            async def produce():
                yield f"data: {value}\n\n"
                await resume.wait()
                yield b"data: done\n\n"

            return StreamingResponse(produce(), media_type="text/event-stream")

        async with app.listen(port=0) as port:
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
            try:
                await asyncio.to_thread(connection.request, "GET", "/events")
                response = await asyncio.to_thread(connection.getresponse)
                self.assertEqual(response.getheader("Content-Type"), "text/event-stream")
                self.assertEqual(await asyncio.to_thread(response.readline), b"data: ready\n")
                self.assertFalse(finished.is_set())
                resume.set()
                self.assertEqual(await asyncio.to_thread(response.read), b"\ndata: done\n\n")
                await asyncio.wait_for(finished.wait(), timeout=2)
            finally:
                resume.set()
                connection.close()

    async def test_listener_exit_cancels_open_stream(self):
        app = FastAPI()
        stream_closed = asyncio.Event()

        @app.get("/events")
        async def events():
            async def stream():
                try:
                    yield b"start\n"
                    await asyncio.Future()
                finally:
                    stream_closed.set()

            return StreamingResponse(stream())

        async with app.listen(port=0) as port:
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
            await asyncio.to_thread(connection.request, "GET", "/events")
            response = await asyncio.to_thread(connection.getresponse)
            self.assertEqual(await asyncio.to_thread(response.readline), b"start\n")
        connection.close()
        self.assertTrue(stream_closed.is_set())

    async def test_disconnection_cancels_open_stream(self):
        app = FastAPI()
        ended = asyncio.Event()

        @app.get("/events")
        async def events():
            async def stream():
                try:
                    yield b"start\n"
                    await asyncio.Future()
                finally:
                    ended.set()

            return StreamingResponse(stream())

        async with app.listen(port=0) as port:
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
            await asyncio.to_thread(connection.request, "GET", "/events")
            response = await asyncio.to_thread(connection.getresponse)
            self.assertEqual(await asyncio.to_thread(response.readline), b"start\n")
            response.close()
            connection.close()
            await asyncio.wait_for(ended.wait(), timeout=2)

    async def test_cached_json_route_with_native_io_workers(self):
        app = FastAPI(io_workers=2)
        content = {"name": "before"}
        app.add_json_route("/fixed", content, status_code=201)
        content["name"] = "after"
        async with app.listen(port=0) as port:
            responses = await asyncio.gather(*(asyncio.to_thread(read_http, port, "/fixed") for _ in range(32)))
            self.assertTrue(all(value == (201, "application/json", b'{"name":"before"}') for value in responses))
            self.assertEqual((await asyncio.to_thread(read_http, port, "/fixed", "HEAD"))[2], b"")

    async def test_admission_limit_sheds_overload_and_releases_slot(self):
        app = FastAPI(max_in_flight=1)
        entered = asyncio.Event()
        release = asyncio.Event()

        @app.get("/pending")
        async def pending():
            entered.set()
            await release.wait()
            return {"ok": True}

        app.add_json_route("/health", {"status": "ok"})
        async with app.listen(port=0) as port:
            first = asyncio.create_task(asyncio.to_thread(read_http, port, "/pending"))
            try:
                await asyncio.wait_for(entered.wait(), timeout=2)
                self.assertEqual((await asyncio.to_thread(read_http, port, "/pending"))[0], 503)
                self.assertEqual((await asyncio.to_thread(read_http, port, "/health"))[0], 200)
            finally:
                release.set()
                self.assertEqual((await first)[0], 200)
            self.assertEqual((await asyncio.to_thread(read_http, port, "/pending"))[0], 200)

    @unittest.skipUnless(importlib.util.find_spec("websockets"), "optional WebSocket test client")
    async def test_websocket_echo_and_close(self):
        from websockets.asyncio.client import connect
        from websockets.exceptions import ConnectionClosedOK, InvalidStatus

        app = FastAPI()
        ended = asyncio.Event()

        @app.websocket("/echo/{client_id}")
        async def echo(socket: WebSocket, client_id: int, ping: str = "ping"):
            await socket.accept(subprotocol="test")
            await socket.send_json({"id": client_id, "ping": ping})
            messages = socket.iter_text()
            await socket.send_text(await anext(messages))
            await messages.aclose()
            await socket.send_bytes(await socket.receive_bytes())
            try:
                await socket.receive_json()
            except WebSocketDisconnect as error:
                if error.code == 1000:
                    ended.set()

        @app.websocket("/denied")
        async def denied(socket: WebSocket):
            raise HTTPException(403, "No access")

        @app.websocket("/close")
        async def close(socket: WebSocket):
            await socket.accept()
            await socket.close(code=1000, reason="finished")

        async with app.listen(port=0) as port:
            async with connect(f"ws://127.0.0.1:{port}/echo/7?ping=yes", subprotocols=["test"]) as client:
                self.assertEqual(client.subprotocol, "test")
                self.assertEqual(json.loads(await client.recv()), {"id": 7, "ping": "yes"})
                await client.send("hello")
                self.assertEqual(await client.recv(), "hello")
                await client.send(b"bytes")
                self.assertEqual(await client.recv(), b"bytes")
            await asyncio.wait_for(ended.wait(), timeout=2)
            with self.assertRaises(InvalidStatus) as error:
                await connect(f"ws://127.0.0.1:{port}/denied")
            self.assertEqual(error.exception.response.status_code, 403)
            async with connect(f"ws://127.0.0.1:{port}/close") as client:
                with self.assertRaises(ConnectionClosedOK) as closed:
                    await client.recv()
                self.assertEqual(closed.exception.rcvd.reason, "finished")
