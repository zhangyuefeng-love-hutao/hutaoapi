import asyncio
import unittest
from contextlib import asynccontextmanager

from hutaoapi.rust import File, HutaoAPI, Request, StreamingResponse, UploadFile
from hutaoapi.rust.middleware.cors import CORSMiddleware

from test_features import read_http


class ASGITests(unittest.IsolatedAsyncioTestCase):
    async def request(self, app, path, *, method="GET", headers=(), chunks=(b"",), root="", state=None):
        sent = []
        incoming = asyncio.Queue()
        for i, chunk in enumerate(chunks):
            incoming.put_nowait({"type": "http.request", "body": chunk, "more_body": i < len(chunks) - 1})

        async def send(message):
            sent.append(message)

        await app({"type": "http", "method": method, "path": path, "raw_path": path.encode(),
                   "headers": list(headers), "root_path": root, "state": state or {}}, incoming.get, send)
        return sent[0], b"".join(message["body"] for message in sent[1:])

    async def test_lifespan_native_and_asgi_state(self):
        calls = []

        @asynccontextmanager
        async def lifespan(app):
            calls.append("start")
            yield {"token": "ready"}
            calls.append("stop")

        app = HutaoAPI(lifespan=lifespan)

        @app.get("/health")
        async def health(request: Request):
            return request.state.token

        async with app.listen(port=0) as port:
            status, _, body = await asyncio.to_thread(read_http, port, "/health")
            self.assertEqual((status, body), (200, b'"ready"'))
        events, sent = asyncio.Queue(), asyncio.Queue()
        state = {}
        task = asyncio.create_task(app({"type": "lifespan", "state": state}, events.get, sent.put))
        await events.put({"type": "lifespan.startup"})
        self.assertEqual((await sent.get())["type"], "lifespan.startup.complete")
        start, body = await self.request(app, "/proxy/health", root="/proxy", state=state)
        self.assertEqual((start["status"], body), (200, b'"ready"'))
        await events.put({"type": "lifespan.shutdown"})
        self.assertEqual((await sent.get())["type"], "lifespan.shutdown.complete")
        await task
        self.assertEqual(calls, ["start", "stop", "start", "stop"])

    async def test_startup_failure_never_listens_and_reports_asgi(self):
        @asynccontextmanager
        async def fail(app):
            raise LookupError("startup failed")
            yield

        app = HutaoAPI(lifespan=fail)
        with self.assertRaisesRegex(LookupError, "startup failed"):
            async with app.listen(port=0):
                self.fail("Listener opened after a failed startup")
        events, sent = asyncio.Queue(), asyncio.Queue()
        await events.put({"type": "lifespan.startup"})
        with self.assertRaises(LookupError):
            await app({"type": "lifespan", "state": {}}, events.get, sent.put)
        self.assertEqual(await sent.get(), {"type": "lifespan.startup.failed", "message": "startup failed"})

    async def test_fragmented_upload_cors_and_mount(self):
        app = HutaoAPI(spool_threshold=16)
        app.add_middleware(CORSMiddleware, allow_origins=["https://test"], allow_methods=["POST"])
        seen = []

        @app.post("/upload")
        async def upload(file: UploadFile = File()):
            seen.append(file)
            return {"size": file.size, "rolled": file.file.rolled}

        async def child(scope, receive, send):
            self.assertEqual((scope["root_path"], scope["path"]), ("/proxy/child", "/data"))
            self.assertTrue((await receive())["more_body"])
            self.assertEqual((await receive())["body"], b"tail")
            await send({"type": "http.response.start", "status": 204})
            await send({"type": "http.response.body", "body": b""})

        app.mount("/child", child)
        start, _ = await self.request(app, "/proxy/child/data", root="/proxy", chunks=(b"head", b"tail"))
        self.assertEqual(start["status"], 204)
        origin = (b"origin", b"https://test")
        start, _ = await self.request(app, "/missing", method="OPTIONS",
                                      headers=(origin, (b"access-control-request-method", b"POST")))
        self.assertEqual(start["status"], 200)
        self.assertEqual(dict(start["headers"])[b"access-control-allow-origin"], b"https://test")
        data = (b'--x\r\nContent-Disposition: form-data; name="file"; filename="f.txt"\r\n'
                b'Content-Type: text/plain\r\n\r\n' + b"a" * 1024 + b"\r\n--x--\r\n")
        start, body = await self.request(app, "/upload", method="POST",
                                         headers=(origin, (b"content-type", b"multipart/form-data; boundary=x")),
                                         chunks=tuple(data[i:i + 11] for i in range(0, len(data), 11)))
        self.assertEqual((start["status"], body), (200, b'{"size":1024,"rolled":true}'))
        self.assertEqual(dict(start["headers"])[b"access-control-allow-origin"], b"https://test")
        with self.assertRaises(OSError):
            seen[0].file.read(1)

    async def test_disconnect_closes_stream(self):
        app = HutaoAPI()
        closed, chunk_sent = asyncio.Event(), asyncio.Event()

        @app.get("/events")
        async def events():
            async def chunks():
                try:
                    yield b"event"
                    await asyncio.Future()
                finally:
                    closed.set()
            return StreamingResponse(chunks())

        incoming = asyncio.Queue()
        await incoming.put({"type": "http.request"})

        async def send(message):
            if message.get("body") == b"event":
                chunk_sent.set()

        task = asyncio.create_task(app({"type": "http", "method": "GET", "path": "/events"},
                                       incoming.get, send))
        await asyncio.wait_for(chunk_sent.wait(), 3)
        await incoming.put({"type": "http.disconnect"})
        await asyncio.wait_for(task, 3)
        self.assertTrue(closed.is_set())
