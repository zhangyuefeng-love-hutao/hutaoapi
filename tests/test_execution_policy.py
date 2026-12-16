import asyncio
import http.client
import json
import threading
import unittest
from contextlib import closing

from hutaoapi import Depends, File, HutaoAPI, Request, UploadFile


async def exchange(port, method, path, body=None, *, chunked=False):
    def call():
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=4)) as connection:
            connection.request(method, path, body, encode_chunked=chunked)
            response = connection.getresponse()
            return response.status, response.read()
    return await asyncio.to_thread(call)


async def expect_rejection(port, path, framing):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(f"POST {path} HTTP/1.1\r\nHost: localhost\r\n{framing}\r\n"
                     "Expect: 100-continue\r\nConnection: close\r\n\r\n".encode("ascii"))
        await writer.drain()
        line = await asyncio.wait_for(reader.readline(), 4)
        return int(line.split()[1])
    finally:
        writer.close()
        await writer.wait_closed()


class ExecutionPolicyTests(unittest.IsolatedAsyncioTestCase):
    async def test_shared_upload_staging_budget_spools_then_recovers(self):
        app = HutaoAPI(spool_threshold=32 << 10, max_upload_buffer_bytes_in_flight=24 << 10)
        entered = asyncio.Event()
        release = asyncio.Event()

        @app.post("/upload")
        async def upload(hold: bool = False, file: UploadFile = File(...)):
            rolled = file.file.rolled
            if hold:
                entered.set()
                await release.wait()
            return {"rolled": rolled, "size": len(await file.read())}

        content = (b'--sample\r\nContent-Disposition: form-data; name="file"; filename="small.bin"\r\n'
                   b"\r\n" + b"x" * (20 << 10) + b"\r\n--sample--\r\n")

        def send(port, path):
            with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=4)) as connection:
                connection.request("POST", path, content,
                                   {"Content-Type": "multipart/form-data; boundary=sample"})
                response = connection.getresponse()
                return response.status, json.loads(response.read())

        async with app.listen(port=0) as port:
            first = asyncio.create_task(asyncio.to_thread(send, port, "/upload?hold=true"))
            try:
                await asyncio.wait_for(entered.wait(), 2)
                self.assertEqual(await asyncio.to_thread(send, port, "/upload"),
                                 (200, {"rolled": True, "size": 20 << 10}))
            finally:
                release.set()
            self.assertEqual(await first, (200, {"rolled": False, "size": 20 << 10}))
            for _ in range(20):
                status, result = await asyncio.to_thread(send, port, "/upload")
                if not result["rolled"]:
                    break
            self.assertEqual((status, result), (200, {"rolled": False, "size": 20 << 10}))

    async def test_timeout_cancels_async_handler_and_recovers_capacity(self):
        app = HutaoAPI(request_timeout=0.12, max_in_flight=1)
        cancelled = asyncio.Event()

        @app.get("/wait")
        async def wait():
            try:
                await asyncio.sleep(10)
            finally:
                cancelled.set()

        @app.get("/work")
        async def work():
            return {"ok": True}

        async with app.listen(port=0) as port:
            self.assertEqual((await exchange(port, "GET", "/wait"))[0], 504)
            await asyncio.wait_for(cancelled.wait(), 2)
            self.assertEqual((await exchange(port, "GET", "/work"))[0], 200)

    async def test_timed_out_sync_work_holds_its_request_and_worker_slots(self):
        app = HutaoAPI(request_timeout=0.15, max_in_flight=2, sync_concurrency=1, metrics_url="/metrics")
        release = threading.Event()
        finished = threading.Event()
        entered = []

        @app.get("/work/{number}")
        def work(number: int):
            entered.append(number)
            if number == 1:
                release.wait(3)
                finished.set()
            return {"number": number}

        app.add_json_route("/health", {"ok": True})
        async with app.listen(port=0) as port:
            try:
                self.assertEqual((await exchange(port, "GET", "/work/1"))[0], 504)
                self.assertFalse(finished.is_set())
                second = asyncio.create_task(exchange(port, "GET", "/work/2"))
                await asyncio.sleep(0.04)
                self.assertEqual((await exchange(port, "GET", "/work/3"))[0], 503)
                self.assertEqual((await exchange(port, "GET", "/health"))[0], 200)
                self.assertEqual((await second)[0], 504)
                self.assertEqual(entered, [1])
                _, metrics = await exchange(port, "GET", "/metrics")
                self.assertIn(b'route="/work/{number}",stage="sync"} 1', metrics)
                self.assertIn(b'route="/work/{number}",stage="bridge"} 2', metrics)
                self.assertNotIn(b'route="/work/1"', metrics)
            finally:
                release.set()
            self.assertTrue(await asyncio.to_thread(finished.wait, 2))
            for _ in range(25):
                status, _ = await exchange(port, "GET", "/work/4")
                if status == 200:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(status, 200)

    async def test_disconnect_notifies_running_handler(self):
        app = HutaoAPI(cancel_on_disconnect=True, metrics_url="/metrics")
        entered = asyncio.Event()
        cancelled = asyncio.Event()

        @app.get("/wait")
        async def wait():
            entered.set()
            try:
                await asyncio.sleep(10)
            finally:
                cancelled.set()

        async with app.listen(port=0) as port:
            _, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET /wait HTTP/1.1\r\nHost: localhost\r\n\r\n")
            await writer.drain()
            await asyncio.wait_for(entered.wait(), 2)
            writer.transport.abort()
            await asyncio.wait_for(cancelled.wait(), 2)
            _, metrics = await exchange(port, "GET", "/metrics")
            self.assertIn(b"hutaoapi_http_requests_in_flight 0\n", metrics)

    async def test_cancellation_during_sync_context_entry_runs_teardown(self):
        app = HutaoAPI(request_timeout=0.15, max_in_flight=1, sync_concurrency=1)
        entered = threading.Event()
        release = threading.Event()
        closed = threading.Event()
        calls = []

        def resource():
            try:
                entered.set()
                release.wait(3)
                yield "resource"
            finally:
                closed.set()

        @app.get("/work")
        async def work(item=Depends(resource)):
            calls.append(item)
            return {"ok": True}

        async with app.listen(port=0) as port:
            try:
                self.assertEqual((await exchange(port, "GET", "/work"))[0], 504)
                self.assertTrue(entered.is_set())
                self.assertFalse(closed.is_set())
                self.assertEqual((await exchange(port, "GET", "/work"))[0], 503)
            finally:
                release.set()
            self.assertTrue(await asyncio.to_thread(closed.wait, 2))
            self.assertEqual(calls, [])

    async def test_aggregate_body_budget_applies_before_reading_and_releases(self):
        app = HutaoAPI(max_body_bytes=4096, max_request_bytes_in_flight=6000)
        entered = asyncio.Event()
        release = asyncio.Event()

        @app.post("/hold")
        async def hold(request: Request):
            entered.set()
            await release.wait()
            return {"bytes": len(await request.body())}

        @app.post("/check")
        async def check(request: Request):
            return {"bytes": len(await request.body())}

        async with app.listen(port=0) as port:
            first = asyncio.create_task(exchange(port, "POST", "/hold", b"a" * 3000))
            try:
                await asyncio.wait_for(entered.wait(), 2)
                self.assertEqual(await expect_rejection(port, "/check", "Content-Length: 3500"), 503)
                self.assertEqual(await expect_rejection(port, "/check", "Transfer-Encoding: chunked"), 503)
                self.assertEqual((await exchange(port, "POST", "/check", b"tiny"))[0], 200)
                self.assertEqual(await expect_rejection(port, "/check", "Content-Length: 5000"), 413)
            finally:
                release.set()
                self.assertEqual((await first)[0], 200)
            self.assertEqual((await exchange(port, "POST", "/check", [b"foo", b"bar"], chunked=True))[0], 200)
