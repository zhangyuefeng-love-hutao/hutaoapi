import asyncio
import gzip
import http.client
import unittest
from contextlib import closing

from hutaoapi import GZipMiddleware, HutaoAPI, Response, StreamingResponse


class ResponseStreamingTests(unittest.IsolatedAsyncioTestCase):
    async def test_gzip_preserves_large_and_partial_responses(self):
        app = HutaoAPI()
        app.add_middleware(GZipMiddleware)
        large = b"x" * (33 * 1024 * 1024)
        medium = b"y" * (512 * 1024)

        @app.get("/large")
        async def download():
            return Response(large, media_type="application/octet-stream")

        @app.get("/medium")
        async def compressible():
            return Response(medium, media_type="application/octet-stream")

        @app.get("/range")
        async def partial():
            return Response(medium, status_code=206, media_type="application/octet-stream",
                            headers={"Content-Range": f"bytes 0-{len(medium) - 1}/{len(large)}"})

        def exchange(port, path):
            with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=6)) as connection:
                connection.request("GET", path, headers={"Accept-Encoding": "gzip"})
                reply = connection.getresponse()
                return reply.status, reply.getheader("Content-Encoding"), reply.getheader("Content-Range"), reply.read()

        async with app.listen(port=0) as port:
            self.assertEqual(await asyncio.to_thread(exchange, port, "/large"), (200, None, None, large))
            status, encoding, _, compressed = await asyncio.to_thread(exchange, port, "/medium")
            self.assertEqual((status, encoding, gzip.decompress(compressed)), (200, "gzip", medium))
            status, encoding, content_range, payload = await asyncio.to_thread(exchange, port, "/range")
            self.assertEqual((status, encoding, content_range, payload),
                             (206, None, f"bytes 0-{len(medium) - 1}/{len(large)}", medium))

    async def test_gzip_allows_unknown_size_stream_to_deliver_before_eof(self):
        app = HutaoAPI()
        app.add_middleware(GZipMiddleware, minimum_size=1)
        release = asyncio.Event()
        loop = asyncio.get_running_loop()

        async def chunks():
            yield b"first"
            await release.wait()
            yield b"second"

        @app.get("/stream")
        async def stream():
            return StreamingResponse(chunks(), media_type="text/plain")

        def exchange(port):
            with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=3)) as connection:
                connection.request("GET", "/stream", headers={"Accept-Encoding": "gzip"})
                reply = connection.getresponse()
                first = reply.read(5)
                loop.call_soon_threadsafe(release.set)
                return reply.status, reply.getheader("Content-Encoding"), first, reply.read()

        async with app.listen(port=0) as port:
            try:
                self.assertEqual(await asyncio.to_thread(exchange, port), (200, None, b"first", b"second"))
            finally:
                release.set()
