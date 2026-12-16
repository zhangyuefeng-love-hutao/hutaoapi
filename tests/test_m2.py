import asyncio
import http.client
import tempfile
import unittest
from pathlib import Path

from hutaoapi.rust import HutaoAPI
from hutaoapi.rust.responses import FileResponse, RedirectResponse


def fetch(port, method, path, headers=None):
    with __import__("contextlib").closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as client:
        client.request(method, path, headers=headers or {})
        response = client.getresponse()
        return response.status, dict(response.getheaders()), response.read()


class ResponseTests(unittest.IsolatedAsyncioTestCase):
    async def test_conditional_and_partial_file(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "report.txt"
            path.write_bytes(b"0123456789" * 30_000)
            app = HutaoAPI()

            @app.get("/file")
            async def file():
                return FileResponse(path, filename="报告.txt")

            async with app.listen(port=0) as port:
                status, headers, body = await asyncio.to_thread(fetch, port, "GET", "/file")
                self.assertEqual((status, body), (200, path.read_bytes()))
                self.assertEqual(headers["content-length"], "300000")
                self.assertEqual(headers["content-type"], "text/plain")
                self.assertIn("filename*=UTF-8''", headers["content-disposition"])
                self.assertIn("GMT", headers["last-modified"])
                tag = headers["etag"]
                status, _, body = await asyncio.to_thread(fetch, port, "GET", "/file", {"If-None-Match": f"W/{tag}"})
                self.assertEqual((status, body), (304, b""))
                status, headers, body = await asyncio.to_thread(fetch, port, "GET", "/file", {"Range": "bytes=3-7"})
                self.assertEqual((status, headers["content-range"], body), (206, "bytes 3-7/300000", b"34567"))
                status, headers, body = await asyncio.to_thread(fetch, port, "HEAD", "/file", {"Range": "bytes=-3"})
                self.assertEqual((status, headers["content-length"], body), (206, "3", b""))
                status, headers, _ = await asyncio.to_thread(fetch, port, "GET", "/file", {"Range": "bytes=999999-"})
                self.assertEqual((status, headers["content-range"]), (416, "bytes */300000"))
                path.unlink()
                self.assertEqual((await asyncio.to_thread(fetch, port, "GET", "/file"))[0], 404)

    async def test_redirect_encodes_unsafe_characters(self):
        app = HutaoAPI()

        @app.get("/redirect")
        async def redirect():
            return RedirectResponse("/文 件\r\n", 308)

        async with app.listen(port=0) as port:
            status, headers, body = await asyncio.to_thread(fetch, port, "GET", "/redirect")
        self.assertEqual((status, headers["location"], body), (308, "/%E6%96%87%20%E4%BB%B6%0D%0A", b""))
