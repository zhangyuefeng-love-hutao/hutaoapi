import asyncio
import http.client
import importlib.util
import json
import unittest
from contextlib import closing
from typing import Annotated

from hutaoapi.rust import Cookie, File, Form, Header, HutaoAPI, Path, Query, UploadFile


def exchange(port, method, path, headers=None, body=None):
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as client:
        client.request(method, path, headers=headers or {}, body=body)
        reply = client.getresponse()
        return reply.status, reply.read()


class ParameterTests(unittest.IsolatedAsyncioTestCase):
    async def test_sync_query_can_use_internal_parameter_names(self):
        app = HutaoAPI(sync_concurrency=2)

        @app.get("/messages")
        def messages(limit: int = 20, func: str = "list"):
            return {"limit": limit, "func": func}

        async with app.listen(port=0) as port:
            status, data = await asyncio.to_thread(exchange, port, "GET", "/messages?limit=7&func=all")
            self.assertEqual((status, json.loads(data)), (200, {"limit": 7, "func": "all"}))

    @unittest.skipUnless(importlib.util.find_spec("pydantic"), "optional Pydantic")
    async def test_marked_types_and_openapi(self):
        app = HutaoAPI()

        @app.get("/items/{number}")
        async def item(value: Annotated[int, Path(alias="number", ge=2)],
                       key: Annotated[str, Query(alias="q", min_length=2, pattern="^[a-z]+$")],
                       x_token: str = Header(), session: str = Cookie()):
            return [value, key, x_token, session]

        async with app.listen(port=0) as port:
            headers = {"X-Token": "Secret", "Cookie": "session=test; other=x"}
            status, data = await asyncio.to_thread(exchange, port, "GET", "/items/5?q=h%65llo", headers)
            self.assertEqual((status, json.loads(data)), (200, [5, "hello", "Secret", "test"]))
            status, data = await asyncio.to_thread(exchange, port, "GET", "/items/1?q=a", headers)
            self.assertEqual((status, json.loads(data)["detail"][0]["loc"]), (422, ["path", "number"]))
            self.assertEqual(json.loads((await asyncio.to_thread(exchange, port, "GET", "/openapi.json"))[1])
                             ["paths"]["/items/{number}"]["get"]["parameters"][2]["name"], "x-token")

    async def test_streamed_multipart_and_cleanup(self):
        app = HutaoAPI(spool_threshold=16, max_upload_bytes=1024)
        captured = []

        @app.post("/upload")
        async def upload(name: str = Form(), file: UploadFile = File()):
            self.assertTrue(file.file.rolled)
            self.assertEqual(file.filename, "blob.bin")
            self.assertEqual(await file.read(3), b"abc")
            await file.seek(0)
            self.assertEqual(file.file.read(2), b"ab")
            captured.append(file)
            return [name, file.size]

        boundary = b"test-boundary"
        body = (b"--" + boundary + b"\r\nContent-Disposition: form-data; name=\"name\"\r\n\r\nhello\r\n"
                b"--" + boundary + b"\r\nContent-Disposition: form-data; name=\"file\"; filename=\"blob.bin\"\r\n"
                b"Content-Type: application/octet-stream\r\n\r\n" + b"abc" * 100 +
                b"\r\n--" + boundary + b"--\r\n")
        headers = {"Content-Type": "multipart/form-data; boundary=test-boundary"}
        async with app.listen(port=0) as port:
            status, data = await asyncio.to_thread(exchange, port, "POST", "/upload", headers, body)
            self.assertEqual((status, json.loads(data)), (200, ["hello", 300]))
            self.assertEqual((await asyncio.to_thread(exchange, port, "POST", "/upload", headers, b"x" * 1025))[0], 413)
            self.assertEqual((await asyncio.to_thread(exchange, port, "POST", "/upload",
                             {"Content-Type": "multipart/form-data"}, b"invalid"))[0], 400)
        with self.assertRaises(OSError):
            captured[0].file.read(1)

    async def test_urlencoded_form_and_small_upload_write(self):
        app = HutaoAPI(spool_threshold=12)

        @app.post("/form")
        async def form(name: Annotated[str, Form()]):
            return name

        @app.post("/file")
        async def mutate(file: UploadFile):
            self.assertFalse(file.file.rolled)
            self.assertEqual(await file.read(), b"ok")
            await file.write(b"x" * 12)
            self.assertTrue(file.file.rolled)
            return file.size

        async with app.listen(port=0) as port:
            status, data = await asyncio.to_thread(exchange, port, "POST", "/form",
                {"Content-Type": "application/x-www-form-urlencoded"}, b"name=hi+%E8%8C%B6")
            self.assertEqual((status, json.loads(data)), (200, "hi 茶"))
            status, data = await asyncio.to_thread(exchange, port, "POST", "/file",
                {"Content-Type": "multipart/form-data; boundary=b"},
                b'--b\r\nContent-Disposition: form-data; name="file"; filename="t"\r\n\r\nok\r\n--b--\r\n')
            self.assertEqual((status, json.loads(data)), (200, 14))
