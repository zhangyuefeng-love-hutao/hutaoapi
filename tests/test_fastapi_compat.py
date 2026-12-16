import asyncio
import http.client
import importlib.util
import json
import subprocess
import sys
import unittest
from contextlib import closing

from hutaoapi import APIRouter, FastAPI, HutaoAPI, TestClient


class NativeContractTests(unittest.IsolatedAsyncioTestCase):
    async def test_asgi_transport_keeps_raw_and_repeated_response_headers(self):
        app = HutaoAPI()

        async def mounted(scope, receive, send):
            await receive()
            await send({"type": "http.response.start", "status": 200, "headers": [
                (b"x-label", b"caf\xe9"), (b"set-cookie", b"left=1"), (b"set-cookie", b"right=2"),
            ]})
            await send({"type": "http.response.body", "more_body": True, "body": b"piece-"})
            await send({"type": "http.response.body", "body": b"two"})

        app.mount_asgi("/ext", mounted)

        def request(port):
            with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as connection:
                connection.request("GET", "/ext")
                result = connection.getresponse()
                return (result.status, result.read(), result.getheader("content-type"), result.getheader("x-label"),
                        [value for name, value in result.getheaders() if name.lower() == "set-cookie"])

        async with app.listen(port=0) as port:
            result = await asyncio.to_thread(request, port)
        self.assertEqual(result, (200, b"piece-two", None, "café", ["left=1", "right=2"]))

    async def test_operation_id_uses_route_names_and_the_final_prefix(self):
        app = HutaoAPI()
        router = APIRouter(prefix="/items")

        @router.get("/{item_id}", name="get-item")
        async def get(item_id: int):
            return {"id": item_id}

        @router.delete("/{item_id}", operation_id="removeItem")
        async def remove(item_id: int):
            return {"id": item_id}

        app.include_module(router, prefix="/api/v1")
        operations = app.openapi()["paths"]["/api/v1/items/{item_id}"]
        self.assertEqual(operations["get"]["operationId"], "get_item_api_v1_items__item_id__get")
        self.assertEqual(operations["delete"]["operationId"], "removeItem")


class NativeImportTests(unittest.TestCase):
    def test_core_import_defers_optional_modules(self):
        source = """
import sys

class BlockUpstream:
    def find_spec(self, name, path=None, target=None):
        if name.split('.')[0] in {'fastapi', 'starlette'}:
            raise AssertionError(f'Native import attempted to load {name}')

sys.meta_path.insert(0, BlockUpstream())
import hutaoapi
from hutaoapi import APIRouter, FastAPI, TestClient

router = APIRouter()
app = FastAPI()

@router.get('/items/{item_id}')
async def item(item_id: int):
    return {'item_id': item_id}

app.include_router(router)
with TestClient(app) as client:
    assert client.get('/items/1').json() == {'item_id': 1}
    assert client.get('/items/x').json()['detail'][0]['loc'] == ['path', 'item_id']
assert not {'fastapi', 'starlette', 'hutaoapi.database', 'sqlite3'} & set(sys.modules)
assert 'ReadPool' in dir(hutaoapi)
assert hutaoapi.ReadPool.__module__ == 'hutaoapi.database'
"""
        subprocess.run([sys.executable, "-c", source], check=True)


@unittest.skipUnless(all(importlib.util.find_spec(name) for name in ("fastapi", "httpx", "python_multipart")),
                     "optional upstream FastAPI fixtures")
class UpstreamOutputTests(unittest.TestCase):
    def test_native_response_and_openapi_match_upstream_example(self):
        import fastapi
        from fastapi.testclient import TestClient as UpstreamClient
        from pydantic import BaseModel, Field

        class Item(BaseModel):
            quantity: int = Field(alias="amount")

        def save(item_id: int, item: Item) -> Item:
            return Item(amount=item.quantity + item_id)

        def setup(module, app):
            app.post("/items/{item_id}", status_code=201)(save)
            file_type = module.UploadFile

            @app.post("/quantity")
            async def quantity(copies: int = module.Query(..., ge=1)):
                return {"copies": copies}

            @app.post("/upload")
            async def upload(file: file_type = module.File(...)):
                return {"size": len(await file.read())}

        native_app = FastAPI()
        upstream_app = fastapi.FastAPI()
        import hutaoapi
        setup(hutaoapi, native_app)
        setup(fastapi, upstream_app)

        with TestClient(native_app) as native, UpstreamClient(upstream_app) as upstream:
            checks = (
                ("/items/3", {"json": {"amount": 2}}, 201),
                ("/items/x", {"json": {"amount": 1}}, 422),
                ("/items/3", {"json": {"amount": "bad"}}, 422),
                ("/items/x", {"json": {"amount": "bad"}}, 422),
                ("/items/3", {}, 422),
                ("/items/3", {"content": b'{"amount":', "headers": {"Content-Type": "application/json"}}, 422),
                ("/quantity?copies=0", {}, 422),
                ("/upload", {"files": {"file": ("payload.txt", b"abc", "text/plain")}}, 200),
            )
            for url, arguments, status in checks:
                with self.subTest(url=url, arguments=arguments):
                    h, f = native.post(url, **arguments), upstream.post(url, **arguments)
                    self.assertEqual((h.status_code, h.content), (status, f.content))
        self.assertEqual(native_app.openapi(), upstream_app.openapi())
