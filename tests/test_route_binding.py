import json
import unittest
from unittest.mock import patch

from hutaoapi import APIRouter, Body, Depends, HutaoAPI, Request, TestClient
from hutaoapi.rust import _native, native

import test_http


class RouteBindingTests(unittest.IsolatedAsyncioTestCase):
    @unittest.skipUnless(hasattr(_native, "ScalarBindings"), "requires 0.12.0 native wheel")
    async def test_scalar_plan_with_http_and_asgi(self):
        app = HutaoAPI()

        @app.get("/items/{item_id}")
        async def item(item_id: int, enabled: bool, ratio: float = 1.5, tag: str = "default"):
            return [str(item_id), enabled, ratio, tag]

        async with app.listen(port=0) as port:
            path = "/items/123?enabled=no&enabled=YES&ratio=2.5&tag=%E8%83%A1+%E6%A1%83"
            status, _, payload = await test_http.HTTPTests.call(self, port, "GET", path)
            self.assertEqual((status, json.loads(payload)), (200, ["123", True, 2.5, "胡 桃"]))
            for path, detail in [
                ("/items/1", ("missing", ["query", "enabled"], None)),
                ("/items/a?enabled=no", ("int_parsing", ["path", "item_id"], "a")),
                ("/items/1?enabled=no&ratio=bad", ("float_parsing", ["query", "ratio"], "bad")),
            ]:
                status, _, payload = await test_http.HTTPTests.call(self, port, "GET", path)
                self.assertEqual(status, 422)
                self.assertEqual([(item["type"], item["loc"], item["input"])
                                  for item in json.loads(payload)["detail"]], [detail])

        with TestClient(app) as client:
            response = client.get("/items/%EF%BC%91_%EF%BC%92?enabled=on&tag")
            self.assertEqual(response.json(), ["12", True, 1.5, ""])
            huge = "9" * 30
            self.assertEqual(client.get(f"/items/{huge}?enabled=off").json(), [huge, False, 1.5, "default"])

    def test_multi_method_router_and_registration_rollback(self):
        app = HutaoAPI()
        router = APIRouter(prefix="/items")

        @router.api_route("/{item_id}", methods=["GET", "POST"])
        async def item(item_id: int, request: Request):
            return {"method": request.method, "id": item_id}

        self.assertIsNotNone(item)
        app.include_router(router, prefix="/api")
        app.add_api_route("/registered", item, methods=["GET"])
        before = app.openapi()
        with self.assertRaisesRegex(ValueError, "Conflicting route"):
            app.add_api_route("/api/items/{item_id}", item, methods=["PUT", "POST"])
        self.assertEqual(app.openapi(), before)
        with TestClient(app) as client:
            self.assertEqual(client.get("/api/items/4").json(), {"method": "GET", "id": 4})
            self.assertEqual(client.post("/api/items/4").json(), {"method": "POST", "id": 4})
            self.assertEqual(client.put("/api/items/4").status_code, 405)
            self.assertEqual(client.get("/registered?item_id=6").json(), {"method": "GET", "id": 6})

    def test_embedded_body_is_decoded_once_across_dependencies(self):
        app = HutaoAPI()

        async def read_left(left: dict = Body(embed=True)):
            return left

        @app.post("/combine")
        async def combine(left=Depends(read_left), right: dict = Body(embed=True)):
            return [left, right]

        with TestClient(app) as client:
            with patch.object(native, "_decode_json_bytes", wraps=native._decode_json_bytes) as decode:
                response = client.post("/combine", json={"left": {"a": 1}, "right": {"b": 2}})
            self.assertEqual(response.json(), [{"a": 1}, {"b": 2}])
            self.assertEqual(decode.call_count, 1)
