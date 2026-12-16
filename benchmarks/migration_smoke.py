"""Exercise the same FastAPI-style app on both stacks and record contract differences."""

import argparse
import json
from importlib import import_module
from pathlib import Path
from typing import Annotated

from pydantic import BaseModel


class Item(BaseModel):
    name: str
    quantity: int


def example(stack):
    app = stack.FastAPI()
    router = stack.APIRouter(prefix="/items")
    request_type = stack.Request
    upload_type = stack.UploadFile

    def current_user():
        yield "demo"

    @router.post("/{item_id}", response_model=Item, status_code=201)
    async def save(item_id: int, item: Item, user: Annotated[str, stack.Depends(current_user)],
                   copies: Annotated[int, stack.Query(ge=1)] = 1):
        return {"name": f"{user}:{item_id}:{item.name}", "quantity": item.quantity * copies}

    @app.post("/upload")
    async def upload(file: upload_type = stack.File(...)):
        return {"name": file.filename, "size": len(await file.read())}

    @app.get("/inspect")
    async def inspect(request: request_type):
        return {"path": request.url.path, "state": request.state is not None}

    @app.get("/missing")
    async def missing():
        raise stack.HTTPException(404, "missing", headers={"X-Demo": "not-found"})

    app.include_router(router)
    app.dependency_overrides[current_user] = lambda: "override"
    return app


def run(stack_name):
    stack = import_module(stack_name)
    app = example(stack)
    client_module = "hutaoapi.testclient" if stack_name == "hutaoapi" else "fastapi.testclient"
    client_type = import_module(client_module).TestClient
    with client_type(app) as client:
        valid = client.post("/items/7?copies=2", json={"name": "胡桃", "quantity": 3})
        assert valid.status_code == 201 and valid.json() == {"name": "override:7:胡桃", "quantity": 6}
        upload = client.post("/upload", files={"file": ("demo.txt", b"abc", "text/plain")})
        assert upload.status_code == 200 and upload.json() == {"name": "demo.txt", "size": 3}
        inspect = client.get("/inspect")
        assert inspect.status_code == 200 and inspect.json() == {"path": "/inspect", "state": True}
        missing = client.get("/missing")
        assert missing.status_code == 404 and missing.headers["x-demo"] == "not-found"
        assert missing.json() == {"detail": "missing"}
        invalid_path = client.post("/items/no?copies=2", json={"name": "demo", "quantity": 3})
        invalid_body = client.post("/items/7", json={"name": "demo", "quantity": "invalid"})
        assert invalid_path.status_code == invalid_body.status_code == 422
        openapi = client.get("/openapi.json")
        assert openapi.status_code == 200
        operation = openapi.json()["paths"]["/items/{item_id}"]["post"]
        assert "201" in operation["responses"]

    other = import_module("hutaoapi" if stack_name == "fastapi" else "fastapi")
    try:
        app.include_router(other.APIRouter())
    except (TypeError, AttributeError) as error:
        foreign_router = {"accepted": False, "error_type": type(error).__name__}
    else:
        foreign_router = {"accepted": True}
    return {
        "success": valid.json(), "upload": upload.json(), "request": inspect.json(),
        "http_error": missing.json(), "invalid_path": invalid_path.json(), "invalid_body": invalid_body.json(),
        "openapi_has_operation_id": "operationId" in operation, "operation_id": operation.get("operationId"),
        "openapi": openapi.json(),
        "foreign_router": foreign_router,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    options = parser.parse_args()
    result = {stack: run(stack) for stack in ("fastapi", "hutaoapi")}
    for key in ("success", "upload", "request", "http_error", "invalid_path", "invalid_body", "operation_id", "openapi"):
        assert result["hutaoapi"][key] == result["fastapi"][key], f"Different {key} contract"
    options.output.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
