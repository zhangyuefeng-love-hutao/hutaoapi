"""Optional FastAPI / Starlette / Pydantic v2 compatibility bridge (`hutaoapi.compat`).

Lazy-loaded and zero-overhead unless explicitly imported or activated via
`enable_fastapi_compat()`. Bridges Starlette/FastAPI module imports and datastructures
so third-party FastAPI extensions (e.g. `fastapi-pagination`, `sqladmin`, `fastapi-users`)
can run cleanly alongside HutaoAPI without modifying core hot paths.
"""

from __future__ import annotations

from importlib import import_module
from importlib.machinery import ModuleSpec
import sys
import types

from ..rust._request import Address, MutableHeaders, QueryParams, Request, URL, WebSocket, WebSocketDisconnect, _Headers
from ..rust.params import FormData, UploadFile

__all__ = [
    "Address",
    "Headers",
    "MutableHeaders",
    "QueryParams",
    "URL",
    "disable_fastapi_compat",
    "enable_fastapi_compat",
]

Headers = _Headers


class _CompatFinder:
    """Meta-path finder redirecting selected `fastapi.*` / `starlette.*` imports when not installed."""

    def __init__(self, override_installed: bool = False):
        self.override_installed = override_installed

    def _build_module(self, fullname: str) -> types.ModuleType | None:
        import hutaoapi as _h

        if fullname == "fastapi":
            mod = types.ModuleType("fastapi")
            for name in (
                "APIRouter", "BackgroundTasks", "Body", "Cookie", "Depends", "FastAPI",
                "File", "Form", "HTTPException", "Header", "Path", "Query", "Request",
                "Response", "Security", "UploadFile", "WebSocket", "WebSocketDisconnect",
                "status",
            ):
                setattr(mod, name, getattr(_h, name))
            mod.HutaoAPI = _h.HutaoAPI
            mod.__path__ = []
            return mod
        if fullname == "fastapi.routing":
            mod = types.ModuleType(fullname)
            mod.APIRoute = _h.APIRoute
            mod.APIRouter = _h.APIRouter
            mod.APIWebSocketRoute = _h.APIWebSocketRoute
            return mod
        if fullname == "fastapi.params":
            return import_module("hutaoapi.rust.params")
        if fullname == "fastapi.responses":
            return import_module("hutaoapi.rust.responses")
        if fullname == "fastapi.security":
            return import_module("hutaoapi.rust.security")
        if fullname == "fastapi.staticfiles":
            return import_module("hutaoapi.rust.staticfiles")
        if fullname == "fastapi.testclient":
            return import_module("hutaoapi.rust.testclient")
        if fullname == "fastapi.websockets":
            return import_module("hutaoapi.rust.websockets")
        if fullname == "fastapi.middleware":
            mod = types.ModuleType(fullname)
            mod.__path__ = []
            return mod
        if fullname == "fastapi.middleware.cors":
            return import_module("hutaoapi.rust.middleware.cors")
        if fullname == "fastapi.middleware.gzip":
            return import_module("hutaoapi.rust.middleware.gzip")
        if fullname == "fastapi.middleware.trustedhost":
            return import_module("hutaoapi.rust.middleware.trustedhost")
        if fullname == "starlette":
            mod = types.ModuleType(fullname)
            mod.__path__ = []
            return mod
        if fullname == "starlette.middleware":
            mod = types.ModuleType(fullname)
            mod.__path__ = []
            return mod
        if fullname == "starlette.datastructures":
            mod = types.ModuleType(fullname)
            mod.URL = URL
            mod.Headers = _Headers
            mod.MutableHeaders = MutableHeaders
            mod.QueryParams = QueryParams
            mod.FormData = FormData
            mod.UploadFile = UploadFile
            mod.Address = Address
            return mod
        if fullname == "starlette.requests":
            mod = types.ModuleType(fullname)
            mod.Request = Request
            return mod
        if fullname == "starlette.websockets":
            mod = types.ModuleType(fullname)
            mod.WebSocket = WebSocket
            mod.WebSocketDisconnect = WebSocketDisconnect
            return mod
        if fullname == "starlette.responses":
            return import_module("hutaoapi.rust.responses")
        if fullname == "starlette.routing":
            mod = types.ModuleType(fullname)
            mod.Route = _h.APIRoute
            mod.WebSocketRoute = _h.APIWebSocketRoute
            mod.Mount = _h.Mount
            return mod
        if fullname == "starlette.status":
            return import_module("hutaoapi.rust.status")
        if fullname == "starlette.middleware.base":
            return import_module("hutaoapi.rust.middleware.base")
        if fullname == "starlette.middleware.sessions":
            return import_module("hutaoapi.rust.middleware.session")
        return None

    def find_spec(self, fullname: str, path=None, target=None):
        if not fullname.startswith(("fastapi", "starlette")):
            return None
        if not self.override_installed:
            for finder in sys.meta_path:
                if isinstance(finder, _CompatFinder):
                    continue
                if hasattr(finder, "find_spec") and finder.find_spec(fullname, path, target) is not None:
                    return None
        mod = self._build_module(fullname)
        if mod is None:
            return None

        class _Loader:
            def create_module(self, spec):
                return mod

            def exec_module(self, module):
                pass

        is_pkg = hasattr(mod, "__path__")
        return ModuleSpec(fullname, _Loader(), is_package=is_pkg)


def enable_fastapi_compat(*, override_installed: bool = False) -> None:
    """Install the optional FastAPI/Starlette compatibility shim into `sys.meta_path`."""
    disable_fastapi_compat()
    finder = _CompatFinder(override_installed=override_installed)
    sys.meta_path.insert(0 if override_installed else len(sys.meta_path), finder)


def disable_fastapi_compat() -> None:
    """Remove the FastAPI/Starlette compatibility shim from `sys.meta_path`."""
    sys.meta_path[:] = [f for f in sys.meta_path if not isinstance(f, _CompatFinder)]
