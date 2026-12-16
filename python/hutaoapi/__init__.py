"""HutaoAPI's independent Rust-backed HTTP framework."""

from importlib import import_module as _import_module
from importlib.machinery import ModuleSpec as _ModuleSpec
import sys as _sys

__version__ = "0.25.1"

from .rust import (
    APIRoute,
    APIRouter,
    APIWebSocketRoute,
    BackgroundTasks,
    BaseModel,
    BaseSettings,
    Body,
    ConfigDict,
    Cookie,
    DependencyLimiter,
    Depends,
    EventSourceResponse,
    FastAPI,
    Field,
    File,
    FileResponse,
    Form,
    FormData,
    HTMLResponse,
    HTTPException,
    Header,
    HutaoAPI,
    JSONResponse,
    Model,
    Mount,
    ORJSONResponse,
    Path,
    PlainTextResponse,
    Query,
    RedirectResponse,
    Request,
    Response,
    SchemaValidationError,
    ServerSentEvent,
    StreamingResponse,
    TypeAdapter,
    UploadFile,
    WebSocket,
    WebSocketDisconnect,
    build_features,
    field_validator,
    json_dumps_bytes,
    json_loads,
    model_validator,
    multipart_stats,
    reset_multipart_stats,
    run,
    scan_tree,
    watch_changes,
)
from .rust import __all__ as _rust_all, __getattr__ as _rust_getattr
from . import uvicorn

__all__ = [
    "__version__",
    *_rust_all,
    "ApiKeyGateway",
    "AsyncClient",
    "AsyncReadGate",
    "AsyncStreamResponse",
    "Bulkhead",
    "CSRFMiddleware",
    "CircuitBreaker",
    "Client",
    "ClientResponse",
    "EventStream",
    "Histogram",
    "IdempotencyGuard",
    "KeysetPage",
    "NativeCache",
    "OTLPExporter",
    "PolicyGuard",
    "ReadCache",
    "ReadPool",
    "ReaderBusy",
    "RevocationStore",
    "RowLimitExceeded",
    "SQLiteReader",
    "SQLiteWriter",
    "Scheduler",
    "ServiceClient",
    "StreamPipeline",
    "StreamResponse",
    "SyncCallPool",
    "TaskQueue",
    "TelemetryMiddleware",
    "TokenEngine",
    "disable_fastapi_compat",
    "enable_fastapi_compat",
    "mount_studio",
    "uvicorn",
]

_OPTIONAL_EXPORTS = {
    ".auth": ("ApiKeyGateway", "CSRFMiddleware", "PolicyGuard", "RevocationStore", "TokenEngine"),
    ".client": ("AsyncClient", "AsyncStreamResponse", "Client", "ClientResponse", "ServiceClient", "StreamResponse"),
    ".compat": ("disable_fastapi_compat", "enable_fastapi_compat"),
    ".database": ("AsyncReadGate", "ReadCache", "ReadPool", "ReaderBusy", "RowLimitExceeded", "SyncCallPool"),
    ".realtime": ("EventStream", "StreamPipeline"),
    ".resilience": ("Bulkhead", "CircuitBreaker", "IdempotencyGuard", "KeysetPage", "NativeCache"),
    ".sqlite": ("SQLiteReader", "SQLiteWriter"),
    ".studio": ("mount_studio",),
    ".tasks": ("Scheduler", "TaskQueue"),
    ".telemetry": ("Histogram", "OTLPExporter", "TelemetryMiddleware"),
}

_SUBMODULE_ALIASES = frozenset((
    "background",
    "dependencies",
    "env",
    "exceptions",
    "middleware",
    "middleware.base",
    "middleware.cors",
    "middleware.gzip",
    "middleware.ratelimit",
    "middleware.session",
    "middleware.trustedhost",
    "params",
    "responses",
    "routing",
    "schema",
    "security",
    "staticfiles",
    "status",
    "testclient",
    "websockets",
))


class _AliasLoader:
    def __init__(self, target_name: str):
        self._target_name = target_name

    def create_module(self, spec):
        module = _import_module(self._target_name)
        self._original_spec = module.__spec__
        return module

    def exec_module(self, module):
        # The alias and canonical path share one module. Keep relative imports canonical.
        module.__spec__ = self._original_spec


class _AliasFinder:
    def find_spec(self, fullname, path=None, target=None):
        prefix = f"{__name__}."
        if not fullname.startswith(prefix):
            return None
        suffix = fullname[len(prefix):]
        if suffix not in _SUBMODULE_ALIASES:
            return None
        target_name = f"{__name__}.rust.{suffix}"
        is_pkg = suffix == "middleware"
        return _ModuleSpec(fullname, _AliasLoader(target_name), is_package=is_pkg)


if not any(isinstance(finder, _AliasFinder) for finder in _sys.meta_path):
    _sys.meta_path.append(_AliasFinder())


def __getattr__(name):
    for location, names in _OPTIONAL_EXPORTS.items():
        if name in names:
            module = _import_module(location, __name__)
            globals().update({item: getattr(module, item) for item in names})
            return globals()[name]
    if name in _SUBMODULE_ALIASES and "." not in name:
        module = _import_module(f".rust.{name}", __name__)
        _sys.modules[f"{__name__}.{name}"] = module
        globals()[name] = module
        return module
    try:
        value = _rust_getattr(name)
    except AttributeError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__) | {n for n in _SUBMODULE_ALIASES if "." not in n})
