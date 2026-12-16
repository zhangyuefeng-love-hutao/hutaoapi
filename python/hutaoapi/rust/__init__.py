"""A Rust HTTP and WebSocket framework for Python endpoint functions."""

from importlib import import_module as _import_module

from . import _native
from .dependencies import DependencyLimiter
from .native import (
    APIRoute,
    APIRouter,
    APIWebSocketRoute,
    BackgroundTasks,
    Depends,
    EventSourceResponse,
    Field,
    FileResponse,
    HTMLResponse,
    HTTPException,
    HutaoAPI,
    JSONResponse,
    Model,
    Mount,
    ORJSONResponse,
    PlainTextResponse,
    RedirectResponse,
    Request,
    Response,
    SchemaValidationError,
    ServerSentEvent,
    StreamingResponse,
    TypeAdapter,
    WebSocket,
    WebSocketDisconnect,
    run,
)
from .params import Body, Cookie, File, Form, FormData, Header, Path, Query, UploadFile
from .schema import BaseModel, BaseSettings, ConfigDict, field_validator, model_validator


class FastAPI(HutaoAPI):
    """The native application with FastAPI's default OpenAPI title."""

    def __init__(self, *, title="FastAPI", **options):
        super().__init__(title=title, **options)


scan_tree = getattr(_native, "scan_tree", None)
watch_changes = getattr(_native, "watch_changes", None)
json_loads = getattr(_native, "json_loads", None)
json_dumps_bytes = getattr(_native, "json_dumps_bytes", None)
multipart_stats = getattr(_native, "multipart_stats", None)
reset_multipart_stats = getattr(_native, "reset_multipart_stats", None)
build_features = getattr(_native, "build_features", None)

_LAZY_EXPORTS = {
    "load_dotenv": (".env", "load_dotenv"),
    "parse_dotenv": (".env", "parse_dotenv"),
    "BaseHTTPMiddleware": (".middleware.base", "BaseHTTPMiddleware"),
    "CORSMiddleware": (".middleware.cors", "CORSMiddleware"),
    "GZipMiddleware": (".middleware.gzip", "GZipMiddleware"),
    "HTTPFilter": (".middleware", "HTTPFilter"),
    "HeaderRulesMiddleware": (".middleware", "HeaderRulesMiddleware"),
    "NativeAuthMiddleware": (".middleware", "NativeAuthMiddleware"),
    "PathGuardMiddleware": (".middleware", "PathGuardMiddleware"),
    "RateLimitMiddleware": (".middleware.ratelimit", "RateLimitMiddleware"),
    "ResponseCacheMiddleware": (".middleware", "ResponseCacheMiddleware"),
    "RouteRateLimitMiddleware": (".middleware", "RouteRateLimitMiddleware"),
    "HTTPSRedirectMiddleware": (".middleware.session", "HTTPSRedirectMiddleware"),
    "SessionMiddleware": (".middleware.session", "SessionMiddleware"),
    "TrustedHostMiddleware": (".middleware.trustedhost", "TrustedHostMiddleware"),
    "APIKeyCookie": (".security", "APIKeyCookie"),
    "APIKeyHeader": (".security", "APIKeyHeader"),
    "APIKeyQuery": (".security", "APIKeyQuery"),
    "HTTPAuthorizationCredentials": (".security", "HTTPAuthorizationCredentials"),
    "HTTPBasic": (".security", "HTTPBasic"),
    "HTTPBasicCredentials": (".security", "HTTPBasicCredentials"),
    "HTTPBearer": (".security", "HTTPBearer"),
    "OAuth2PasswordBearer": (".security", "OAuth2PasswordBearer"),
    "OAuth2PasswordRequestForm": (".security", "OAuth2PasswordRequestForm"),
    "Security": (".security", "Security"),
    "SecurityScopes": (".security", "SecurityScopes"),
    "StaticFiles": (".staticfiles", "StaticFiles"),
    "status": (".status", None),
    "TestClient": (".testclient", "TestClient"),
    "WebSocketHub": (".websockets", "WebSocketHub"),
}


def __getattr__(name: str):
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    mod_name, attr_name = target
    module = _import_module(mod_name, __name__)
    value = module if attr_name is None else getattr(module, attr_name)
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))


__all__ = [
    "APIKeyCookie", "APIKeyHeader", "APIKeyQuery", "APIRoute", "APIRouter", "APIWebSocketRoute",
    "BackgroundTasks", "BaseHTTPMiddleware", "BaseModel", "BaseSettings", "Body", "CORSMiddleware",
    "ConfigDict", "Cookie", "DependencyLimiter", "Depends", "EventSourceResponse", "FastAPI", "Field",
    "File", "FileResponse", "Form", "FormData", "GZipMiddleware", "HTMLResponse",
    "HTTPAuthorizationCredentials", "HTTPBasic", "HTTPBasicCredentials", "HTTPBearer",
    "HTTPException", "HTTPFilter", "HTTPSRedirectMiddleware", "Header", "HeaderRulesMiddleware",
    "HutaoAPI", "JSONResponse", "Model", "Mount", "NativeAuthMiddleware", "OAuth2PasswordBearer",
    "OAuth2PasswordRequestForm", "ORJSONResponse", "Path", "PathGuardMiddleware",
    "PlainTextResponse", "Query", "RateLimitMiddleware", "RedirectResponse", "Request",
    "Response", "ResponseCacheMiddleware", "RouteRateLimitMiddleware", "SchemaValidationError",
    "Security", "SecurityScopes",
    "ServerSentEvent", "SessionMiddleware", "StaticFiles", "StreamingResponse",
    "TestClient", "TrustedHostMiddleware", "TypeAdapter", "UploadFile", "WebSocket",
    "WebSocketDisconnect", "WebSocketHub", "build_features", "field_validator", "json_dumps_bytes", "json_loads",
    "load_dotenv", "model_validator", "multipart_stats", "parse_dotenv",
    "reset_multipart_stats", "run", "scan_tree", "status", "watch_changes",
]
