"""OAuth2, HTTP Basic, Bearer, and API Key security dependencies with OpenAPI schemas."""

import base64
from dataclasses import dataclass

from .native import Depends, HTTPException, Request
from .params import Form


class Security(Depends):
    def __init__(self, dependency=None, *, scopes=None, use_cache=True):
        super().__init__(dependency, use_cache)
        self.scopes = tuple(scopes or ())


class SecurityScopes:
    def __init__(self, scopes=None):
        self.scopes = list(scopes or ())
        self.scope_str = " ".join(self.scopes)


@dataclass(frozen=True)
class HTTPAuthorizationCredentials:
    scheme: str
    credentials: str


@dataclass(frozen=True)
class HTTPBasicCredentials:
    username: str
    password: str


def _bearer(request, auto_error):
    scheme, _, token = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() == "bearer" and token.strip():
        return HTTPAuthorizationCredentials(scheme, token.strip())
    if auto_error:
        raise HTTPException(401, "Not authenticated", {"WWW-Authenticate": "Bearer"})
    return None


class HTTPBearer:
    def __init__(self, *, scheme_name=None, description=None, auto_error=True):
        self.scheme_name = scheme_name or type(self).__name__
        self.auto_error = auto_error
        self.openapi_scheme = {"type": "http", "scheme": "bearer"}
        if description is not None:
            self.openapi_scheme["description"] = description

    async def __call__(self, request: Request):
        return _bearer(request, self.auto_error)


class HTTPBasic:
    def __init__(self, *, scheme_name=None, realm=None, description=None, auto_error=True):
        self.scheme_name = scheme_name or type(self).__name__
        self.realm = realm
        self.auto_error = auto_error
        self.openapi_scheme = {"type": "http", "scheme": "basic"}
        if description is not None:
            self.openapi_scheme["description"] = description

    async def __call__(self, request: Request):
        auth = request.headers.get("authorization", "")
        scheme, _, param = auth.partition(" ")
        if scheme.lower() == "basic" and param.strip():
            try:
                decoded = base64.b64decode(param.strip()).decode("utf-8")
                if ":" in decoded:
                    username, password = decoded.split(":", 1)
                    return HTTPBasicCredentials(username=username, password=password)
            except Exception:
                pass
        if self.auto_error:
            challenge = f'Basic realm="{self.realm}"' if self.realm else "Basic"
            raise HTTPException(401, "Not authenticated", {"WWW-Authenticate": challenge})
        return None


class OAuth2PasswordBearer:
    def __init__(self, tokenUrl, scheme_name=None, scopes=None, description=None, auto_error=True):
        self.scheme_name = scheme_name or type(self).__name__
        self.auto_error = auto_error
        self.openapi_scheme = {
            "type": "oauth2",
            "flows": {"password": {"tokenUrl": tokenUrl, "scopes": dict(scopes or {})}},
        }
        if description is not None:
            self.openapi_scheme["description"] = description

    async def __call__(self, request: Request):
        credentials = _bearer(request, self.auto_error)
        return credentials.credentials if credentials else None


class OAuth2PasswordRequestForm:
    """FastAPI-compatible OAuth2 password grant form dependency."""

    def __init__(
        self,
        grant_type: str | None = Form(default=None),
        username: str = Form(...),
        password: str = Form(...),
        scope: str = Form(default=""),
        client_id: str | None = Form(default=None),
        client_secret: str | None = Form(default=None),
    ):
        self.grant_type = grant_type
        self.username = username
        self.password = password
        self.scopes = scope.split()
        self.client_id = client_id
        self.client_secret = client_secret


class _APIKeyBase:
    def __init__(self, *, name: str, location: str, scheme_name=None, description=None, auto_error: bool = True):
        self.name = name
        self.scheme_name = scheme_name or type(self).__name__
        self.auto_error = auto_error
        self.openapi_scheme = {"type": "apiKey", "in": location, "name": name}
        if description is not None:
            self.openapi_scheme["description"] = description

    def _finish(self, value: str | None):
        if value:
            return value
        if self.auto_error:
            raise HTTPException(403, "Not authenticated")
        return None


class APIKeyHeader(_APIKeyBase):
    def __init__(self, *, name: str, scheme_name=None, description=None, auto_error: bool = True):
        super().__init__(name=name, location="header", scheme_name=scheme_name,
                         description=description, auto_error=auto_error)

    async def __call__(self, request: Request):
        return self._finish(request.headers.get(self.name))


class APIKeyQuery(_APIKeyBase):
    def __init__(self, *, name: str, scheme_name=None, description=None, auto_error: bool = True):
        super().__init__(name=name, location="query", scheme_name=scheme_name,
                         description=description, auto_error=auto_error)

    async def __call__(self, request: Request):
        return self._finish(request.query_params.get(self.name))


class APIKeyCookie(_APIKeyBase):
    def __init__(self, *, name: str, scheme_name=None, description=None, auto_error: bool = True):
        super().__init__(name=name, location="cookie", scheme_name=scheme_name,
                         description=description, auto_error=auto_error)

    async def __call__(self, request: Request):
        return self._finish(request.cookies.get(self.name))


__all__ = [
    "APIKeyCookie",
    "APIKeyHeader",
    "APIKeyQuery",
    "HTTPAuthorizationCredentials",
    "HTTPBasic",
    "HTTPBasicCredentials",
    "HTTPBearer",
    "OAuth2PasswordBearer",
    "OAuth2PasswordRequestForm",
    "Security",
    "SecurityScopes",
]
