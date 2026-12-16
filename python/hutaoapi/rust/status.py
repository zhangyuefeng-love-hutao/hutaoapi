"""Named HTTP status codes from the Python standard library."""

from http import HTTPStatus

_COMPAT_ALIASES = {
    "HTTP_413_REQUEST_ENTITY_TOO_LARGE": 413,
    "HTTP_422_UNPROCESSABLE_ENTITY": 422,
}

__all__ = sorted({*(f"HTTP_{code.value}_{code.name}" for code in HTTPStatus), *_COMPAT_ALIASES})
globals().update({f"HTTP_{code.value}_{code.name}": int(code) for code in HTTPStatus})
for _name, _value in _COMPAT_ALIASES.items():
    globals().setdefault(_name, _value)
