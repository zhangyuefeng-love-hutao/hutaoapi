"""Pure-Rust `.env` parser and loader (zero-dependency replacement for `python-dotenv`)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Iterable

from . import _native

__all__ = ["load_dotenv", "parse_dotenv"]

_RUST_PARSE_DOTENV = getattr(_native, "parse_dotenv", None)


def _py_parse_dotenv(text: str) -> list[tuple[str, str]]:
    import re
    clean = text.lstrip("\ufeff")
    seen: dict[str, str] = {}
    pairs: list[tuple[str, str]] = []

    def expand(s: str) -> str:
        return re.sub(
            r"\$\{([^}]+)\}",
            lambda m: seen.get(m.group(1).strip(), os.environ.get(m.group(1).strip(), "")),
            s,
        )

    for raw in clean.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].lstrip()
        if "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.lstrip()
        if v.startswith('"'):
            end = v.find('"', 1)
            val = v[1:end] if end != -1 else v[1:]
            val = val.replace("\\n", "\n").replace("\\r", "\r").replace("\\t", "\t").replace('\\"', '"')
            val = expand(val)
        elif v.startswith("'"):
            end = v.find("'", 1)
            val = v[1:end] if end != -1 else v[1:]
        else:
            val = re.split(r"\s+#", v, maxsplit=1)[0].rstrip()
            val = expand(val)
        if k:
            seen[k] = val
            pairs.append((k, val))
    return pairs


def parse_dotenv(text: str) -> dict[str, str]:
    """Parse `.env` text using the native Rust parser (with Python fallback)."""
    pairs = _RUST_PARSE_DOTENV(text) if _RUST_PARSE_DOTENV is not None else _py_parse_dotenv(text)
    return dict(pairs)


def load_dotenv(path: str | os.PathLike[str] = ".env", *, override: bool = False, encoding: str = "utf-8") -> dict[str, str]:
    """Load key/value pairs from a `.env` file into `os.environ` and return them."""
    target = Path(path)
    if not target.is_file():
        return {}
    parsed = parse_dotenv(target.read_text(encoding=encoding))
    for key, value in parsed.items():
        if override or key not in os.environ:
            os.environ[key] = value
    return parsed
