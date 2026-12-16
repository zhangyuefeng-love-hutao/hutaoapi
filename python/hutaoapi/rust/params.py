"""Typed route parameter declarations."""

import asyncio
from collections.abc import Mapping, Sequence
import inspect
import os
from types import UnionType
from typing import Annotated, Any, Union, get_args, get_origin
import weakref

from .schema import FieldInfo, NativeAdapter, SchemaValidationError

_DISK_READ_CHUNK = 65536
_LARGE_READ_THRESHOLD = 262144
_LARGE_READ_CONCURRENCY = 8
_LARGE_READ_SEMS: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()
_NATIVE_CACHE = None


def _large_read_semaphore() -> asyncio.Semaphore:
    loop = asyncio.get_running_loop()
    sem = _LARGE_READ_SEMS.get(loop)
    if sem is None:
        sem = asyncio.Semaphore(_LARGE_READ_CONCURRENCY)
        _LARGE_READ_SEMS[loop] = sem
    return sem


def _native_helpers():
    global _NATIVE_CACHE
    if _NATIVE_CACHE is None:
        from .native import HTTPException, _BOOL, _Headers
        _NATIVE_CACHE = (HTTPException, _BOOL, _Headers)
    return _NATIVE_CACHE


class Query:
    source = "query"

    def __init__(self, default=inspect.Parameter.empty, *, alias=None, description=None, **constraints):
        if alias is not None and (not isinstance(alias, str) or not alias):
            raise ValueError("Parameter alias must be a non-empty string")
        self.default = inspect.Parameter.empty if default is ... else default
        self.alias = alias
        self.description = description
        self.constraints = constraints


class Path(Query):
    source = "path"


class Header(Query):
    source = "header"

    def __init__(self, default=inspect.Parameter.empty, *, convert_underscores=True, **kwargs):
        super().__init__(default, **kwargs)
        self.convert_underscores = convert_underscores


class Cookie(Query):
    source = "cookie"


class Form(Query):
    source = "form"


class File(Form):
    source = "file"


class Body:
    """Marker for JSON request body parameters, compatible with FastAPI's Body()."""

    source = "body"

    def __init__(self, default=inspect.Parameter.empty, *, description=None, embed=False, **constraints):
        self.default = inspect.Parameter.empty if default is ... else default
        self.description = description
        self.embed = embed
        self.constraints = constraints


class _UploadBuffer:
    """Zero-extra-copy buffered, GIL-friendly file handle over Rust Upload storage.

    - In-memory uploads are fetched once as immutable `bytes` so `read()` at offset 0 is
      zero-copy and repeated `seek()`/`read(n)`/`tell()`/`readline()` avoid FFI mutex and
      GIL-detach thrashing under concurrency.
    - Disk-spooled uploads use a 64 KiB read-ahead window so small random/sequential reads
      from parsers (PDF, ZIP, image, CSV, etc.) avoid per-call OS syscalls.
    - Writes seamlessly delegate to the underlying Rust Upload to preserve spool_threshold rolling.
    """

    __slots__ = ("_raw", "_mem", "_raw_rolled", "_rbuf", "_rstart", "_rpos", "_pos", "_closed")

    def __init__(self, raw):
        self._raw = raw
        self._mem: bytes | None = None
        self._raw_rolled: bool = bool(getattr(raw, "rolled", False))
        self._rbuf: bytes = b""
        self._rstart: int = 0
        self._rpos: int = 0
        self._pos: int = 0
        self._closed: bool = False

    def _check_open(self):
        if self._closed:
            raise OSError("Upload is closed")

    def _is_disk(self) -> bool:
        return self._raw_rolled and self._mem is None

    def _ensure_mem(self) -> bytes:
        mem = self._mem
        if mem is None:
            mem = self._raw.read(-1)
            self._mem = mem
        return mem

    @property
    def rolled(self) -> bool:
        self._check_open()
        if self._mem is not None:
            return False
        return bool(self._raw.rolled)

    @property
    def size(self) -> int:
        self._check_open()
        if self._mem is not None:
            return len(self._mem)
        return self._raw.size

    @property
    def closed(self) -> bool:
        return self._closed

    def readable(self) -> bool:
        return not self._closed

    def writable(self) -> bool:
        return not self._closed

    def seekable(self) -> bool:
        return not self._closed

    def flush(self) -> None:
        self._check_open()

    def read1(self, size: int = -1) -> bytes:
        return self.read(size)

    def readlines(self, hint: int = -1) -> list[bytes]:
        lines = []
        total = 0
        while True:
            line = self.readline()
            if not line:
                break
            lines.append(line)
            total += len(line)
            if hint is not None and hint > 0 and total >= hint:
                break
        return lines

    def __enter__(self):
        self._check_open()
        return self

    def __exit__(self, *args):
        self.close()
        return False

    def tell(self) -> int:
        self._check_open()
        return self._pos

    def _can_read_buffered(self, size: int) -> bool:
        if not self._raw_rolled:
            return True
        if size == 0:
            return True
        return size > 0 and (len(self._rbuf) - self._rpos) >= size

    def _can_seek_buffered(self, offset: int, whence: int = 0) -> bool:
        if not self._raw_rolled:
            return True
        if whence == 0 and self._rbuf:
            return self._rstart <= offset <= self._rstart + len(self._rbuf)
        return False

    def read(self, size: int = -1) -> bytes:
        self._check_open()
        if not self._raw_rolled:
            mem = self._ensure_mem()
            pos = self._pos
            total = len(mem)
            if pos >= total or size == 0:
                return b""
            if size < 0:
                self._pos = total
                return mem if pos == 0 else mem[pos:]
            end = pos + size
            if end > total:
                end = total
            self._pos = end
            return mem if (pos == 0 and end == total) else mem[pos:end]
        if size == 0:
            return b""
        avail = len(self._rbuf) - self._rpos
        if size < 0:
            prefix = self._rbuf[self._rpos:] if avail else b""
            self._rbuf = b""
            self._rpos = 0
            rest = self._raw.read(-1)
            out = prefix + rest if prefix else rest
            self._pos += len(out)
            return out
        if avail >= size:
            start = self._rpos
            end = start + size
            self._rpos = end
            self._pos += size
            return self._rbuf[start:end]
        prefix = self._rbuf[self._rpos:] if avail else b""
        need = size - len(prefix)
        self._rbuf = b""
        self._rpos = 0
        if need < _DISK_READ_CHUNK:
            raw_start = self._pos + len(prefix)
            chunk = self._raw.read(_DISK_READ_CHUNK)
            if not chunk:
                self._pos += len(prefix)
                return prefix
            take = min(need, len(chunk))
            self._rbuf = chunk
            self._rstart = raw_start
            self._rpos = take
            out = prefix + chunk[:take] if prefix else chunk[:take]
            self._pos += len(out)
            return out
        rest = self._raw.read(need)
        out = prefix + rest if prefix else rest
        self._pos += len(out)
        return out

    def readline(self, size: int = -1) -> bytes:
        self._check_open()
        if not self._raw_rolled:
            mem = self._ensure_mem()
            pos = self._pos
            total = len(mem)
            if pos >= total or size == 0:
                return b""
            limit = total if (size is None or size < 0) else min(total, pos + size)
            nl = mem.find(b"\n", pos, limit)
            end = nl + 1 if nl != -1 else limit
            self._pos = end
            return mem[pos:end]
        parts = []
        remaining = size
        while True:
            if not self._rbuf or self._rpos >= len(self._rbuf):
                self._rstart = self._pos
                self._rbuf = self._raw.read(_DISK_READ_CHUNK)
                self._rpos = 0
                if not self._rbuf:
                    break
            end = len(self._rbuf)
            if remaining is not None and remaining >= 0:
                end = min(end, self._rpos + remaining)
            nl = self._rbuf.find(b"\n", self._rpos, end)
            if nl != -1:
                piece = self._rbuf[self._rpos:nl + 1]
                self._rpos = nl + 1
                self._pos += len(piece)
                parts.append(piece)
                break
            piece = self._rbuf[self._rpos:end]
            self._rpos = end
            self._pos += len(piece)
            parts.append(piece)
            if remaining is not None and remaining >= 0:
                remaining -= len(piece)
                if remaining <= 0:
                    break
        return b"".join(parts)

    def seek(self, offset: int, whence: int = 0) -> int:
        self._check_open()
        if not self._raw_rolled:
            mem = self._ensure_mem()
            if whence == 0:
                if offset < 0:
                    raise ValueError("negative seek value")
                target = offset
            elif whence == 1:
                target = self._pos + offset
                if target < 0:
                    raise ValueError("negative seek value")
            elif whence == 2:
                target = len(mem) + offset
                if target < 0:
                    raise ValueError("negative seek value")
            else:
                raise ValueError("Invalid whence")
            self._pos = target
            return target
        if whence == 0 and self._rbuf and self._rstart <= offset <= self._rstart + len(self._rbuf):
            self._rpos = offset - self._rstart
            self._pos = offset
            return offset
        if whence == 1 and self._rbuf:
            target = self._pos + offset
            if self._rstart <= target <= self._rstart + len(self._rbuf):
                self._rpos = target - self._rstart
                self._pos = target
                return target
            offset = target
            whence = 0
        new_pos = self._raw.seek(offset, whence)
        self._rbuf = b""
        self._rpos = 0
        self._pos = new_pos
        return new_pos

    def write(self, data: bytes) -> int:
        self._check_open()
        if self._mem is not None:
            self._mem = None
            self._raw.seek(self._pos, 0)
        elif self._rbuf:
            self._rbuf = b""
            self._rpos = 0
            self._raw.seek(self._pos, 0)
        written = self._raw.write(data)
        self._pos += written
        self._raw_rolled = bool(self._raw.rolled)
        return written

    def save_to(self, path) -> int:
        """Persist the full upload directly to `path` with zero extra Python copies when possible."""
        self._check_open()
        target = os.fspath(path)
        native_save = getattr(self._raw, "save_to", None)
        if native_save is not None:
            return native_save(target)
        # Fallback for older native binaries or pure-Python fallback uploads.
        if self._mem is not None:
            with open(target, "wb") as out:
                out.write(self._mem)
            return len(self._mem)
        saved_pos = self._pos
        self.seek(0, 0)
        total = 0
        try:
            with open(target, "wb") as out:
                while chunk := self.read(262144):
                    out.write(chunk)
                    total += len(chunk)
        finally:
            self.seek(saved_pos, 0)
        return total

    def close(self):
        if not self._closed:
            self._closed = True
            self._mem = None
            self._rbuf = b""
            self._rpos = 0
            self._raw.close()

    def __iter__(self):
        return self

    def __next__(self) -> bytes:
        line = self.readline()
        if not line:
            raise StopIteration
        return line


class _FileLikeUploadAdapter:
    """Adapt a plain Python file-like object (e.g. BytesIO) to the Rust Upload handle protocol."""

    __slots__ = ("_fp", "filename", "content_type", "headers", "rolled", "_size")

    def __init__(self, fp, filename=None, content_type=None, headers=(), size=None):
        self._fp = fp
        self.filename = filename
        self.content_type = content_type
        self.headers = list(headers)
        self.rolled = False
        self._size = size

    @property
    def size(self):
        if self._size is not None:
            return self._size
        pos = self._fp.tell()
        self._fp.seek(0, os.SEEK_END)
        end = self._fp.tell()
        self._fp.seek(pos, os.SEEK_SET)
        return end

    def read(self, size=-1):
        return self._fp.read(size)

    def write(self, data):
        return self._fp.write(data)

    def seek(self, offset, whence=0):
        return self._fp.seek(offset, whence)

    def tell(self):
        return self._fp.tell()

    def close(self):
        self._fp.close()


class UploadFile:
    """An uploaded file with async operations and a synchronous .file handle."""

    def __init__(self, file, *, size=None, filename=None, headers=None):
        _, _, headers_cls = _native_helpers()
        if hasattr(file, "rolled") and hasattr(file, "headers") and filename is None and headers is None:
            self.file = _UploadBuffer(file)
            self.filename = file.filename
            self.content_type = file.content_type
            self.headers = headers_cls([(key, value.encode("latin-1")) for key, value in file.headers])
        else:
            raw_items = []
            if headers is not None:
                items = headers.items() if hasattr(headers, "items") else headers
                for k, v in items:
                    key = k.decode("latin-1").lower() if isinstance(k, bytes) else str(k).lower()
                    val = v.decode("latin-1") if isinstance(v, bytes) else str(v)
                    raw_items.append((key, val))
            ctype = next((v for k, v in raw_items if k == "content-type"), None)
            adapter = _FileLikeUploadAdapter(
                file, filename=filename if filename is not None else getattr(file, "name", None),
                content_type=ctype, headers=raw_items, size=size,
            )
            self.file = _UploadBuffer(adapter)
            self.filename = adapter.filename
            self.content_type = adapter.content_type
            self.headers = headers_cls([(key, value.encode("latin-1")) for key, value in raw_items])

    def _is_disk(self) -> bool:
        return self.file._is_disk()

    @property
    def size(self):
        return self.file.size

    async def read(self, size=-1):
        if self.file._can_read_buffered(size):
            return self.file.read(size)
        if size is None or size < 0 or size >= _LARGE_READ_THRESHOLD:
            async with _large_read_semaphore():
                return await asyncio.to_thread(self.file.read, size)
        return await asyncio.to_thread(self.file.read, size)

    async def write(self, data):
        # Writing to an in-memory upload can also roll it to disk.
        return await asyncio.to_thread(self.file.write, data)

    async def seek(self, offset, whence=0):
        if self.file._can_seek_buffered(offset, whence):
            return self.file.seek(offset, whence)
        return await asyncio.to_thread(self.file.seek, offset, whence)

    async def save_to(self, path) -> int:
        """Save the uploaded file directly to `path` (O(1) hard-link on same FS when disk-spooled)."""
        return await asyncio.to_thread(self.file.save_to, path)

    async def close(self):
        if self.file._is_disk():
            await asyncio.to_thread(self.file.close)
        else:
            self.file.close()

    def __repr__(self):
        return f"UploadFile(filename={self.filename!r}, content_type={self.content_type!r})"


class FormData(Mapping):
    """Starlette/FastAPI-compatible multi-dict returned by `await request.form()`."""

    def __init__(self, items):
        self._list = list(items)
        self._dict = {}
        for key, value in self._list:
            self._dict[key] = value

    def __getitem__(self, key):
        return self._dict[key]

    def __iter__(self):
        return iter(self._dict)

    def __len__(self):
        return len(self._dict)

    def getlist(self, key):
        return [value for k, value in self._list if k == key]

    def multi_items(self):
        return list(self._list)

    async def close(self):
        for _, value in self._list:
            if isinstance(value, UploadFile):
                await value.close()


_SEQUENCE_ORIGINS = (list, tuple, set, frozenset, Sequence)
_VALIDATION_KEYS = ("ge", "gt", "le", "lt", "min_length", "max_length", "pattern", "regex")


def _is_upload_type(tp) -> bool:
    if tp is UploadFile:
        return True
    if isinstance(tp, type):
        if issubclass(tp, UploadFile):
            return True
        if tp.__name__ == "UploadFile" and hasattr(tp, "read"):
            return True
    return False


def is_upload_annotation(annotation) -> bool:
    """Return True if annotation represents UploadFile, Optional[UploadFile], or Sequence[UploadFile]."""
    if annotation is inspect.Parameter.empty:
        return False
    inner = annotation
    if get_origin(inner) in (Union, UnionType):
        options = tuple(part for part in get_args(inner) if part is not type(None))
        if len(options) != 1:
            return False
        inner = options[0]
    if _is_upload_type(inner):
        return True
    origin = get_origin(inner)
    if origin in _SEQUENCE_ORIGINS:
        args = get_args(inner)
        if args:
            elem = args[0]
            if get_origin(elem) in (Union, UnionType):
                opts = tuple(part for part in get_args(elem) if part is not type(None))
                elem = opts[0] if len(opts) == 1 else elem
            return _is_upload_type(elem)
    return False


class Binding:
    def __init__(self, name, annotation, default, marker, path_names):
        self.source = marker.source
        self.alias = marker.alias or (name.replace("_", "-")
                                      if isinstance(marker, Header) and marker.convert_underscores else name)
        self.default = marker.default if not isinstance(default, Query) and default is inspect.Parameter.empty else default
        if isinstance(default, Query):
            self.default = default.default
        if self.source == "path" and (self.alias not in path_names or self.default is not inspect.Parameter.empty):
            raise TypeError("Path parameters require a matching template name and no default")
        if self.source != "path" and name in path_names:
            raise TypeError("A route path parameter must use Path")
        self.description = marker.description
        if annotation is inspect.Parameter.empty:
            self.annotation = bytes if self.source == "file" else str
        else:
            self.annotation = annotation
        inner = self.annotation
        self.nullable = False
        if get_origin(inner) in (Union, UnionType):
            args = get_args(inner)
            self.nullable = type(None) in args
            options = tuple(part for part in args if part is not type(None))
            if len(options) == 1:
                inner = options[0]
        origin = get_origin(inner)
        if inner in (list, tuple, set, frozenset):
            self.sequence = True
            self.item = UploadFile if self.source == "file" else str
        else:
            self.sequence = origin in _SEQUENCE_ORIGINS
            seq_args = get_args(inner) if self.sequence else ()
            self.item = seq_args[0] if seq_args else (UploadFile if self.source == "file" and self.sequence else inner)
        self.adapter = None
        self.native_adapter = None
        self.constraints = marker.constraints
        self.metadata = {k: v for k, v in marker.constraints.items() if k not in _VALIDATION_KEYS}
        val_constraints = {k: v for k, v in marker.constraints.items() if k in _VALIDATION_KEYS}
        if "regex" in val_constraints:
            val_constraints.setdefault("pattern", val_constraints.pop("regex"))
        if self.source == "file":
            if self.item is Any or self.item is object:
                self.item = UploadFile
            elif not (_is_upload_type(self.item) or self.item is bytes):
                raise TypeError("File parameters require UploadFile or bytes")
        else:
            try:
                from pydantic import Field, TypeAdapter
            except ImportError:
                field_info = FieldInfo(**val_constraints) if val_constraints else None
                if val_constraints or self.item not in (str, int, float, bool):
                    self.native_adapter = NativeAdapter(self.annotation, field_info)
            else:
                schema_type = Annotated[self.annotation, Field(**val_constraints)] if val_constraints else self.annotation
                self.adapter = TypeAdapter(schema_type)

    @property
    def required(self):
        return self.default is inspect.Parameter.empty

    def schema(self):
        if self.source == "file":
            scalar = {"type": "string", "format": "binary", "contentMediaType": "application/octet-stream"}
            schema = {"type": "array", "items": scalar} if self.sequence else scalar
        elif self.adapter is not None:
            schema = self.adapter.json_schema()
        elif self.native_adapter is not None:
            schema = self.native_adapter.json_schema()
        else:
            scalar = {"type": {str: "string", int: "integer", float: "number", bool: "boolean"}.get(self.item, "string")}
            schema = {"type": "array", "items": scalar} if self.sequence else scalar
        if self.metadata.get("title"):
            schema["title"] = self.metadata["title"]
        if self.metadata.get("deprecated"):
            schema["deprecated"] = True
        if "examples" in self.metadata:
            schema["examples"] = self.metadata["examples"]
        elif "example" in self.metadata:
            schema["examples"] = [self.metadata["example"]]
        return schema

    async def value(self, job, uploads=None):
        http_exception, bool_map, _ = _native_helpers()
        loc = ["body" if self.source in ("file", "form") else self.source, self.alias]
        if self.source == "file":
            raw_files = job.uploaded_files(self.alias)
            if self.item is bytes:
                values = []
                for file in raw_files:
                    if file.rolled:
                        values.append(await asyncio.to_thread(file.read))
                    else:
                        values.append(file.read())
                if not values:
                    raw_fields = job.parameter_values("form", self.alias)
                    if raw_fields:
                        values = [text.encode("utf-8") for text in raw_fields]
            else:
                values = [UploadFile(file) for file in raw_files]
                if uploads is not None:
                    uploads.extend(values)
        else:
            values = job.parameter_values(self.source, self.alias)
        if not values:
            if self.required:
                raise http_exception(422, [{"type": "missing", "loc": loc, "msg": "Field required", "input": None}])
            return self.default
        value = values if self.sequence else values[-1]
        if self.source == "file":
            return value
        if self.adapter is not None:
            from pydantic import ValidationError
            try:
                return self.adapter.validate_python(value)
            except ValidationError as error:
                from .native import _validation_details
                raise http_exception(422, _validation_details(error, loc, input_value=value)) from error
        if self.native_adapter is not None:
            try:
                return self.native_adapter.validate_python(value)
            except SchemaValidationError as error:
                from .native import _validation_details
                raise http_exception(422, _validation_details(error, loc, input_value=value)) from error
        try:
            convert = (lambda text: bool_map[text.lower()]) if self.item is bool else self.item
            return [convert(item) for item in value] if self.sequence else convert(value)
        except (KeyError, ValueError) as error:
            raise http_exception(422, [{"type": "value_error", "loc": loc,
                                        "msg": "Invalid parameter", "input": value}]) from error
