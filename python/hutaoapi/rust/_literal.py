"""Conservative native plans for literal and pure-scalar parameterized JSON GETs.

Never execute application code to probe it; strictly inspect CPython bytecode and
fail closed on live code swaps, profiling/tracing, or a stalled event loop.
"""

import dis
import inspect
import sys
import types

from . import _native

_SCALAR_CODES = {str: 0, int: 1, float: 2, bool: 3}


def _strip_coro_epilogue(ops):
    # CPython 3.12+ appends a compiler-generated StopIteration handler.
    if (
        len(ops) >= 3
        and ops[-2].opname == "CALL_INTRINSIC_1"
        and ops[-2].argrepr == "INTRINSIC_STOPITERATION_ERROR"
        and ops[-1].opname == "RERAISE"
    ):
        return ops[:-2]
    return ops


def _is_scalar_literal(value) -> bool:
    if value is None or type(value) is bool:
        return True
    if type(value) is int and value.bit_length() <= 63:
        return True
    if type(value) is float and value == value and abs(value) != float("inf"):
        return True
    if type(value) is str and len(value) <= 1024:
        return True
    return False


def _encode_default(default):
    if default is None:
        return (0, "")
    if type(default) is bool:
        return (1, "1" if default else "0")
    if type(default) is int and default.bit_length() <= 63:
        return (2, str(default))
    if type(default) is float and default == default and abs(default) != float("inf"):
        return (3, repr(default))
    if type(default) is str and len(default) <= 1024:
        return (4, default)
    return None


def literal_bytes(fn):
    if type(fn) is not types.FunctionType or fn.__dict__ or fn.__closure__:
        return None
    code = fn.__code__
    if (
        not code.co_flags & inspect.CO_COROUTINE
        or code.co_argcount
        or code.co_kwonlyargcount
        or code.co_flags & (inspect.CO_VARARGS | inspect.CO_VARKEYWORDS)
        or code.co_names
        or len(code.co_code) > 256
    ):
        return None
    ops = _strip_coro_epilogue(list(dis.get_instructions(code)))
    if len(ops) < 2 or ops[-1].opname != "RETURN_VALUE":
        return None
    stack = []
    for op in ops[:-2]:
        if op.opname in ("RETURN_GENERATOR", "POP_TOP", "RESUME", "GEN_START") and not stack:
            continue
        if op.opname not in ("LOAD_CONST", "LOAD_SMALL_INT"):
            return None
        stack.append(op.argval)
    build = ops[-2]
    if build.opname == "BUILD_MAP" and len(stack) == 2 * build.arg:
        keys, values = stack[::2], stack[1::2]
    elif build.opname == "BUILD_CONST_KEY_MAP" and len(stack) == build.arg + 1:
        keys, values = stack[-1], stack[:-1]
        if type(keys) is not tuple or len(keys) != len(values):
            return None
    else:
        return None
    if any(type(k) is not str or len(k) > 256 for k in keys):
        return None
    for value in values:
        if value is None or type(value) is bool:
            continue
        if type(value) is int and value.bit_length() <= 63:
            continue
        if type(value) is str and len(value) <= 1024:
            continue
        return None
    data = _native.json_dumps_bytes(dict(zip(keys, values)))
    return data if len(data) <= 4096 else None


def template_spec(fn, arg_specs):
    """Compile a pure-scalar parameterized coroutine returning a flat dict into a Rust TemplateSpec."""
    if not arg_specs or len(arg_specs) > 12:
        return None
    if type(fn) is not types.FunctionType or fn.__dict__ or fn.__closure__:
        return None
    code = fn.__code__
    if (
        not code.co_flags & inspect.CO_COROUTINE
        or code.co_flags & (inspect.CO_VARARGS | inspect.CO_VARKEYWORDS)
        or code.co_names
        or len(code.co_code) > 384
    ):
        return None
    empty = inspect.Parameter.empty
    param_indices = {}
    rust_params = []
    for idx, (name, source, annotation, default) in enumerate(arg_specs):
        kind = _SCALAR_CODES.get(annotation)
        if kind is None or source not in ("path", "query"):
            return None
        if default is empty:
            has_def, def_kind, def_str = False, 0, ""
        else:
            encoded = _encode_default(default)
            if encoded is None:
                return None
            has_def = True
            def_kind, def_str = encoded
        param_indices[name] = idx
        rust_params.append((name, source == "path", kind, has_def, def_kind, def_str))

    ops = _strip_coro_epilogue(list(dis.get_instructions(code)))
    if len(ops) < 2 or ops[-1].opname != "RETURN_VALUE":
        return None
    stack = []
    for op in ops[:-2]:
        if op.opname in ("RETURN_GENERATOR", "POP_TOP", "RESUME", "GEN_START") and not stack:
            continue
        if op.opname in ("LOAD_CONST", "LOAD_SMALL_INT"):
            stack.append(("const", op.argval))
        elif op.opname in ("LOAD_FAST", "LOAD_FAST_BORROW", "LOAD_FAST_CHECK"):
            var = op.argval
            if var not in param_indices:
                return None
            stack.append(("param", param_indices[var]))
        elif op.opname in ("LOAD_FAST_LOAD_FAST", "LOAD_FAST_BORROW_LOAD_FAST_BORROW"):
            a, b = op.argval
            if a not in param_indices or b not in param_indices:
                return None
            stack.append(("param", param_indices[a]))
            stack.append(("param", param_indices[b]))
        else:
            return None

    build = ops[-2]
    if build.opname == "BUILD_MAP" and len(stack) == 2 * build.arg:
        raw_keys, raw_vals = stack[::2], stack[1::2]
        if any(kind != "const" for kind, _ in raw_keys):
            return None
        keys = [v for _, v in raw_keys]
    elif build.opname == "BUILD_CONST_KEY_MAP" and len(stack) == build.arg + 1:
        k_kind, keys = stack[-1]
        raw_vals = stack[:-1]
        if k_kind != "const" or type(keys) is not tuple or len(keys) != len(raw_vals):
            return None
    else:
        return None

    if not keys or len(keys) > 24 or any(type(k) is not str or len(k) > 256 for k in keys):
        return None
    entries = []
    for key, (v_kind, v_val) in zip(keys, raw_vals):
        key_prefix = _native.json_dumps_bytes(key) + b":"
        if v_kind == "param":
            entries.append((key_prefix, v_val, b""))
        else:
            if not _is_scalar_literal(v_val):
                return None
            entries.append((key_prefix, None, _native.json_dumps_bytes(v_val)))
    return rust_params, entries


def literal_plans(native):
    if sys.implementation.name != "cpython" or sys.gettrace() or sys.getprofile():
        return None
    plans = []
    for index, (route, _, dispatch) in enumerate(native):
        method, path, ws, fixed, form = route
        if method != "GET" or ws or fixed is not None or form or "{" in path:
            continue
        try:
            data = literal_bytes(getattr(dispatch, "_literal_candidate", None))
        except (ValueError, TypeError, UnicodeError, IndexError, KeyError, OverflowError):
            continue
        if data is not None:
            plans.append((index, data))
            if len(plans) == 256:
                break
    return plans or None


def template_plans(native):
    if sys.implementation.name != "cpython" or sys.gettrace() or sys.getprofile():
        return None
    plans = []
    watched = []
    for index, (route, _, dispatch) in enumerate(native):
        method, _, ws, fixed, form = route
        if method != "GET" or ws or fixed is not None or form:
            continue
        cand = getattr(dispatch, "_template_candidate", None)
        if cand is None:
            continue
        fn, arg_specs = cand
        try:
            compiled = template_spec(fn, arg_specs)
        except (ValueError, TypeError, UnicodeError, IndexError, KeyError, OverflowError):
            continue
        if compiled is not None:
            rust_params, entries = compiled
            plans.append((index, rust_params, entries))
            watched.append(fn)
            if len(plans) == 256:
                break
    return (plans, watched) if plans else (None, [])


def maintain_plans(loop, server, native, plans=None, watched_fns=()):
    # No timer when nothing is eligible. Fail closed on a live code swap,
    # profiling, or a blocked loop. Normal dispatch remains available.
    checks = []
    seen = set()
    for index, _ in plans or ():
        fn = getattr(native[index][2], "_literal_candidate", None)
        if fn is not None and id(fn) not in seen:
            seen.add(id(fn))
            checks.append((fn, fn.__code__))
    for fn in watched_fns:
        if fn is not None and id(fn) not in seen:
            seen.add(id(fn))
            checks.append((fn, fn.__code__))
    timer = None

    def refresh():
        nonlocal timer
        if sys.gettrace() or sys.getprofile() or any(fn.__code__ is not code for fn, code in checks):
            return
        server.renew_literals()
        timer = loop.call_later(0.1, refresh)

    def cancel():
        if timer is not None:
            timer.cancel()

    refresh()
    return cancel
