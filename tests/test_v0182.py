"""First-step dispatcher contracts for immediate and suspended handlers."""

import asyncio

import pytest

from hutaoapi.rust import _native


def step(coro):
    job = _native.local_request("GET", "/", "", [], [], b"")
    return _native.start_scalar(job, coro, 200, str)


def test_return_values_and_exact_dict():
    class Custom(dict):
        pass

    async def immediate(value):
        return value

    assert step(immediate({"value": object()})) is None
    for value in (None, False, "text", Custom()):
        done, result = step(immediate(value))
        assert done and result is value


def test_suspend_and_resume():
    async def wait():
        await asyncio.sleep(0)
        return 42

    coro = wait()
    assert step(coro) == (False, None)
    assert step(coro) == (True, 42)


def test_exception_and_cancellation():
    async def fail(error):
        raise error

    for error in (ValueError(), asyncio.CancelledError()):
        with pytest.raises(type(error)) as caught:
            step(fail(error))
        assert caught.value is error
