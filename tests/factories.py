import typing as t
from collections.abc import Callable

import varistor.aio.testing
from varistor import aio, sync
from varistor._internal.context import Call
from varistor.sync.testing import FakeBackend
from varistor.testing import FakeClock


def make_fake_backend(clock: FakeClock | None = None) -> FakeBackend:
    """Sync backend on `clock`, or on a new clock when the test does not look at time."""
    return FakeBackend(clock if clock is not None else FakeClock())


def make_async_fake_backend(clock: FakeClock | None = None) -> varistor.aio.testing.FakeBackend:
    """Async backend on `clock`, or on a new clock when the test does not look at time."""
    return varistor.aio.testing.FakeBackend(clock if clock is not None else FakeClock())


def make_ctx(fn: Callable[..., t.Any] = len) -> sync.Context:
    return sync.Context(operation='op', call=Call(fn, (), {}), backend=make_fake_backend())


def make_async_ctx(fn: Callable[..., t.Any] = len) -> aio.Context:
    return aio.Context(operation='op', call=Call(fn, (), {}), backend=make_async_fake_backend())


class Script:
    """Test function that plays `steps` in order: raises exceptions, returns other values."""

    def __init__(self, *steps: t.Any) -> None:
        self.steps = list(steps)
        self.calls = 0

    def __call__(self) -> t.Any:
        step = self.steps[self.calls]
        self.calls += 1
        if isinstance(step, BaseException):
            raise step
        return step
