"""Test doubles of async code: a backend on virtual time."""

import asyncio
from contextlib import AbstractAsyncContextManager
from types import TracebackType

from varistor.aio.backend import AsyncioBackend
from varistor.errors import VaristorTimeoutError
from varistor.testing import FakeClock

__all__ = ['FakeBackend']


class _FakeTimeoutScope:
    def __init__(self, clock: FakeClock, seconds: float) -> None:
        self._clock = clock
        self._seconds = seconds
        self._active = False
        self._cancelled = False

    async def __aenter__(self) -> None:
        task = asyncio.current_task()
        if task is None:
            raise RuntimeError('timeout_scope() must be used inside a task')
        loop = asyncio.get_running_loop()
        self._task = task
        self._cancelling = task.cancelling()
        self._active = True
        # The timer may fire inside this very task (its own sleep or `clock.advance()`),
        # so the cancellation is delivered from the loop, once the task yields.
        self._timer = self._clock._call_at(
            self._clock.now() + self._seconds,
            lambda: loop.call_soon(self._cancel),
        )

    def _cancel(self) -> None:
        if self._active:
            self._cancelled = True
            self._task.cancel()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self._active = False
        self._timer.cancel()
        if not self._cancelled:
            return
        # Undo our cancellation; a timeout only if nobody else cancelled the task too.
        if self._task.uncancel() <= self._cancelling and exc_type is asyncio.CancelledError:
            raise VaristorTimeoutError from None


class FakeBackend(AsyncioBackend):
    """Async backend on virtual time.

    `sleep()` advances the clock and yields control once. `timeout_scope()` expires when
    the clock passes its deadline; a sleep inside the scope stops exactly at the deadline.
    """

    def __init__(self, clock: FakeClock) -> None:
        self._clock = clock

    def now(self) -> float:
        return self._clock.now()

    async def sleep(self, seconds: float) -> None:
        target = self._clock.now() + max(seconds, 0.0)
        while self._clock._step(target):
            await asyncio.sleep(0)  # a fired timer may have cancelled this task
        await asyncio.sleep(0)

    def timeout_scope(self, seconds: float) -> AbstractAsyncContextManager[None]:
        return _FakeTimeoutScope(self._clock, seconds)
