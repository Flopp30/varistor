"""Default backend of async code: asyncio."""

import asyncio
import time
import typing as t
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from types import TracebackType

from varistor.errors import VaristorTimeoutError

__all__ = ['AsyncioBackend']


class _AsyncioTimeoutScope:
    def __init__(self, seconds: float) -> None:
        self._timeout = asyncio.timeout(seconds)

    async def __aenter__(self) -> None:
        await self._timeout.__aenter__()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            await self._timeout.__aexit__(exc_type, exc, tb)
        except TimeoutError as error:  # raised only when this timeout expired
            raise VaristorTimeoutError from error


class _AsyncioTaskGroup:
    def __init__(self) -> None:
        self._group = asyncio.TaskGroup()
        self._tasks: list[asyncio.Task[t.Any]] = []

    async def __aenter__(self) -> t.Self:
        await self._group.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self._group.__aexit__(exc_type, exc, tb)

    def start_soon(self, fn: Callable[[], Awaitable[t.Any]]) -> None:
        async def run() -> t.Any:
            return await fn()

        self._tasks.append(self._group.create_task(run()))

    def cancel(self) -> None:
        for task in self._tasks:
            task.cancel()


class AsyncioBackend:
    def now(self) -> float:
        return time.monotonic()

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)

    def timeout_scope(self, seconds: float) -> AbstractAsyncContextManager[None]:
        return _AsyncioTimeoutScope(seconds)

    def task_group(self) -> _AsyncioTaskGroup:
        return _AsyncioTaskGroup()
