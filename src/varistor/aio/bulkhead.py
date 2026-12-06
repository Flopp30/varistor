"""Bulkhead of async calls: for asyncio tasks."""

import asyncio
import typing as t
from collections.abc import Awaitable, Callable

from varistor._internal.bulkhead import BaseBulkhead, BaseBulkheadExecutor
from varistor.aio.backend import AsyncioBackend
from varistor.aio.context import Context
from varistor.aio.decorate import decorate
from varistor.events import CallRejected, Events, Listener

__all__ = ['Bulkhead']

F = t.TypeVar('F', bound=Callable[..., t.Any])


class Bulkhead(BaseBulkhead):
    """Run at most `max_concurrent` async calls at once; for asyncio tasks.

    A call that finds no free slot waits in a queue of `max_queue` calls for up to
    `max_wait` seconds (`None`: without limit); otherwise `VaristorBulkheadFullError`.
    The queue is not FIFO.
    """

    def __init__(
        self,
        max_concurrent: int,
        *,
        max_queue: int = 0,
        max_wait: float | None = None,
        name: str = 'bulkhead',
        events: Events | None = None,
        on_reject: Listener[CallRejected] | None = None,
    ) -> None:
        super().__init__(
            max_concurrent,
            max_queue=max_queue,
            max_wait=max_wait,
            name=name,
            events=events,
            on_reject=on_reject,
        )
        self._slots = asyncio.Semaphore(max_concurrent)

    async def acquire(self) -> bool:
        """Take a slot, waiting in the queue if there is room; `False` when full."""
        if not self._slots.locked():
            await self._slots.acquire()
            return True
        if self._queued >= self.max_queue:
            return False
        self._queued += 1
        try:
            async with asyncio.timeout(self.max_wait):
                await self._slots.acquire()
        except TimeoutError:
            return False
        finally:
            self._queued -= 1
        return True

    def release(self) -> None:
        """Give back a slot taken by `acquire()`."""
        self._slots.release()

    def __call__(self, fn: F) -> F:
        """Decorate an `async def` function with this policy alone."""
        return t.cast(F, decorate(fn, BulkheadExecutor(self), backend=AsyncioBackend()))


class BulkheadExecutor(BaseBulkheadExecutor[Bulkhead]):
    def __init__(self, policy: Bulkhead) -> None:
        if not isinstance(policy, Bulkhead):
            raise TypeError(f'varistor.aio needs varistor.aio.Bulkhead, got {type(policy)}')
        super().__init__(policy)

    async def __call__(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        if not await self._policy.acquire():
            self._reject(ctx)
        try:
            return await call_next(ctx)
        finally:
            self._policy.release()
