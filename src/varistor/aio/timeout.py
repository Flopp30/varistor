"""Timeout: limit the duration of a step."""

import asyncio
import logging
import typing as t
from collections.abc import Awaitable, Callable

from varistor._internal.notify import notify
from varistor.aio.backend import AsyncioBackend
from varistor.aio.context import Context
from varistor.aio.decorate import decorate
from varistor.errors import VaristorTimeoutError
from varistor.events import Events, Listener, TimeoutExceeded

__all__ = ['Timeout']

F = t.TypeVar('F', bound=Callable[..., t.Any])

_logger = logging.getLogger('varistor')


class Timeout:
    """Raise `VaristorTimeoutError` when the step takes longer than `seconds`.

    `cancel` cancels the step and waits for it to finish; `abandon` raises at once and
    lets the step run on in the background.
    """

    def __init__(
        self,
        seconds: float,
        *,
        strategy: t.Literal['cancel', 'abandon'] = 'cancel',
        name: str = 'timeout',
        events: Events | None = None,
        on_timeout: Listener[TimeoutExceeded] | None = None,
    ) -> None:
        if seconds <= 0:
            raise ValueError(f'seconds must be positive, got {seconds}')
        if strategy not in ('cancel', 'abandon'):
            raise ValueError(f"strategy must be 'cancel' or 'abandon', got {strategy!r}")
        self.seconds = seconds
        self.strategy = strategy
        self.name = name
        self.events = events
        self.on_timeout = on_timeout

    def __call__(self, fn: F) -> F:
        """Decorate an `async def` function with this policy alone."""
        return t.cast(F, decorate(fn, TimeoutExecutor(self), backend=AsyncioBackend()))

    def __repr__(self) -> str:
        return f'Timeout({self.seconds}, strategy={self.strategy!r})'


class TimeoutExecutor:
    def __init__(self, policy: Timeout) -> None:
        self._policy = policy
        # Abandoned steps still running; the reference keeps them from being collected.
        self._abandoned: set[asyncio.Task[t.Any]] = set()

    async def __call__(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        seconds = self._policy.seconds
        outer_deadline = ctx.deadline
        deadline = ctx.backend.now() + seconds
        ctx.deadline = deadline if outer_deadline is None else min(outer_deadline, deadline)
        try:
            async with ctx.backend.timeout_scope(seconds):
                if self._policy.strategy == 'cancel':
                    return await call_next(ctx)
                task = asyncio.ensure_future(call_next(ctx))
                try:
                    await asyncio.wait([task])  # cancelling the wait leaves the task running
                    return task.result()
                except asyncio.CancelledError:  # the wait is cancelled, the step runs on
                    self._abandoned.add(task)
                    task.add_done_callback(self._forget)
                    raise
        except VaristorTimeoutError:
            if ctx.backend.now() >= deadline:  # this timeout, not a nested one
                notify(
                    ctx,
                    TimeoutExceeded,
                    policy=self._policy.name,
                    events=self._policy.events,
                    callback=self._policy.on_timeout,
                    seconds=self._policy.seconds,
                )
            raise
        finally:
            ctx.deadline = outer_deadline

    def _forget(self, task: asyncio.Task[t.Any]) -> None:
        self._abandoned.discard(task)
        if not task.cancelled() and task.exception() is not None:
            _logger.error('abandoned step failed', exc_info=task.exception())
