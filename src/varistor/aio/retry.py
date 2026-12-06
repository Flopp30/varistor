"""Retry of async calls."""

import typing as t
from collections.abc import Awaitable, Callable

from varistor._internal.retry import BaseRetry, BaseRetryExecutor
from varistor.aio.backend import AsyncioBackend
from varistor.aio.context import Context
from varistor.aio.decorate import decorate
from varistor.outcome import capture_async

__all__ = ['Retry']

F = t.TypeVar('F', bound=Callable[..., t.Any])


class Retry(BaseRetry):
    """Repeat attempts whose outcome matches `on`, pausing by `backoff`, until `stop`.

    `Permanent` is never retried. When retrying stops, the last outcome goes to the caller:
    the last exception is raised or the last result is returned.
    """

    def __call__(self, fn: F) -> F:
        """Decorate an `async def` function with this policy alone."""
        return t.cast(F, decorate(fn, RetryExecutor(self), backend=AsyncioBackend()))


class RetryExecutor(BaseRetryExecutor):
    async def __call__(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        start = ctx.backend.now()
        while True:
            outcome = await capture_async(lambda: call_next(ctx))
            if not self._policy.handles(outcome):
                return outcome.unwrap()
            now = ctx.backend.now()
            remaining = None if ctx.deadline is None else ctx.deadline - now
            delay = self._policy.delay(outcome, ctx.attempt, now - start, remaining)
            if delay is None:
                self._exhausted(ctx, outcome)
                return outcome.unwrap()
            self._attempted(ctx, delay, outcome)
            await ctx.backend.sleep(delay)
            ctx.attempt += 1
