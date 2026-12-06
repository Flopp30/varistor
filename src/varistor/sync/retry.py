"""Retry of sync calls."""

import typing as t
from collections.abc import Callable

from varistor._internal.retry import BaseRetry, BaseRetryExecutor
from varistor.outcome import capture
from varistor.sync.backend import SystemBackend
from varistor.sync.context import Context
from varistor.sync.decorate import decorate

__all__ = ['Retry']

F = t.TypeVar('F', bound=Callable[..., t.Any])


class Retry(BaseRetry):
    """Repeat attempts whose outcome matches `on`, pausing by `backoff`, until `stop`.

    `Permanent` is never retried. When retrying stops, the last outcome goes to the caller:
    the last exception is raised or the last result is returned.
    """

    def __call__(self, fn: F) -> F:
        """Decorate a sync function with this policy alone."""
        return t.cast(F, decorate(fn, RetryExecutor(self), backend=SystemBackend()))


class RetryExecutor(BaseRetryExecutor):
    def __call__(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        start = ctx.backend.now()
        while True:
            outcome = capture(lambda: call_next(ctx))
            if not self._policy.handles(outcome):
                return outcome.unwrap()
            delay = self._policy.delay(outcome, ctx.attempt, ctx.backend.now() - start)
            if delay is None:
                self._exhausted(ctx, outcome)
                return outcome.unwrap()
            self._attempted(ctx, delay, outcome)
            ctx.backend.sleep(delay)
            ctx.attempt += 1
