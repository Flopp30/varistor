"""Fallback of async calls."""

import inspect
import typing as t
from collections.abc import Awaitable, Callable

from varistor._internal.fallback import BaseFallback, BaseFallbackExecutor
from varistor.aio.backend import AsyncioBackend
from varistor.aio.context import Context
from varistor.aio.decorate import decorate
from varistor.outcome import Outcome, capture_async

__all__ = ['Factory', 'Fallback']

F = t.TypeVar('F', bound=Callable[..., t.Any])

Factory: t.TypeAlias = Callable[[Context, Outcome[t.Any]], Awaitable[t.Any]]


class Fallback(BaseFallback[Factory]):
    """Replace an outcome that matches `on` with `value` or with what `factory` returns.

    `factory(ctx, outcome)` is an `async def` function.
    If the factory fails, its exception goes out with the replaced one as `__cause__`.
    """

    def __call__(self, fn: F) -> F:
        """Decorate an `async def` function with this policy alone."""
        return t.cast(F, decorate(fn, FallbackExecutor(self), backend=AsyncioBackend()))


class FallbackExecutor(BaseFallbackExecutor[Fallback]):
    def __init__(self, policy: Fallback) -> None:
        if policy.factory is not None and not inspect.iscoroutinefunction(policy.factory):
            raise TypeError(f'{policy.factory!r} is not a coroutine function, async code needs one')
        super().__init__(policy)

    async def __call__(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        outcome = await capture_async(lambda: call_next(ctx))
        if not self._policy.on(outcome):
            return outcome.unwrap()
        self._used(ctx, outcome)
        if self._policy.factory is None:
            return self._policy.value
        try:
            return await self._policy.factory(ctx, outcome)
        except Exception as exc:
            raise exc from outcome.exception
