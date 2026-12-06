"""Fallback of sync calls."""

import inspect
import typing as t
from collections.abc import Callable

from varistor._internal.fallback import BaseFallback, BaseFallbackExecutor
from varistor.outcome import Outcome, capture
from varistor.sync.backend import SystemBackend
from varistor.sync.context import Context
from varistor.sync.decorate import decorate

__all__ = ['Factory', 'Fallback']

F = t.TypeVar('F', bound=Callable[..., t.Any])

Factory: t.TypeAlias = Callable[[Context, Outcome[t.Any]], t.Any]


class Fallback(BaseFallback[Factory]):
    """Replace an outcome that matches `on` with `value` or with what `factory` returns.

    `factory(ctx, outcome)` is a sync function.
    If the factory fails, its exception goes out with the replaced one as `__cause__`.
    """

    def __call__(self, fn: F) -> F:
        """Decorate a sync function with this policy alone."""
        return t.cast(F, decorate(fn, FallbackExecutor(self), backend=SystemBackend()))


class FallbackExecutor(BaseFallbackExecutor[Fallback]):
    def __init__(self, policy: Fallback) -> None:
        if inspect.iscoroutinefunction(policy.factory):
            raise TypeError(f'{policy.factory!r} is a coroutine function, sync code needs a def')
        super().__init__(policy)

    def __call__(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        outcome = capture(lambda: call_next(ctx))
        if not self._policy.on(outcome):
            return outcome.unwrap()
        self._used(ctx, outcome)
        if self._policy.factory is None:
            return self._policy.value
        try:
            return self._policy.factory(ctx, outcome)
        except Exception as exc:
            raise exc from outcome.exception
