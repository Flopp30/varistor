"""Pipeline of async calls: named slots assembled in one canonical order."""

import copy
import typing as t
from collections.abc import Awaitable, Callable, Sequence

from varistor._internal.chain import assemble
from varistor.aio.backend import AsyncioBackend
from varistor.aio.bulkhead import Bulkhead, BulkheadExecutor
from varistor.aio.cache import Cache, CacheExecutor
from varistor.aio.circuit_breaker import CircuitBreaker, CircuitBreakerExecutor
from varistor.aio.decorate import decorate
from varistor.aio.fallback import Fallback, FallbackExecutor
from varistor.aio.hedge import Hedge, HedgeExecutor
from varistor.aio.interfaces import Backend
from varistor.aio.middleware import Middleware
from varistor.aio.rate_limiter import RateLimiter, RateLimiterExecutor
from varistor.aio.retry import Retry, RetryExecutor
from varistor.aio.timeout import Timeout, TimeoutExecutor
from varistor.events import Events

__all__ = ['Pipeline']

R = t.TypeVar('R')
P = t.ParamSpec('P')
F = t.TypeVar('F', bound=Callable[..., t.Any])


class Pipeline:
    """Pipeline of async calls. Slots run in canonical order whatever the argument order."""

    def __init__(
        self,
        *,
        fallback: Fallback | None = None,
        cache: Cache | None = None,
        total_attempts_timeout: float | Timeout | None = None,
        retry: Retry | None = None,
        circuit_breaker: CircuitBreaker | None = None,
        hedge: Hedge | None = None,
        rate_limiter: RateLimiter | None = None,
        bulkhead: Bulkhead | None = None,
        attempt_timeout: float | Timeout | None = None,
        middleware: Sequence[Middleware] = (),
        backend: Backend | None = None,
        events: Events | None = None,
    ) -> None:
        for mw in middleware:
            if not isinstance(mw, Middleware):
                raise TypeError(f'Pipeline expects varistor.aio.Middleware subclasses, got {mw!r}')
        if isinstance(total_attempts_timeout, int | float):
            total_attempts_timeout = Timeout(total_attempts_timeout)
        if isinstance(attempt_timeout, int | float):
            attempt_timeout = Timeout(attempt_timeout)
        self._backend = backend if backend is not None else AsyncioBackend()
        self._events = events
        self._cache = cache
        self._operation: str | None = None
        slots = [
            ('fallback', None if fallback is None else FallbackExecutor(fallback)),
            ('cache', None if cache is None else CacheExecutor(cache)),
            (
                'total_attempts_timeout',
                None if total_attempts_timeout is None else TimeoutExecutor(total_attempts_timeout),
            ),
            ('retry', None if retry is None else RetryExecutor(retry)),
            (
                'circuit_breaker',
                None if circuit_breaker is None else CircuitBreakerExecutor(circuit_breaker),
            ),
            ('hedge', None if hedge is None else HedgeExecutor(hedge)),
            (
                'rate_limiter',
                None if rate_limiter is None else RateLimiterExecutor(rate_limiter),
            ),
            ('bulkhead', None if bulkhead is None else BulkheadExecutor(bulkhead)),
            (
                'attempt_timeout',
                None if attempt_timeout is None else TimeoutExecutor(attempt_timeout),
            ),
        ]
        self._step = assemble(slots, middleware, Middleware)

    def named(self, operation: str) -> t.Self:
        """The same pipeline that names its calls `operation` instead of `module.qualname`.

        The name goes to events, metrics, spans and cache keys: remove cached results with
        `invalidate` of the named pipeline, not of the cache.
        """
        named = copy.copy(self)
        named._operation = operation
        return named

    def __call__(self, fn: F) -> F:
        """Decorate an `async def` function."""
        if self._cache is not None:
            self._cache.check(fn)
        wrapped = decorate(
            fn,
            self._step,
            backend=self._backend,
            events=self._events,
            operation=self._operation,
        )
        return t.cast(F, wrapped)

    async def call(
        self,
        fn: Callable[..., Awaitable[R]],
        *args: t.Any,
        **kwargs: t.Any,
    ) -> R:
        """Call `fn` once through the pipeline."""
        if self._cache is not None:
            self._cache.check(fn)
        wrapped = decorate(
            fn,
            self._step,
            backend=self._backend,
            events=self._events,
            operation=self._operation,
        )
        return await wrapped(*args, **kwargs)

    async def invalidate(
        self,
        fn: Callable[P, Awaitable[t.Any]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> None:
        """Remove the cached result of `fn(*args, **kwargs)` called through this pipeline.

        The key is built as for the call, with the name given by `named()`.
        Unlike a call, a failing storage raises.
        """
        if self._cache is None:
            raise TypeError('the pipeline has no cache')
        await self._cache.invalidate_operation(self._operation, fn, *args, **kwargs)
