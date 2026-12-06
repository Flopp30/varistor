"""Pipeline of sync calls: named slots assembled in one canonical order."""

import copy
import typing as t
from collections.abc import Callable, Sequence

from varistor._internal.chain import assemble
from varistor.events import Events
from varistor.sync.backend import SystemBackend
from varistor.sync.bulkhead import Bulkhead, BulkheadExecutor
from varistor.sync.cache import Cache, CacheExecutor
from varistor.sync.circuit_breaker import CircuitBreaker, CircuitBreakerExecutor
from varistor.sync.decorate import decorate
from varistor.sync.fallback import Fallback, FallbackExecutor
from varistor.sync.interfaces import Backend
from varistor.sync.middleware import Middleware
from varistor.sync.rate_limiter import RateLimiter, RateLimiterExecutor
from varistor.sync.retry import Retry, RetryExecutor

__all__ = ['Pipeline']

R = t.TypeVar('R')
P = t.ParamSpec('P')
F = t.TypeVar('F', bound=Callable[..., t.Any])


class Pipeline:
    """Pipeline of sync calls. Slots run in canonical order whatever the argument order."""

    def __init__(
        self,
        *,
        fallback: Fallback | None = None,
        cache: Cache | None = None,
        retry: Retry | None = None,
        circuit_breaker: CircuitBreaker | None = None,
        rate_limiter: RateLimiter | None = None,
        bulkhead: Bulkhead | None = None,
        middleware: Sequence[Middleware] = (),
        backend: Backend | None = None,
        events: Events | None = None,
    ) -> None:
        for mw in middleware:
            if not isinstance(mw, Middleware):
                raise TypeError(f'Pipeline expects varistor.sync.Middleware subclasses, got {mw!r}')
        self._backend = backend if backend is not None else SystemBackend()
        self._events = events
        self._cache = cache
        self._operation: str | None = None
        slots = [
            ('fallback', None if fallback is None else FallbackExecutor(fallback)),
            ('cache', None if cache is None else CacheExecutor(cache)),
            ('retry', None if retry is None else RetryExecutor(retry)),
            (
                'circuit_breaker',
                None if circuit_breaker is None else CircuitBreakerExecutor(circuit_breaker),
            ),
            ('rate_limiter', None if rate_limiter is None else RateLimiterExecutor(rate_limiter)),
            ('bulkhead', None if bulkhead is None else BulkheadExecutor(bulkhead)),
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
        """Decorate a sync function."""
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

    def call(self, fn: Callable[..., R], *args: t.Any, **kwargs: t.Any) -> R:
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
        return wrapped(*args, **kwargs)

    def invalidate(self, fn: Callable[P, t.Any], /, *args: P.args, **kwargs: P.kwargs) -> None:
        """Remove the cached result of `fn(*args, **kwargs)` called through this pipeline.

        The key is built as for the call, with the name given by `named()`.
        Unlike a call, a failing storage raises.
        """
        if self._cache is None:
            raise TypeError('the pipeline has no cache')
        self._cache.invalidate_operation(self._operation, fn, *args, **kwargs)
