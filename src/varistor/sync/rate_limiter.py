"""RateLimiter of sync calls."""

import typing as t
from collections.abc import Callable

from varistor._internal.circuit_breaker import WhenStorageDown
from varistor._internal.rate_limiter import (
    BaseRateLimiter,
    BaseRateLimiterExecutor,
    MemoryRateLimiterStorage,
)
from varistor.events import (
    CallRejected,
    Events,
    Listener,
    RateLimiterStorageFailed,
    RateLimitWaited,
)
from varistor.strategies.rate import Rate
from varistor.sync.backend import SystemBackend
from varistor.sync.context import Context
from varistor.sync.decorate import decorate
from varistor.sync.interfaces import RateLimiterStorage

__all__ = ['RateLimiter']

F = t.TypeVar('F', bound=Callable[..., t.Any])


class RateLimiter(BaseRateLimiter[Context]):
    """Run calls no more often than `rate`.

    A call that has to wait for a permit longer than `max_wait` fails at once with
    `VaristorRateLimitedError`; a shorter wait is reserved and slept. `key` splits the
    limit: one state per value, stored as `'{name}:{key}'`.
    """

    def __init__(
        self,
        rate: Rate,
        *,
        max_wait: float = 0,
        key: Callable[[Context], str] | None = None,
        storage: RateLimiterStorage | None = None,
        when_storage_down: WhenStorageDown = 'local',
        name: str = 'rate_limiter',
        events: Events | None = None,
        on_reject: Listener[CallRejected] | None = None,
        on_wait: Listener[RateLimitWaited] | None = None,
        on_storage_error: Listener[RateLimiterStorageFailed] | None = None,
    ) -> None:
        super().__init__(
            rate,
            max_wait=max_wait,
            key=key,
            when_storage_down=when_storage_down,
            name=name,
            events=events,
            on_reject=on_reject,
            on_wait=on_wait,
            on_storage_error=on_storage_error,
        )
        self.storage = storage if storage is not None else MemoryRateLimiterStorage()

    def __call__(self, fn: F) -> F:
        """Decorate a sync function with this policy alone."""
        return t.cast(F, decorate(fn, RateLimiterExecutor(self), backend=SystemBackend()))


class RateLimiterExecutor(BaseRateLimiterExecutor[RateLimiter]):
    def __init__(self, policy: RateLimiter) -> None:
        if not isinstance(policy, RateLimiter):
            raise TypeError(f'varistor.sync needs varistor.sync.RateLimiter, got {type(policy)}')
        super().__init__(policy)

    def __call__(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        key = self._policy.storage_key(ctx)
        now = ctx.backend.now()
        max_wait = self._policy.max_wait
        try:
            delay = self._policy.storage.rate_acquire(key, self._policy.rate, now, max_wait)
        except Exception as exc:
            delay = self._acquire_offline(ctx, key, now, max_wait, exc)
        else:
            self._storage_answered(ctx)
        if delay > max_wait:
            self._reject(ctx, delay)
        if delay > 0:
            self._waited(ctx, key, delay)
            ctx.backend.sleep(delay)
        return call_next(ctx)
