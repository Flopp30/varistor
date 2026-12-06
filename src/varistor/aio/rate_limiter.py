"""RateLimiter of async calls."""

import typing as t
from collections.abc import Awaitable, Callable

from varistor._internal import rate_limiter
from varistor._internal.circuit_breaker import WhenStorageDown
from varistor._internal.rate_limiter import BaseRateLimiter, BaseRateLimiterExecutor
from varistor.aio.backend import AsyncioBackend
from varistor.aio.context import Context
from varistor.aio.decorate import decorate
from varistor.aio.interfaces import RateLimiterStorage
from varistor.events import (
    CallRejected,
    Events,
    Listener,
    RateLimiterStorageFailed,
    RateLimitWaited,
)
from varistor.strategies.rate import Rate

__all__ = ['MemoryRateLimiterStorage', 'RateLimiter']

F = t.TypeVar('F', bound=Callable[..., t.Any])


class MemoryRateLimiterStorage:
    """In-memory limits behind the async protocol; never blocks the event loop."""

    def __init__(self) -> None:
        self._memory = rate_limiter.MemoryRateLimiterStorage()

    async def rate_acquire(self, key: str, rate: Rate, now: float, max_wait: float) -> float:
        return self._memory.rate_acquire(key, rate, now, max_wait)


class RateLimiter(BaseRateLimiter[Context]):
    """Run calls no more often than `rate`.

    A call that has to wait for a permit longer than `max_wait` or past `ctx.deadline`
    fails at once with `VaristorRateLimitedError`; a shorter wait is reserved and slept.
    `key` splits the limit: one state per value, stored as `'{name}:{key}'`.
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
        """Decorate an `async def` function with this policy alone."""
        return t.cast(F, decorate(fn, RateLimiterExecutor(self), backend=AsyncioBackend()))


class RateLimiterExecutor(BaseRateLimiterExecutor[RateLimiter]):
    def __init__(self, policy: RateLimiter) -> None:
        if not isinstance(policy, RateLimiter):
            raise TypeError(f'varistor.aio needs varistor.aio.RateLimiter, got {type(policy)}')
        super().__init__(policy)

    async def __call__(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        key = self._policy.storage_key(ctx)
        now = ctx.backend.now()
        max_wait = self._policy.max_wait
        if ctx.deadline is not None:
            max_wait = max(0.0, min(max_wait, ctx.deadline - now))
        try:
            delay = await self._policy.storage.rate_acquire(key, self._policy.rate, now, max_wait)
        except Exception as exc:
            delay = self._acquire_offline(ctx, key, now, max_wait, exc)
        else:
            self._storage_answered(ctx)
        if delay > max_wait:
            self._reject(ctx, delay)
        if delay > 0:
            self._waited(ctx, key, delay)
            await ctx.backend.sleep(delay)
        return await call_next(ctx)
