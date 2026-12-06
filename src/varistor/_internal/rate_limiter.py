"""RateLimiter: limit how often calls run, optionally per key."""

import threading
import typing as t
from collections.abc import Callable

from varistor._internal.circuit_breaker import WhenStorageDown
from varistor._internal.context import BaseContext
from varistor._internal.notify import notify
from varistor.errors import VaristorRateLimitedError
from varistor.events import (
    CallRejected,
    Events,
    Listener,
    RateLimiterStorageFailed,
    RateLimiterStorageRecovered,
    RateLimitWaited,
)
from varistor.outcome import Outcome
from varistor.strategies.rate import Rate, RateState

__all__ = ['BaseRateLimiter', 'BaseRateLimiterExecutor', 'MemoryRateLimiterStorage']

C = t.TypeVar('C', bound=BaseContext)


class MemoryRateLimiterStorage:
    """Limit states by key, created on first use; one lock for all of them."""

    def __init__(self) -> None:
        self._states: dict[str, RateState] = {}
        self._lock = threading.Lock()

    def rate_acquire(self, key: str, rate: Rate, now: float, max_wait: float) -> float:
        with self._lock:
            state = self._states.get(key)
            if state is None:
                state = self._states[key] = rate.new_state()
            return state.acquire(now, max_wait)


class BaseRateLimiter(t.Generic[C]):
    def __init__(
        self,
        rate: Rate,
        *,
        max_wait: float,
        key: Callable[[C], str] | None,
        when_storage_down: WhenStorageDown,
        name: str,
        events: Events | None,
        on_reject: Listener[CallRejected] | None,
        on_wait: Listener[RateLimitWaited] | None,
        on_storage_error: Listener[RateLimiterStorageFailed] | None,
    ) -> None:
        if max_wait < 0:
            raise ValueError(f'max_wait must be non-negative, got {max_wait}')
        if when_storage_down not in t.get_args(WhenStorageDown):
            raise ValueError(
                f"when_storage_down must be 'local', 'allow' or 'reject', got {when_storage_down!r}"
            )
        self.rate = rate
        self.max_wait = max_wait
        self.key = key
        self.name = name
        self.events = events
        self.on_reject = on_reject
        self.on_wait = on_wait
        self.when_storage_down = when_storage_down
        self.on_storage_error = on_storage_error
        self._storage_down = False
        self._local = MemoryRateLimiterStorage()  # the limits while the storage is down

    def storage_key(self, ctx: C) -> str:
        """Return the key of the limit this call takes a permit from."""
        return self.name if self.key is None else f'{self.name}:{self.key(ctx)}'

    def __repr__(self) -> str:
        return f'RateLimiter({self.rate!r}, max_wait={self.max_wait})'


L = t.TypeVar('L', bound=BaseRateLimiter[t.Any])


class BaseRateLimiterExecutor(t.Generic[L]):
    def __init__(self, policy: L) -> None:
        self._policy = policy

    def _waited(self, ctx: BaseContext, key: str, delay: float) -> None:
        notify(
            ctx,
            RateLimitWaited,
            policy=self._policy.name,
            events=self._policy.events,
            callback=self._policy.on_wait,
            key=key,
            delay=delay,
        )

    def _reject(self, ctx: BaseContext, retry_after: float) -> t.NoReturn:
        notify(
            ctx,
            CallRejected,
            policy=self._policy.name,
            events=self._policy.events,
            callback=self._policy.on_reject,
            reason='rate_limited',
        )
        raise VaristorRateLimitedError(retry_after)

    def _acquire_offline(
        self,
        ctx: BaseContext,
        key: str,
        now: float,
        max_wait: float,
        exc: Exception,
    ) -> float:
        """Delay by `when_storage_down`: the storage failed to give a permit."""
        self._storage_failed(ctx, exc)
        policy = self._policy
        if policy.when_storage_down == 'allow':
            return 0.0
        if policy.when_storage_down == 'reject':
            self._reject(ctx, 0.0)  # when the storage answers again is unknown
        return policy._local.rate_acquire(key, policy.rate, now, max_wait)

    def _storage_answered(self, ctx: BaseContext) -> None:
        policy = self._policy
        if not policy._storage_down:
            return
        policy._storage_down = False
        policy._local = MemoryRateLimiterStorage()  # the next outage starts with full limits
        notify(
            ctx,
            RateLimiterStorageRecovered,
            policy=policy.name,
            events=policy.events,
            callback=None,
        )

    def _storage_failed(self, ctx: BaseContext, exc: Exception) -> None:
        policy = self._policy
        if policy._storage_down:
            return
        policy._storage_down = True
        notify(
            ctx,
            RateLimiterStorageFailed,
            policy=policy.name,
            events=policy.events,
            callback=policy.on_storage_error,
            outcome=Outcome[t.Any](exception=exc),
        )
