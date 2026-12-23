"""CircuitBreaker of async calls."""

import typing as t
from collections.abc import Awaitable, Callable

from varistor._internal import circuit
from varistor._internal.circuit import CircuitSettings, Permit, Result, Transition
from varistor._internal.circuit_breaker import (
    BaseCircuitBreaker,
    BaseCircuitBreakerExecutor,
    WhenStorageDown,
)
from varistor.aio.backend import AsyncioBackend
from varistor.aio.context import Context
from varistor.aio.decorate import decorate
from varistor.aio.interfaces import CircuitBreakerStorage
from varistor.events import (
    CallRejected,
    CircuitClosed,
    CircuitHalfOpened,
    CircuitOpened,
    CircuitStorageFailed,
    Events,
    Listener,
)
from varistor.outcome import capture_async
from varistor.strategies.classifier import ClassifierLike
from varistor.strategies.trip import Trip

__all__ = ['CircuitBreaker', 'MemoryCircuitBreakerStorage']

F = t.TypeVar('F', bound=Callable[..., t.Any])


class MemoryCircuitBreakerStorage:
    """In-memory circuits behind the async protocol; never blocks the event loop."""

    def __init__(self) -> None:
        self._memory = circuit.MemoryCircuitBreakerStorage()

    async def circuit_acquire(self, name: str, settings: CircuitSettings, now: float) -> Permit:
        return self._memory.circuit_acquire(name, settings, now)

    async def circuit_record(
        self,
        name: str,
        settings: CircuitSettings,
        now: float,
        permit: Permit,
        result: Result,
        duration: float,
    ) -> Transition | None:
        return self._memory.circuit_record(name, settings, now, permit, result, duration)

    async def circuit_isolate(self, name: str) -> Transition | None:
        return self._memory.circuit_isolate(name)

    async def circuit_reset(self, name: str, settings: CircuitSettings) -> Transition | None:
        return self._memory.circuit_reset(name, settings)


class CircuitBreaker(BaseCircuitBreaker):
    """Reject calls while the resource fails; probe it again after `recovery_time`.

    Outcomes matching `on` are failures, other results are successes, other exceptions are
    not counted. A probe that runs for `probe_timeout` is taken for lost, e.g. its process
    died, and another one may start; set it above the longest call. One instance per
    resource: it holds the state (in `storage`, by default in memory).
    """

    def __init__(
        self,
        name: str,
        *,
        on: ClassifierLike | None = None,
        trip: Trip | None = None,
        recovery_time: float = 30,
        half_open_calls: int = 1,
        probe_timeout: float = 60,
        when_storage_down: WhenStorageDown = 'local',
        storage: CircuitBreakerStorage | None = None,
        events: Events | None = None,
        on_open: Listener[CircuitOpened] | None = None,
        on_half_open: Listener[CircuitHalfOpened] | None = None,
        on_close: Listener[CircuitClosed] | None = None,
        on_reject: Listener[CallRejected] | None = None,
        on_storage_error: Listener[CircuitStorageFailed] | None = None,
    ) -> None:
        super().__init__(
            name,
            on=on,
            trip=trip,
            recovery_time=recovery_time,
            half_open_calls=half_open_calls,
            probe_timeout=probe_timeout,
            when_storage_down=when_storage_down,
            events=events,
            on_open=on_open,
            on_half_open=on_half_open,
            on_close=on_close,
            on_reject=on_reject,
            on_storage_error=on_storage_error,
        )
        self.storage = storage if storage is not None else MemoryCircuitBreakerStorage()

    async def isolate(self) -> None:
        """Open the circuit until `reset()`, e.g. for maintenance of the resource."""
        self._apply(await self.storage.circuit_isolate(self.name))

    async def reset(self) -> None:
        """Close the circuit and forget the counted outcomes."""
        self._apply(await self.storage.circuit_reset(self.name, self.settings))

    def __call__(self, fn: F) -> F:
        """Decorate an `async def` function with this policy alone."""
        return t.cast(F, decorate(fn, CircuitBreakerExecutor(self), backend=AsyncioBackend()))


class CircuitBreakerExecutor(BaseCircuitBreakerExecutor[CircuitBreaker]):
    def __init__(self, policy: CircuitBreaker) -> None:
        if not isinstance(policy, CircuitBreaker):
            raise TypeError(f'varistor.aio needs varistor.aio.CircuitBreaker, got {type(policy)}')
        super().__init__(policy)

    async def __call__(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        start = ctx.backend.now()
        offline = False
        try:
            permit = await self._policy.storage.circuit_acquire(
                self._policy.name,
                self._policy.settings,
                start,
            )
        except Exception as exc:
            offline = True
            permit = self._acquire_offline(ctx, start, exc)
        else:
            permit = self._storage_answered(ctx, permit)
        self._policy._apply(permit.transition, ctx)
        if not permit.allowed:
            self._reject(ctx, permit.retry_after)
        try:
            outcome = await capture_async(lambda: call_next(ctx))
        except BaseException:
            await self._record(ctx, permit, start, 'ignored', offline)
            raise
        await self._record(ctx, permit, start, self._policy.classify(outcome), offline)
        return outcome.unwrap()

    async def _record(
        self,
        ctx: Context,
        permit: Permit,
        start: float,
        result: Result,
        offline: bool,
    ) -> None:
        """Count the outcome where the permit came from: the storage or, `offline`, this process."""
        end = ctx.backend.now()
        if offline:
            transition = self._record_offline(end, permit, result, end - start)
        else:
            try:
                transition = await self._policy.storage.circuit_record(
                    self._policy.name,
                    self._policy.settings,
                    end,
                    permit,
                    result,
                    end - start,
                )
            except Exception as exc:
                self._storage_failed(ctx, exc)
                # the generation and the probe of the permit mean nothing to the local circuit
                permit = Permit(allowed=True)
                transition = self._record_offline(end, permit, result, end - start)
        self._policy._apply(transition, ctx)
