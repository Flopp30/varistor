"""CircuitBreaker of sync calls."""

import typing as t
from collections.abc import Callable

from varistor._internal.circuit import MemoryCircuitBreakerStorage, Permit, Result
from varistor._internal.circuit_breaker import (
    BaseCircuitBreaker,
    BaseCircuitBreakerExecutor,
    WhenStorageDown,
)
from varistor.events import (
    CallRejected,
    CircuitClosed,
    CircuitHalfOpened,
    CircuitOpened,
    CircuitStorageFailed,
    Events,
    Listener,
)
from varistor.outcome import capture
from varistor.strategies.classifier import ClassifierLike
from varistor.strategies.trip import Trip
from varistor.sync.backend import SystemBackend
from varistor.sync.context import Context
from varistor.sync.decorate import decorate
from varistor.sync.interfaces import CircuitBreakerStorage

__all__ = ['CircuitBreaker']

F = t.TypeVar('F', bound=Callable[..., t.Any])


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

    def isolate(self) -> None:
        """Open the circuit until `reset()`, e.g. for maintenance of the resource."""
        self._apply(self.storage.circuit_isolate(self.name))

    def reset(self) -> None:
        """Close the circuit and forget the counted outcomes."""
        self._apply(self.storage.circuit_reset(self.name, self.settings))

    def __call__(self, fn: F) -> F:
        """Decorate a sync function with this policy alone."""
        return t.cast(F, decorate(fn, CircuitBreakerExecutor(self), backend=SystemBackend()))


class CircuitBreakerExecutor(BaseCircuitBreakerExecutor[CircuitBreaker]):
    def __init__(self, policy: CircuitBreaker) -> None:
        if not isinstance(policy, CircuitBreaker):
            raise TypeError(f'varistor.sync needs varistor.sync.CircuitBreaker, got {type(policy)}')
        super().__init__(policy)

    def __call__(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        start = ctx.backend.now()
        offline = False
        try:
            permit = self._policy.storage.circuit_acquire(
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
            outcome = capture(lambda: call_next(ctx))
        except BaseException:
            self._record(ctx, permit, start, 'ignored', offline)
            raise
        self._record(ctx, permit, start, self._policy.classify(outcome), offline)
        return outcome.unwrap()

    def _record(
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
                transition = self._policy.storage.circuit_record(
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
