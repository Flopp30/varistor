"""CircuitBreaker: stop calling a failing resource for a while."""

import dataclasses
import time
import typing as t

from varistor._internal.circuit import (
    CircuitSettings,
    MemoryCircuitBreakerStorage,
    Permit,
    Result,
    State,
    Transition,
)
from varistor._internal.context import BaseContext
from varistor._internal.notify import notify
from varistor.errors import (
    VaristorBulkheadFullError,
    VaristorCircuitOpenError,
    VaristorRateLimitedError,
)
from varistor.events import (
    CallRejected,
    CircuitClosed,
    CircuitEvent,
    CircuitHalfOpened,
    CircuitOpened,
    CircuitStorageFailed,
    CircuitStorageRecovered,
    Events,
    Listener,
    publish,
)
from varistor.outcome import Outcome
from varistor.strategies.classifier import ClassifierLike, as_classifier
from varistor.strategies.classifier import on as on_exception  # `on` is the name of a parameter
from varistor.strategies.trip import Trip, failure_rate

__all__ = ['BaseCircuitBreaker', 'BaseCircuitBreakerExecutor', 'WhenStorageDown']

WhenStorageDown: t.TypeAlias = t.Literal['local', 'allow', 'reject']

DEFAULT_ON = on_exception(Exception, exclude=(VaristorRateLimitedError, VaristorBulkheadFullError))
DEFAULT_TRIP = failure_rate(0.5)


class BaseCircuitBreaker:
    def __init__(
        self,
        name: str,
        *,
        on: ClassifierLike | None,
        trip: Trip | None,
        recovery_time: float,
        half_open_calls: int,
        probe_timeout: float,
        when_storage_down: WhenStorageDown,
        events: Events | None,
        on_open: Listener[CircuitOpened] | None,
        on_half_open: Listener[CircuitHalfOpened] | None,
        on_close: Listener[CircuitClosed] | None,
        on_reject: Listener[CallRejected] | None,
        on_storage_error: Listener[CircuitStorageFailed] | None,
    ) -> None:
        if recovery_time <= 0:
            raise ValueError(f'recovery_time must be positive, got {recovery_time}')
        if half_open_calls < 1:
            raise ValueError(f'half_open_calls must be at least 1, got {half_open_calls}')
        if probe_timeout <= 0:
            raise ValueError(f'probe_timeout must be positive, got {probe_timeout}')
        if when_storage_down not in t.get_args(WhenStorageDown):
            raise ValueError(
                f"when_storage_down must be 'local', 'allow' or 'reject', got {when_storage_down!r}"
            )
        self.name = name
        self.on = DEFAULT_ON if on is None else as_classifier(on)
        self.settings = CircuitSettings(
            trip=DEFAULT_TRIP if trip is None else trip,
            recovery_time=recovery_time,
            half_open_calls=half_open_calls,
            probe_timeout=probe_timeout,
        )
        self.when_storage_down = when_storage_down
        self.events = events
        self.on_open = on_open
        self.on_half_open = on_half_open
        self.on_close = on_close
        self.on_reject = on_reject
        self.on_storage_error = on_storage_error
        self._last: Transition | None = None
        self._storage_down = False
        self._local = MemoryCircuitBreakerStorage()  # the circuit while the storage is down

    @property
    def state(self) -> State:
        """The state this instance last learned from its storage; no storage access."""
        return 'closed' if self._last is None else self._last.state

    def classify(self, outcome: Outcome[t.Any]) -> Result:
        """Whether `outcome` counts as a failure, a success, or not at all."""
        if self.on(outcome):
            return 'failure'
        return 'success' if outcome.exception is None else 'ignored'

    def __repr__(self) -> str:
        return f'CircuitBreaker({self.name!r}, trip={self.settings.trip!r})'

    def _apply(
        self,
        transition: Transition | None,
        ctx: BaseContext | None = None,
    ) -> None:
        """Remember the new state and emit its event; outside a call it has no operation."""
        if transition is None:
            return
        self._last = transition
        handlers: dict[State, tuple[type[CircuitEvent], Listener[t.Any] | None]] = {
            'open': (CircuitOpened, self.on_open),
            'half_open': (CircuitHalfOpened, self.on_half_open),
            'closed': (CircuitClosed, self.on_close),
        }
        event_type, callback = handlers[transition.state]
        if ctx is not None:
            notify(
                ctx,
                event_type,
                policy=self.name,
                events=self.events,
                callback=callback,
                reason=transition.reason,
                origin=transition.origin,
            )
            return
        if callback is None and (
            self.events is None or not self.events.wants(event_type, policy=self.name)
        ):
            return
        event = event_type(
            policy=self.name,
            operation='',
            time=time.monotonic(),
            reason=transition.reason,
            origin=transition.origin,
        )
        publish(event, callback=callback, events=self.events)


B = t.TypeVar('B', bound=BaseCircuitBreaker)


class BaseCircuitBreakerExecutor(t.Generic[B]):
    def __init__(self, policy: B) -> None:
        self._policy = policy

    def _reject(self, ctx: BaseContext, retry_after: float) -> t.NoReturn:
        notify(
            ctx,
            CallRejected,
            policy=self._policy.name,
            events=self._policy.events,
            callback=self._policy.on_reject,
            reason='circuit_open',
        )
        raise VaristorCircuitOpenError(retry_after)

    def _acquire_offline(self, ctx: BaseContext, now: float, exc: Exception) -> Permit:
        """Permit by `when_storage_down`: the storage failed to give one."""
        self._storage_failed(ctx, exc)
        policy = self._policy
        if policy.when_storage_down == 'allow':
            return Permit(allowed=True)
        if policy.when_storage_down == 'reject':
            return Permit(allowed=False)
        return policy._local.circuit_acquire(policy.name, policy.settings, now)

    def _record_offline(
        self,
        now: float,
        permit: Permit,
        result: Result,
        duration: float,
    ) -> Transition | None:
        """Count the outcome by `when_storage_down`; dropped if the outage is over."""
        policy = self._policy
        if policy.when_storage_down != 'local' or not policy._storage_down:
            return None
        return policy._local.circuit_record(
            policy.name,
            policy.settings,
            now,
            permit,
            result,
            duration,
        )

    def _storage_answered(self, ctx: BaseContext, permit: Permit) -> Permit:
        policy = self._policy
        if not policy._storage_down:
            return permit
        policy._storage_down = False
        policy._local = MemoryCircuitBreakerStorage()  # the next outage starts closed
        notify(
            ctx,
            CircuitStorageRecovered,
            policy=policy.name,
            events=policy.events,
            callback=None,
        )
        transition = permit.transition
        if transition is None:
            if permit.state is None or permit.state == policy.state:
                return permit
            transition = Transition(
                state=permit.state,
                reason='storage_recovered',
                origin='remote',
            )
        elif transition.origin == 'remote' and transition.state == policy.state:
            transition = None
        return dataclasses.replace(permit, transition=transition)

    def _storage_failed(self, ctx: BaseContext, exc: Exception) -> None:
        policy = self._policy
        if policy._storage_down:
            return
        policy._storage_down = True
        notify(
            ctx,
            CircuitStorageFailed,
            policy=policy.name,
            events=policy.events,
            callback=policy.on_storage_error,
            outcome=Outcome[t.Any](exception=exc),
        )
