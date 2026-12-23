"""Observability: events emitted by policies and their subscribers."""

import dataclasses
import logging
import typing as t
from collections.abc import Callable

from varistor.outcome import Outcome

__all__ = [
    'CacheEvent',
    'CacheHit',
    'CacheMiss',
    'CacheStorageFailed',
    'CallRejected',
    'CircuitClosed',
    'CircuitEvent',
    'CircuitHalfOpened',
    'CircuitOpened',
    'CircuitStorageFailed',
    'CircuitStorageRecovered',
    'Event',
    'Events',
    'FallbackEvent',
    'FallbackUsed',
    'HedgeEvent',
    'HedgeStarted',
    'Listener',
    'RateLimitWaited',
    'RateLimiterEvent',
    'RateLimiterStorageFailed',
    'RateLimiterStorageRecovered',
    'RetryAttempted',
    'RetryEvent',
    'RetryExhausted',
    'TimeoutEvent',
    'TimeoutExceeded',
    'TransitionReason',
]

E = t.TypeVar('E', bound='Event')

TransitionReason: t.TypeAlias = t.Literal[
    'tripped',  # closed → open: the trip strategy fired
    'recovery_time_passed',  # open → half_open
    'probes_succeeded',  # half_open → closed
    'probe_failed',  # half_open → open
    'isolated',  # → open by `isolate()`; stays open until `reset()`
    'reset',  # → closed by `reset()`
    'expired',  # → closed: the key of a shared circuit expired, seen by another process
    'storage_recovered',  # the storage answers again and its circuit is in another state
]

Listener: t.TypeAlias = Callable[[E], None]

_logger = logging.getLogger('varistor')


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class Event:
    """Base class of all events.

    Attributes:
        policy: Name of the policy that emitted the event.
        operation: Name of the logical operation (the decorated function).
        time: Backend time of the event, in seconds.
    """

    policy: str
    operation: str
    time: float


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class CallRejected(Event):
    """A policy rejected the call without invoking the function.

    Attributes:
        reason: Why the call was rejected.
    """

    reason: t.Literal['circuit_open', 'bulkhead_full', 'rate_limited']


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class CircuitEvent(Event):
    """Base class of CircuitBreaker events: the circuit changed its state.

    Attributes:
        reason: Why the state changed.
        origin: `local` if this instance made the change, `remote` if it learned about it
            from a shared storage.
    """

    reason: TransitionReason
    origin: t.Literal['local', 'remote']


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class CircuitOpened(CircuitEvent):
    """The circuit opened: calls are rejected."""


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class CircuitHalfOpened(CircuitEvent):
    """The circuit lets a few probe calls through."""


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class CircuitClosed(CircuitEvent):
    """The circuit closed: calls run as usual."""


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class CircuitStorageFailed(Event):
    """The storage of the circuit failed; calls follow `when_storage_down` until it answers.

    Attributes:
        outcome: The exception of the storage.
    """

    outcome: Outcome[t.Any]


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class CircuitStorageRecovered(Event):
    """The storage of the circuit answers again; calls follow its state."""


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class RetryEvent(Event):
    """Base class of Retry events."""


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class RetryAttempted(RetryEvent):
    """An attempt failed and will be retried after `delay`.

    Attributes:
        attempt: Number of the failed attempt, starting from 1.
        delay: Pause before the next attempt, in seconds.
        outcome: Outcome of the failed attempt.
    """

    attempt: int
    delay: float
    outcome: Outcome[t.Any]


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class RetryExhausted(RetryEvent):
    """Retrying stopped: the last outcome goes to the caller as is.

    Attributes:
        attempts: Number of attempts made.
        outcome: Outcome of the last attempt.
    """

    attempts: int
    outcome: Outcome[t.Any]


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class FallbackEvent(Event):
    """Base class of Fallback events."""


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class FallbackUsed(FallbackEvent):
    """The outcome matched `on` and was replaced by the fallback.

    Attributes:
        outcome: The replaced outcome.
    """

    outcome: Outcome[t.Any]


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class CacheEvent(Event):
    """Base class of Cache events.

    Attributes:
        key: Storage key of the call, without the storage prefix.
    """

    key: str


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class CacheHit(CacheEvent):
    """The value came from the storage; the function was not called."""


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class CacheMiss(CacheEvent):
    """The storage had no value, or failed to read it; the function is called."""


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class CacheStorageFailed(CacheEvent):
    """The storage failed; the call goes on as if the value were missing or not stored.

    Attributes:
        action: The storage method that failed.
        outcome: Its exception.
    """

    action: t.Literal['get', 'set']
    outcome: Outcome[t.Any]


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class TimeoutEvent(Event):
    """Base class of Timeout events."""


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class TimeoutExceeded(TimeoutEvent):
    """The step took longer than allowed and was cancelled or abandoned.

    Attributes:
        seconds: The timeout, in seconds.
    """

    seconds: float


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class HedgeEvent(Event):
    """Base class of Hedge events."""


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class HedgeStarted(HedgeEvent):
    """An extra branch of the call started.

    Attributes:
        branch: Number of the extra branch, starting from 1.
    """

    branch: int


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class RateLimiterEvent(Event):
    """Base class of RateLimiter events."""


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class RateLimitWaited(RateLimiterEvent):
    """The call took a permit ahead of time and waits `delay` before it runs.

    Attributes:
        key: Storage key of the limit.
        delay: Pause before the call, in seconds.
    """

    key: str
    delay: float


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class RateLimiterStorageFailed(RateLimiterEvent):
    """The storage of the limit failed; calls follow `when_storage_down` until it answers.

    Attributes:
        outcome: The exception of the storage.
    """

    outcome: Outcome[t.Any]


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class RateLimiterStorageRecovered(RateLimiterEvent):
    """The storage of the limit answers again; calls take permits from it."""


@dataclasses.dataclass(frozen=True, slots=True)
class _Subscription:
    event_type: type[Event]
    listener: Callable[[t.Any], None]
    policy: str | None

    def matches(self, event_type: type[Event], policy: str | None) -> bool:
        if not issubclass(event_type, self.event_type):
            return False
        return self.policy is None or policy is None or self.policy == policy


class Events:
    """Subscriptions to events by type (base classes included), optionally per policy.

    Listeners are synchronous; their errors are logged to the `varistor` logger and
    suppressed.
    """

    def __init__(self) -> None:
        # Replaced, never mutated: emitting needs no lock while others subscribe.
        self._subscriptions: tuple[_Subscription, ...] = ()

    def subscribe(
        self,
        event_type: type[E],
        listener: Listener[E],
        *,
        policy: str | None = None,
    ) -> None:
        """Call `listener` for every event of `event_type` or its subclasses.

        Subscribing the same listener to the same type and policy again does nothing.

        Args:
            event_type: Event class to listen to; `Event` means all events.
            listener: Function called with the event.
            policy: Only events of the policy with this name.
        """
        subscription = _Subscription(event_type, listener, policy)
        if subscription not in self._subscriptions:
            self._subscriptions = (*self._subscriptions, subscription)

    def on(
        self,
        event_type: type[E],
        *,
        policy: str | None = None,
    ) -> Callable[[Listener[E]], Listener[E]]:
        """Decorator form of `subscribe()`; returns the function unchanged."""

        def decorator(listener: Listener[E]) -> Listener[E]:
            self.subscribe(event_type, listener, policy=policy)
            return listener

        return decorator

    def wants(self, event_type: type[Event], *, policy: str | None = None) -> bool:
        """Return whether anyone listens to `event_type` (of `policy`, if given).

        Policies skip building events nobody listens to.
        """
        return any(sub.matches(event_type, policy) for sub in self._subscriptions)

    def emit(self, event: Event) -> None:
        """Deliver `event` to matching listeners in subscription order."""
        for sub in self._subscriptions:
            if sub.matches(type(event), event.policy):
                try:
                    sub.listener(event)
                except Exception:
                    _logger.exception(
                        'event listener %r failed on %s',
                        sub.listener,
                        type(event).__name__,
                    )


def publish(
    event: Event,
    *,
    callback: Callable[[t.Any], None] | None,
    events: Events | None,
) -> None:
    """Deliver `event` to the policy's own `on_*` callback first, then to `events`."""
    if callback is not None:
        try:
            callback(event)
        except Exception:
            _logger.exception(
                'event listener %r failed on %s',
                callback,
                type(event).__name__,
            )

    if events is not None:
        events.emit(event)
