"""Protocols of sync code: backend and storages."""

import typing as t

from varistor._internal.circuit import CircuitSettings, Permit, Result, Transition
from varistor._internal.sentinel import Missing
from varistor.strategies.rate import Rate

__all__ = ['Backend', 'CacheStorage', 'CircuitBreakerStorage', 'RateLimiterStorage']


class Backend(t.Protocol):
    """Time source and sleeping for synchronous pipelines."""

    def now(self) -> float:
        """Return the current time.

        Returns:
            Monotonic time in seconds. Only differences between two values are meaningful.
        """

    def sleep(self, seconds: float) -> None:
        """Block the calling thread.

        Args:
            seconds: How long to sleep, in seconds.
        """


class CircuitBreakerStorage(t.Protocol):
    """Synchronous storage of circuits; runs each operation atomically.

    Methods get the breaker `name` (one circuit per name); all but `circuit_isolate` also get
    its `settings`, `circuit_acquire` and `circuit_record` the current backend time `now` in
    seconds. Storages with a clock of their own may ignore `now`.
    """

    def circuit_acquire(self, name: str, settings: CircuitSettings, now: float) -> Permit:
        """Let a call through or reject it; may move an open circuit to half-open."""

    def circuit_record(
        self,
        name: str,
        settings: CircuitSettings,
        now: float,
        permit: Permit,
        result: Result,
        duration: float,
    ) -> Transition | None:
        """Count the outcome of a call let through by `permit`.

        Args:
            name: Breaker name.
            settings: Breaker configuration.
            now: Time the call ended.
            permit: What `circuit_acquire` returned for this call.
            result: `ignored` for exceptions the breaker does not count.
            duration: How long the call ran, in seconds.

        Returns:
            The state change the outcome caused, if any.
        """

    def circuit_isolate(self, name: str) -> Transition | None:
        """Open the circuit until `circuit_reset`; return the change, `None` if already isolated."""

    def circuit_reset(self, name: str, settings: CircuitSettings) -> Transition | None:
        """Close the circuit with an empty window; return the change, `None` if it was closed."""


class RateLimiterStorage(t.Protocol):
    """Synchronous storage of rate limits."""

    def rate_acquire(self, key: str, rate: Rate, now: float, max_wait: float) -> float:
        """Take a permit of the limit `key`.

        Args:
            key: Name of the limit; one state per key.
            rate: The limit, the same for every call with this key.
            now: Current backend time, in seconds. Storages with a clock of their own
                may ignore it.
            max_wait: Longest pause, in seconds, worth reserving a permit for.

        Returns:
            Pause in seconds before the call may run. When it exceeds `max_wait`, no
            permit is taken and the pause says when one frees up.
        """


class CacheStorage(t.Protocol):
    """Synchronous storage of cached values.

    `now` is the current backend time in seconds; storages with a clock of their own may
    ignore it.
    """

    def cache_get(self, key: str, now: float) -> t.Any | Missing:
        """Read a value.

        Args:
            key: Full key of the value.
            now: Current backend time, in seconds.

        Returns:
            The stored value, `None` included; `MISSING` when the key is absent or expired.
        """

    def cache_set(self, key: str, value: t.Any, now: float, ttl: float | None) -> None:
        """Store a value.

        Args:
            key: Full key of the value.
            value: The value.
            now: Current backend time, in seconds.
            ttl: Seconds the value lives; `None` — until evicted or deleted.
        """

    def cache_delete(self, key: str) -> None:
        """Remove a value; nothing happens when the key is absent.

        Args:
            key: Full key of the value.
        """

    def cache_clear(self) -> None:
        """Remove every cache value of the storage, of all caches that share it."""
