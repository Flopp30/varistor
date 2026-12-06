"""Protocols of async code: backend, task group and storages."""

import typing as t
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager

from varistor._internal.circuit import CircuitSettings, Permit, Result, Transition
from varistor._internal.sentinel import Missing
from varistor.strategies.rate import Rate

__all__ = ['Backend', 'CacheStorage', 'CircuitBreakerStorage', 'RateLimiterStorage', 'TaskGroup']


class TaskGroup(t.Protocol):
    """Group of concurrent tasks that share a lifetime."""

    def start_soon(self, fn: Callable[[], Awaitable[t.Any]]) -> None:
        """Start a task in the group.

        Args:
            fn: Function without arguments that returns the awaitable to run.
                Pass arguments through a closure.
        """

    def cancel(self) -> None:
        """Cancel every task in the group.

        The group then exits without an error for the cancelled tasks.
        """


class Backend(t.Protocol):
    """Time source, sleeping, timeouts and task groups for async pipelines."""

    def now(self) -> float:
        """Return the current time.

        Returns:
            Monotonic time in seconds. Only differences between two values are meaningful.
        """

    async def sleep(self, seconds: float) -> None:
        """Suspend the current task.

        Args:
            seconds: How long to sleep, in seconds.
        """

    def timeout_scope(self, seconds: float) -> AbstractAsyncContextManager[None]:
        """Limit the duration of the body.

        Args:
            seconds: Time allowed for the body, in seconds.

        Returns:
            Context manager that cancels the body once `seconds` have passed.

        Raises:
            VaristorTimeoutError: When this scope's timeout expired. A `TimeoutError`
                raised by the body itself passes through unchanged.
        """

    def task_group(self) -> AbstractAsyncContextManager[TaskGroup]:
        """Open a task group.

        Returns:
            Context manager that yields the group and, on exit, waits for all its tasks.

        Raises:
            ExceptionGroup: When any task failed; contains the tasks' exceptions.
        """


class CircuitBreakerStorage(t.Protocol):
    """Asynchronous storage of circuits; runs each operation atomically.

    Methods get the breaker `name` (one circuit per name); all but `circuit_isolate` also get
    its `settings`, `circuit_acquire` and `circuit_record` the current backend time `now` in
    seconds. Storages with a clock of their own may ignore `now`.
    """

    async def circuit_acquire(self, name: str, settings: CircuitSettings, now: float) -> Permit:
        """Let a call through or reject it; may move an open circuit to half-open."""

    async def circuit_record(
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

    async def circuit_isolate(self, name: str) -> Transition | None:
        """Open the circuit until `circuit_reset`; return the change, `None` if already isolated."""

    async def circuit_reset(self, name: str, settings: CircuitSettings) -> Transition | None:
        """Close the circuit with an empty window; return the change, `None` if it was closed."""


class RateLimiterStorage(t.Protocol):
    """Asynchronous storage of rate limits."""

    async def rate_acquire(self, key: str, rate: Rate, now: float, max_wait: float) -> float:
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
    """Asynchronous storage of cached values.

    `now` is the current backend time in seconds; storages with a clock of their own may
    ignore it.
    """

    async def cache_get(self, key: str, now: float) -> t.Any | Missing:
        """Read a value.

        Args:
            key: Full key of the value.
            now: Current backend time, in seconds.

        Returns:
            The stored value, `None` included; `MISSING` when the key is absent or expired.
        """

    async def cache_set(self, key: str, value: t.Any, now: float, ttl: float | None) -> None:
        """Store a value.

        Args:
            key: Full key of the value.
            value: The value.
            now: Current backend time, in seconds.
            ttl: Seconds the value lives; `None` — until evicted or deleted.
        """

    async def cache_delete(self, key: str) -> None:
        """Remove a value; nothing happens when the key is absent.

        Args:
            key: Full key of the value.
        """

    async def cache_clear(self) -> None:
        """Remove every cache value of the storage, of all caches that share it."""
