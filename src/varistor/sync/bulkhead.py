"""Bulkhead of sync calls: for threads."""

import threading
import typing as t
from collections.abc import Callable

from varistor._internal.bulkhead import BaseBulkhead, BaseBulkheadExecutor
from varistor.events import CallRejected, Events, Listener
from varistor.sync.backend import SystemBackend
from varistor.sync.context import Context
from varistor.sync.decorate import decorate

__all__ = ['Bulkhead']

F = t.TypeVar('F', bound=Callable[..., t.Any])


class Bulkhead(BaseBulkhead):
    """Run at most `max_concurrent` sync calls at once; for threads.

    A call that finds no free slot waits in a queue of `max_queue` calls for up to
    `max_wait` seconds (`None`: without limit); otherwise `VaristorBulkheadFullError`.
    The queue is not FIFO.
    """

    def __init__(
        self,
        max_concurrent: int,
        *,
        max_queue: int = 0,
        max_wait: float | None = None,
        name: str = 'bulkhead',
        events: Events | None = None,
        on_reject: Listener[CallRejected] | None = None,
    ) -> None:
        super().__init__(
            max_concurrent,
            max_queue=max_queue,
            max_wait=max_wait,
            name=name,
            events=events,
            on_reject=on_reject,
        )
        self._slots = threading.Semaphore(max_concurrent)
        self._lock = threading.Lock()

    def acquire(self) -> bool:
        """Take a slot, waiting in the queue if there is room; `False` when full."""
        if self._slots.acquire(blocking=False):
            return True
        with self._lock:
            if self._queued >= self.max_queue:
                return False
            self._queued += 1
        try:
            return self._slots.acquire(timeout=self.max_wait)
        finally:
            with self._lock:
                self._queued -= 1

    def release(self) -> None:
        """Give back a slot taken by `acquire()`."""
        self._slots.release()

    def __call__(self, fn: F) -> F:
        """Decorate a sync function with this policy alone."""
        return t.cast(F, decorate(fn, BulkheadExecutor(self), backend=SystemBackend()))


class BulkheadExecutor(BaseBulkheadExecutor[Bulkhead]):
    def __init__(self, policy: Bulkhead) -> None:
        if not isinstance(policy, Bulkhead):
            raise TypeError(f'varistor.sync needs varistor.sync.Bulkhead, got {type(policy)}')
        super().__init__(policy)

    def __call__(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        if not self._policy.acquire():
            self._reject(ctx)
        try:
            return call_next(ctx)
        finally:
            self._policy.release()
