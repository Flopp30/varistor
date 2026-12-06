"""Bulkhead: limit how many calls run at once; local to the process."""

import typing as t

from varistor._internal.context import BaseContext
from varistor._internal.notify import notify
from varistor.errors import VaristorBulkheadFullError
from varistor.events import CallRejected, Events, Listener

__all__ = ['BaseBulkhead', 'BaseBulkheadExecutor']


class BaseBulkhead:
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
        if max_concurrent < 1:
            raise ValueError(f'max_concurrent must be at least 1, got {max_concurrent}')
        if max_queue < 0:
            raise ValueError(f'max_queue must be non-negative, got {max_queue}')
        if max_wait is not None and max_wait < 0:
            raise ValueError(f'max_wait must be non-negative, got {max_wait}')
        self.max_concurrent = max_concurrent
        self.max_queue = max_queue
        self.max_wait = max_wait
        self.name = name
        self.events = events
        self.on_reject = on_reject
        self._queued = 0

    def __repr__(self) -> str:
        return (
            f'{type(self).__name__}({self.max_concurrent}, '
            f'max_queue={self.max_queue}, max_wait={self.max_wait})'
        )


B = t.TypeVar('B', bound=BaseBulkhead)


class BaseBulkheadExecutor(t.Generic[B]):
    def __init__(self, policy: B) -> None:
        self._policy = policy

    def _reject(self, ctx: BaseContext) -> t.NoReturn:
        notify(
            ctx,
            CallRejected,
            policy=self._policy.name,
            events=self._policy.events,
            callback=self._policy.on_reject,
            reason='bulkhead_full',
        )
        raise VaristorBulkheadFullError
