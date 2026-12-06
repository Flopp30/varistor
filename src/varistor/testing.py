"""Test doubles: virtual time shared by the fake backends of both modes."""

import dataclasses
import heapq
import itertools
import typing as t
from collections.abc import Callable

__all__ = ['FakeClock']


@dataclasses.dataclass(order=True, slots=True)
class _Timer:
    """Scheduled callback; timers order by `when`, then by scheduling order `seq`."""

    when: float
    seq: int
    callback: Callable[[], t.Any] = dataclasses.field(compare=False)
    cancelled: bool = dataclasses.field(default=False, compare=False)

    def cancel(self) -> None:
        self.cancelled = True


class FakeClock:
    """Virtual monotonic time. It moves only via `advance()` or a fake backend's `sleep()`.

    Concurrent virtual sleeps are not ordered against each other: each sleeping task
    moves the clock as soon as it runs.
    """

    def __init__(self) -> None:
        self._now = 0.0
        self._timers: list[_Timer] = []
        self._seq = itertools.count()

    def now(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        """Move the clock forward, firing due timers in time order."""
        if seconds < 0:
            raise ValueError(f'cannot move the clock backwards: {seconds}')
        target = self._now + seconds
        while self._step(target):
            pass

    def _call_at(self, when: float, callback: Callable[[], t.Any]) -> _Timer:
        timer = _Timer(when, next(self._seq), callback)
        heapq.heappush(self._timers, timer)
        return timer

    def _step(self, target: float) -> bool:
        """Fire the nearest timer due by `target`; otherwise move to `target`.

        Returns whether a timer was fired.
        """
        while self._timers and self._timers[0].when <= target:
            timer = heapq.heappop(self._timers)
            if not timer.cancelled:
                self._now = max(self._now, timer.when)
                timer.callback()
                return True
        self._now = target
        return False
