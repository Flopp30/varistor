"""Sliding time window of call counts in one-second buckets."""

import collections
import dataclasses
import math

__all__ = ['Counts', 'TimeWindow']


@dataclasses.dataclass(slots=True)
class Counts:
    """Calls counted in a window or in one of its buckets."""

    calls: int = 0
    failures: int = 0
    slow: int = 0


class TimeWindow:
    """Counts of the last `seconds` seconds, the current partial second included."""

    def __init__(self, seconds: int) -> None:
        self._seconds = seconds
        self._buckets: collections.deque[tuple[int, Counts]] = collections.deque()
        self._total = Counts()

    def add(self, now: float, *, failure: bool, slow: bool) -> None:
        self._expire(now)
        second = math.floor(now)
        if not self._buckets or self._buckets[-1][0] != second:
            self._buckets.append((second, Counts()))
        bucket = self._buckets[-1][1]
        for counts in (bucket, self._total):
            counts.calls += 1
            counts.failures += failure
            counts.slow += slow

    def totals(self, now: float) -> Counts:
        self._expire(now)
        return dataclasses.replace(self._total)

    def _expire(self, now: float) -> None:
        oldest = math.floor(now) - self._seconds  # this second and older are out
        while self._buckets and self._buckets[0][0] <= oldest:
            _, counts = self._buckets.popleft()
            self._total.calls -= counts.calls
            self._total.failures -= counts.failures
            self._total.slow -= counts.slow
