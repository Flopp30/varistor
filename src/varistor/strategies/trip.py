"""When a closed circuit opens: `trip.consecutive(5) | trip.failure_rate(0.5, window=60)`."""

import dataclasses
import typing as t

from varistor.strategies._composite import Combinable, Composite
from varistor.strategies._window import TimeWindow

__all__ = [
    'Consecutive',
    'FailureRate',
    'SlowCalls',
    'Trip',
    'TripState',
    'consecutive',
    'failure_rate',
    'slow_calls',
]


class Trip(Combinable['Trip']):
    """When a closed circuit opens. Combine with `|` (either) and `&` (both)."""

    def new_state(self) -> 'TripState':
        """Return a fresh state that counts outcomes for this strategy."""
        raise NotImplementedError

    def longest_window(self) -> float:
        """Seconds of the longest time window the strategy counts over; 0 for none."""
        return 0

    def _composite(self, op: str, parts: tuple[t.Any, ...]) -> 'Trip':
        return _TripComposite(op, parts)


class TripState:
    """Outcomes counted by one trip strategy; the breaker serializes access to it."""

    def record(self, now: float, failure: bool, duration: float) -> None:
        """Count one call that ended at `now`: a failure or a success, `duration` seconds long."""
        raise NotImplementedError

    def tripped(self, now: float) -> bool:
        """Return whether the circuit should open."""
        raise NotImplementedError


class _TripComposite(Composite, Trip):
    def new_state(self) -> TripState:
        return _TripCompositeState(self.op, [part.new_state() for part in self.parts])

    def longest_window(self) -> float:
        windows: list[float] = [part.longest_window() for part in self.parts]
        return max(windows)


class _TripCompositeState(TripState):
    def __init__(self, op: str, parts: list[TripState]) -> None:
        self._op = op
        self._parts = parts

    def record(self, now: float, failure: bool, duration: float) -> None:
        for part in self._parts:
            part.record(now, failure, duration)

    def tripped(self, now: float) -> bool:
        results = (part.tripped(now) for part in self._parts)
        return any(results) if self._op == '|' else all(results)


@dataclasses.dataclass(frozen=True, slots=True, repr=False)
class Consecutive(Trip):
    """Open after `n` failures in a row. Made by `trip.consecutive()`."""

    n: int

    def __post_init__(self) -> None:
        if self.n < 1:
            raise ValueError(f'n must be at least 1, got {self.n}')

    def new_state(self) -> TripState:
        return _ConsecutiveState(self)

    def __repr__(self) -> str:
        return f'trip.consecutive({self.n})'


class _ConsecutiveState(TripState):
    def __init__(self, trip: Consecutive) -> None:
        self._n = trip.n
        self._failures = 0

    def record(self, now: float, failure: bool, duration: float) -> None:
        self._failures = self._failures + 1 if failure else 0

    def tripped(self, now: float) -> bool:
        return self._failures >= self._n


@dataclasses.dataclass(frozen=True, slots=True, repr=False)
class FailureRate(Trip):
    """Open when failures make up at least `rate` of `min_calls` or more calls in `window` s.

    Made by `trip.failure_rate()`.
    """

    rate: float
    window: int
    min_calls: int

    def __post_init__(self) -> None:
        _check(self.rate, self.window, self.min_calls)

    def new_state(self) -> TripState:
        return _FailureRateState(self)

    def longest_window(self) -> float:
        return self.window

    def __repr__(self) -> str:
        return f'trip.failure_rate({self.rate}, window={self.window}, min_calls={self.min_calls})'


class _FailureRateState(TripState):
    def __init__(self, trip: FailureRate) -> None:
        self._trip = trip
        self._window = TimeWindow(trip.window)

    def record(self, now: float, failure: bool, duration: float) -> None:
        self._window.add(now, failure=failure, slow=False)

    def tripped(self, now: float) -> bool:
        counts = self._window.totals(now)
        if counts.calls < self._trip.min_calls:
            return False
        return counts.failures >= self._trip.rate * counts.calls


@dataclasses.dataclass(frozen=True, slots=True, repr=False)
class SlowCalls(Trip):
    """Open when calls of `threshold` s or longer make up at least `rate` of the calls.

    Counts `min_calls` or more calls in `window` s, failures included. Made by
    `trip.slow_calls()`.
    """

    threshold: float
    rate: float
    window: int
    min_calls: int

    def __post_init__(self) -> None:
        if self.threshold <= 0:
            raise ValueError(f'threshold must be positive, got {self.threshold}')
        _check(self.rate, self.window, self.min_calls)

    def new_state(self) -> TripState:
        return _SlowCallsState(self)

    def longest_window(self) -> float:
        return self.window

    def __repr__(self) -> str:
        return (
            f'trip.slow_calls({self.threshold}, rate={self.rate}, '
            f'window={self.window}, min_calls={self.min_calls})'
        )


class _SlowCallsState(TripState):
    def __init__(self, trip: SlowCalls) -> None:
        self._trip = trip
        self._window = TimeWindow(trip.window)

    def record(self, now: float, failure: bool, duration: float) -> None:
        self._window.add(now, failure=failure, slow=duration >= self._trip.threshold)

    def tripped(self, now: float) -> bool:
        counts = self._window.totals(now)
        if counts.calls < self._trip.min_calls:
            return False
        return counts.slow >= self._trip.rate * counts.calls


def consecutive(n: int) -> Trip:
    """Open after `n` failures in a row; a success starts the count over."""
    return Consecutive(n)


def failure_rate(rate: float, *, window: int = 60, min_calls: int = 20) -> Trip:
    """Open when at least `rate` of the calls of the last `window` seconds failed.

    Only once there were `min_calls` calls in the window.
    """
    return FailureRate(rate, window, min_calls)


def slow_calls(threshold: float, *, rate: float, window: int = 60, min_calls: int = 20) -> Trip:
    """Open when at least `rate` of the calls of the last `window` seconds took `threshold` s.

    Only once there were `min_calls` calls in the window.
    """
    return SlowCalls(threshold, rate, window, min_calls)


def _check(rate: float, window: int, min_calls: int) -> None:
    if not 0 < rate <= 1:
        raise ValueError(f'rate must be in (0, 1], got {rate}')
    if window < 1:
        raise ValueError(f'window must be at least 1 second, got {window}')
    if min_calls < 1:
        raise ValueError(f'min_calls must be at least 1, got {min_calls}')
