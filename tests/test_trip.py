import typing as t
from collections.abc import Callable

import pytest

from varistor.strategies import trip
from varistor.strategies._window import Counts, TimeWindow


def test_window_counts_the_last_seconds() -> None:
    window = TimeWindow(10)
    window.add(0.5, failure=True, slow=False)
    window.add(9.9, failure=False, slow=True)
    assert window.totals(9.9) == Counts(calls=2, failures=1, slow=1)
    assert window.totals(10) == Counts(calls=1, failures=0, slow=1)  # second 0 left
    assert window.totals(20) == Counts()


def test_window_keeps_one_bucket_per_second() -> None:
    window = TimeWindow(2)
    for now in (0.1, 0.2, 1.5, 2.5):
        window.add(now, failure=True, slow=False)
    assert window.totals(2.5).failures == 2  # seconds 1 and 2


def test_consecutive() -> None:
    state = trip.consecutive(2).new_state()
    state.record(0, failure=True, duration=0)
    state.record(0, failure=False, duration=0)
    state.record(0, failure=True, duration=0)
    assert not state.tripped(0)
    state.record(0, failure=True, duration=0)
    assert state.tripped(0)


def test_failure_rate_needs_min_calls() -> None:
    state = trip.failure_rate(0.5, window=10, min_calls=4).new_state()
    for _ in range(3):
        state.record(0, failure=True, duration=0)
    assert not state.tripped(0)
    state.record(0, failure=False, duration=0)
    assert state.tripped(0)  # 3 of 4


def test_failure_rate_forgets_old_calls() -> None:
    state = trip.failure_rate(0.5, window=10, min_calls=2).new_state()
    state.record(0, failure=True, duration=0)
    state.record(0, failure=True, duration=0)
    assert state.tripped(5)
    state.record(10, failure=False, duration=0)
    state.record(10, failure=False, duration=0)
    assert not state.tripped(10)


def test_slow_calls_count_failures_too() -> None:
    state = trip.slow_calls(2, rate=0.5, window=10, min_calls=2).new_state()
    state.record(0, failure=True, duration=3)
    assert not state.tripped(0)  # fewer than min_calls
    state.record(0, failure=False, duration=1)
    assert state.tripped(0)


def test_operators() -> None:
    either = trip.consecutive(2) | trip.failure_rate(0.5, window=10, min_calls=10)
    both = trip.consecutive(2) & trip.failure_rate(0.5, window=10, min_calls=10)
    either_state, both_state = either.new_state(), both.new_state()
    for state in (either_state, both_state):
        state.record(0, failure=True, duration=0)
        state.record(0, failure=True, duration=0)
    assert either_state.tripped(0)
    assert not both_state.tripped(0)


@pytest.mark.parametrize(
    ('make', 'message'),
    [
        (lambda: trip.consecutive(0), 'n must be'),
        (lambda: trip.failure_rate(0), 'rate must be'),
        (lambda: trip.failure_rate(1.5), 'rate must be'),
        (lambda: trip.failure_rate(0.5, window=0), 'window must be'),
        (lambda: trip.failure_rate(0.5, min_calls=0), 'min_calls must be'),
        (lambda: trip.slow_calls(0, rate=0.5), 'threshold must be'),
        (lambda: trip.slow_calls(1, rate=0), 'rate must be'),
    ],
)
def test_validation(make: Callable[[], t.Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        make()


def test_strategies_expose_their_parameters() -> None:
    assert trip.failure_rate(0.5) == trip.FailureRate(0.5, 60, 20)
    assert trip.slow_calls(2, rate=0.8) == trip.SlowCalls(2, 0.8, 60, 20)
    assert trip.consecutive(5) == trip.Consecutive(5)


def test_repr() -> None:
    combined = trip.consecutive(5) | trip.failure_rate(0.5) & trip.slow_calls(2, rate=0.8)
    assert repr(combined) == (
        '(trip.consecutive(5) | (trip.failure_rate(0.5, window=60, min_calls=20)'
        ' & trip.slow_calls(2, rate=0.8, window=60, min_calls=20)))'
    )
