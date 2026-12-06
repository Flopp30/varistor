import math
import typing as t
from collections.abc import Callable

import pytest

from varistor.strategies import Backoff, backoff


def pauses(strategy: Backoff, n: int = 5) -> list[float]:
    return [strategy(attempt) for attempt in range(1, n + 1)]


def half() -> float:
    return 0.5


def test_constant() -> None:
    assert pauses(backoff.constant(0.2)) == [0.2] * 5


def test_exponential() -> None:
    assert pauses(backoff.exponential(0.1)) == pytest.approx([0.1, 0.2, 0.4, 0.8, 1.6])
    assert pauses(backoff.exponential(1, factor=3), 3) == [1, 3, 9]
    assert pauses(backoff.exponential(1, factor=1), 3) == [1, 1, 1]


def test_exponential_overflows_to_infinity() -> None:
    strategy = backoff.exponential(1)
    assert strategy(100_000) == math.inf
    assert strategy.cap(10)(100_000) == 10


def test_jitter_uses_injected_random() -> None:
    assert pauses(backoff.jitter(0.4, random=half), 2) == [0.2, 0.2]


def test_jitter_default_random_stays_in_range() -> None:
    strategy = backoff.jitter(1)
    assert all(0 <= strategy(1) < 1 for _ in range(100))


def test_cap() -> None:
    assert pauses(backoff.exponential(1).cap(5)) == [1, 2, 4, 5, 5]


def test_sum() -> None:
    strategy = backoff.exponential(1).cap(3) + backoff.jitter(1, random=half)
    assert pauses(strategy, 4) == [1.5, 2.5, 3.5, 3.5]


def test_take_then_restarts_numbering() -> None:
    strategy = backoff.constant(0.05).take(2).then(backoff.exponential(0.5))
    assert pauses(strategy) == [0.05, 0.05, 0.5, 1.0, 2.0]


def test_repr() -> None:
    strategy = backoff.exponential(0.1, factor=2).cap(10) + backoff.jitter(0.5)
    assert repr(strategy) == 'backoff.exponential(0.1, factor=2).cap(10) + backoff.jitter(0.5)'
    assert repr((backoff.constant(1) + backoff.jitter(1)).cap(2)) == (
        '(backoff.constant(1) + backoff.jitter(1)).cap(2)'
    )
    assert repr(backoff.constant(0.05).take(2).then(backoff.exponential(0.5))) == (
        'backoff.constant(0.05).take(2).then(backoff.exponential(0.5, factor=2))'
    )
    assert repr((backoff.constant(1) + backoff.constant(2)).take(1).then(backoff.constant(3))) == (
        '(backoff.constant(1) + backoff.constant(2)).take(1).then(backoff.constant(3))'
    )


def test_repr_of_user_strategy() -> None:
    class Fixed(Backoff):
        def __call__(self, attempt: int) -> float:
            return 1.0

    assert repr(Fixed().cap(2)) == 'test_repr_of_user_strategy.<locals>.Fixed().cap(2)'


@pytest.mark.parametrize(
    'make',
    [
        lambda: backoff.constant(-1),
        lambda: backoff.exponential(-1),
        lambda: backoff.exponential(1, factor=0.5),
        lambda: backoff.jitter(-1),
        lambda: backoff.constant(1).cap(-1),
        lambda: backoff.constant(1).take(0),
    ],
)
def test_rejects_invalid_arguments(make: Callable[[], t.Any]) -> None:
    with pytest.raises(ValueError, match='must be'):
        make()


def test_custom_backoff() -> None:
    class Linear(Backoff):
        def __call__(self, attempt: int) -> float:
            return attempt

    assert pauses(Linear().cap(2) + backoff.constant(1), 3) == [2, 3, 3]
