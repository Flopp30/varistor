import pytest

from varistor.strategies import Stop, stop


@pytest.mark.parametrize(
    ('strategy', 'attempt', 'elapsed', 'expected'),
    [
        (stop.attempts(3), 1, 0, False),
        (stop.attempts(3), 2, 100, False),
        (stop.attempts(3), 3, 0, True),
        (stop.attempts(1), 1, 0, True),  # no retries at all
        (stop.elapsed(10), 100, 9.9, False),
        (stop.elapsed(10), 1, 10, True),
        (stop.elapsed(0), 1, 0, True),
        (stop.attempts(3) | stop.elapsed(10), 3, 0, True),
        (stop.attempts(3) | stop.elapsed(10), 1, 10, True),
        (stop.attempts(3) | stop.elapsed(10), 2, 5, False),
        (stop.attempts(3) & stop.elapsed(10), 3, 5, False),
        (stop.attempts(3) & stop.elapsed(10), 1, 10, False),
        (stop.attempts(3) & stop.elapsed(10), 3, 10, True),
    ],
)
def test_stop(strategy: Stop, attempt: int, elapsed: float, expected: bool) -> None:
    assert strategy(attempt, elapsed) is expected


def test_repr_flattens_same_operator() -> None:
    combined = stop.attempts(5) | stop.elapsed(30) | stop.attempts(10)
    assert repr(combined) == '(stop.attempts(5) | stop.elapsed(30) | stop.attempts(10))'
    mixed = (stop.attempts(5) & stop.elapsed(1)) | stop.elapsed(30)
    assert repr(mixed) == '((stop.attempts(5) & stop.elapsed(1)) | stop.elapsed(30))'


@pytest.mark.parametrize('n', [0, -1])
def test_attempts_rejects_less_than_one(n: int) -> None:
    with pytest.raises(ValueError, match='at least 1'):
        stop.attempts(n)


def test_elapsed_rejects_negative() -> None:
    with pytest.raises(ValueError, match='non-negative'):
        stop.elapsed(-1)


def test_custom_stop() -> None:
    class Never(Stop):
        def __call__(self, attempt: int, elapsed: float) -> bool:
            return False

    assert not (Never() | stop.elapsed(10))(1, 0)
    assert (Never() | stop.attempts(1))(1, 0)
