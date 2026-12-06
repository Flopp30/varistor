import threading
import typing as t
from collections.abc import Callable

import pytest

from varistor._internal.rate_limiter import MemoryRateLimiterStorage
from varistor.strategies import Rate, rate


def test_token_bucket_burst_then_refill() -> None:
    state = rate.token_bucket(2, per=1).new_state()
    assert state.acquire(0, max_wait=0) == 0
    assert state.acquire(0, max_wait=0) == 0
    assert state.acquire(0, max_wait=0) == 0.5  # rejected: a token in 0.5 s
    assert state.acquire(0.5, max_wait=0) == 0


def test_token_bucket_burst_smaller_than_rate() -> None:
    state = rate.token_bucket(10, per=1, burst=1).new_state()
    assert state.acquire(0, max_wait=0) == 0
    assert state.acquire(0, max_wait=0) == pytest.approx(0.1)


def test_token_bucket_does_not_overfill() -> None:
    state = rate.token_bucket(1, per=1, burst=2).new_state()
    state.acquire(0, max_wait=0)
    assert state.acquire(100, max_wait=0) == 0
    assert state.acquire(100, max_wait=0) == 0
    assert state.acquire(100, max_wait=0) == 1


def test_token_bucket_reserves_ahead() -> None:
    state = rate.token_bucket(1, per=1).new_state()
    assert state.acquire(0, max_wait=5) == 0
    assert state.acquire(0, max_wait=5) == 1  # reserved: runs at 1
    assert state.acquire(0, max_wait=5) == 2  # reserved: runs at 2
    assert state.acquire(0, max_wait=1) == 3  # rejected, nothing reserved
    assert state.acquire(0, max_wait=5) == 3


def test_sliding_window() -> None:
    state = rate.sliding_window(2, per=10).new_state()
    assert state.acquire(0, max_wait=0) == 0
    assert state.acquire(1, max_wait=0) == 0
    assert state.acquire(2, max_wait=0) == 8  # rejected: the first call leaves at 10
    assert state.acquire(10, max_wait=0) == 0
    assert state.acquire(10.5, max_wait=0) == 0.5


def test_sliding_window_reserves_ahead() -> None:
    state = rate.sliding_window(1, per=10).new_state()
    assert state.acquire(0, max_wait=30) == 0
    assert state.acquire(0, max_wait=30) == 10
    assert state.acquire(0, max_wait=30) == 20
    assert state.acquire(0, max_wait=5) == 30  # rejected, nothing reserved
    assert state.acquire(25, max_wait=0) == 5


@pytest.mark.parametrize(
    ('make', 'message'),
    [
        (lambda: rate.token_bucket(0, per=1), 'n must be'),
        (lambda: rate.token_bucket(1, per=0), 'per must be'),
        (lambda: rate.token_bucket(1, per=1, burst=0), 'burst must be'),
        (lambda: rate.sliding_window(1, per=-1), 'per must be'),
    ],
)
def test_validation(make: Callable[[], t.Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        make()


def test_strategies_expose_their_parameters() -> None:
    assert rate.token_bucket(100, per=1) == rate.TokenBucket(100, 1, 100)
    assert rate.sliding_window(5, per=60) == rate.SlidingWindow(5, 60)
    with pytest.raises(ValueError, match='burst must be'):
        rate.TokenBucket(1, 1, 0)


def test_repr() -> None:
    bucket = rate.token_bucket(100, per=1, burst=20)
    assert repr(bucket) == 'rate.token_bucket(100, per=1, burst=20)'
    assert repr(rate.sliding_window(5, per=60)) == 'rate.sliding_window(5, per=60)'


def test_memory_storage_keeps_a_state_per_key() -> None:
    storage = MemoryRateLimiterStorage()
    limit = rate.token_bucket(1, per=1)
    assert storage.rate_acquire('a', limit, 0, 0) == 0
    assert storage.rate_acquire('a', limit, 0, 0) == 1
    assert storage.rate_acquire('b', limit, 0, 0) == 0


def test_memory_storage_is_thread_safe() -> None:
    storage = MemoryRateLimiterStorage()
    limit = rate.token_bucket(100, per=1)
    granted: list[float] = []

    def take() -> None:
        for _ in range(50):
            if storage.rate_acquire('a', limit, 0, 0) == 0:
                granted.append(0)

    threads = [threading.Thread(target=take) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(granted) == 100


def test_custom_rate_repr() -> None:
    class Unlimited(Rate):
        pass

    assert repr(Unlimited()) == 'test_custom_rate_repr.<locals>.Unlimited()'
