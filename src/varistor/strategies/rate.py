"""How often calls may run: `rate.token_bucket(100, per=1, burst=20)`."""

import bisect
import dataclasses

__all__ = ['Rate', 'RateState', 'SlidingWindow', 'TokenBucket', 'sliding_window', 'token_bucket']


class Rate:
    """How often calls may run: `rate.token_bucket(...)`, `rate.sliding_window(...)`."""

    def __repr__(self) -> str:
        return f'{type(self).__qualname__}()'

    def new_state(self) -> 'RateState':
        """Return a fresh limit state for an in-memory storage."""
        raise NotImplementedError


class RateState:
    """Mutable state of one limit; the storage serializes access to it."""

    def acquire(self, now: float, max_wait: float) -> float:
        """Take a permit at `now`; return the pause before the call may run.

        When the pause exceeds `max_wait`, nothing is taken and the pause says when
        a permit frees up.
        """
        raise NotImplementedError


@dataclasses.dataclass(frozen=True, slots=True, repr=False)
class TokenBucket(Rate):
    """Bucket of `burst` permits, refilled by `n` every `per` seconds.

    Made by `rate.token_bucket()`; storages read its fields to run the algorithm.
    """

    n: int
    per: float
    burst: int

    def __post_init__(self) -> None:
        _check(self.n, self.per)
        if self.burst < 1:
            raise ValueError(f'burst must be at least 1, got {self.burst}')

    def new_state(self) -> RateState:
        return _BucketState(self)

    def __repr__(self) -> str:
        return f'rate.token_bucket({self.n}, per={self.per}, burst={self.burst})'


class _BucketState(RateState):
    def __init__(self, rate: TokenBucket) -> None:
        self._refill = rate.n / rate.per  # tokens per second
        self._burst = rate.burst
        self._tokens = float(rate.burst)  # below 1 once reserved ahead
        self._updated: float | None = None

    def acquire(self, now: float, max_wait: float) -> float:
        if self._updated is not None:
            refilled = self._tokens + (now - self._updated) * self._refill
            self._tokens = min(float(self._burst), refilled)
        self._updated = now
        wait = 0.0 if self._tokens >= 1 else (1 - self._tokens) / self._refill
        if wait <= max_wait:
            self._tokens -= 1
        return wait


@dataclasses.dataclass(frozen=True, slots=True, repr=False)
class SlidingWindow(Rate):
    """At most `n` calls in any `per` seconds.

    Made by `rate.sliding_window()`; storages read its fields to run the algorithm.
    """

    n: int
    per: float

    def __post_init__(self) -> None:
        _check(self.n, self.per)

    def new_state(self) -> RateState:
        return _WindowState(self)

    def __repr__(self) -> str:
        return f'rate.sliding_window({self.n}, per={self.per})'


class _WindowState(RateState):
    def __init__(self, rate: SlidingWindow) -> None:
        self._n = rate.n
        self._per = rate.per
        self._starts: list[float] = []  # sorted start times, reserved ones in the future

    def acquire(self, now: float, max_wait: float) -> float:
        del self._starts[: bisect.bisect_right(self._starts, now - self._per)]
        # The window is full: start when the n-th latest call leaves it.
        full = len(self._starts) >= self._n
        start = max(now, self._starts[-self._n] + self._per) if full else now
        wait = start - now
        if wait <= max_wait:
            bisect.insort(self._starts, start)
        return wait


def token_bucket(n: int, *, per: float, burst: int | None = None) -> Rate:
    """`n` calls per `per` seconds on average, up to `burst` at once (default `n`)."""
    return TokenBucket(n, per, n if burst is None else burst)


def sliding_window(n: int, *, per: float) -> Rate:
    """At most `n` calls in any `per` seconds."""
    return SlidingWindow(n, per)


def _check(n: int, per: float) -> None:
    if n < 1:
        raise ValueError(f'n must be at least 1, got {n}')
    if per <= 0:
        raise ValueError(f'per must be positive, got {per}')
