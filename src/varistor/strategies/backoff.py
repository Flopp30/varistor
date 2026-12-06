"""Pauses between attempts: `backoff.exponential(0.1).cap(10) + backoff.jitter(0.5)`."""

import math
import random as _random
from collections.abc import Callable

__all__ = ['Backoff', 'BackoffPrefix', 'constant', 'exponential', 'jitter']


class Backoff:
    """Pause before the next attempt. Add strategies with `+`, limit with `.cap()`."""

    def __call__(self, attempt: int) -> float:
        """Return the pause in seconds after `attempt` attempts (1 after the first one)."""
        raise NotImplementedError

    def __repr__(self) -> str:
        return f'{type(self).__qualname__}()'

    def __add__(self, other: 'Backoff') -> 'Backoff':
        return _Sum(self, other)

    def cap(self, maximum: float) -> 'Backoff':
        """Never pause longer than `maximum` seconds."""
        if maximum < 0:
            raise ValueError(f'maximum must be non-negative, got {maximum}')
        return _Cap(self, maximum)

    def take(self, n: int) -> 'BackoffPrefix':
        """Use this strategy for the first `n` pauses; finish with `.then(other)`."""
        if n < 1:
            raise ValueError(f'n must be at least 1, got {n}')
        return BackoffPrefix(self, n)


class BackoffPrefix:
    """First `n` pauses of a strategy, waiting for `.then()` to say what follows."""

    def __init__(self, first: Backoff, n: int) -> None:
        self._first = first
        self._n = n

    def then(self, rest: Backoff) -> Backoff:
        """Continue with `rest`; its attempt numbering starts over from 1."""
        return _Then(self._first, self._n, rest)


class _Sum(Backoff):
    def __init__(self, left: Backoff, right: Backoff) -> None:
        self._left, self._right = left, right

    def __call__(self, attempt: int) -> float:
        return self._left(attempt) + self._right(attempt)

    def __repr__(self) -> str:
        return f'{self._left!r} + {self._right!r}'


class _Cap(Backoff):
    def __init__(self, inner: Backoff, maximum: float) -> None:
        self._inner = inner
        self._maximum = maximum

    def __call__(self, attempt: int) -> float:
        return min(self._inner(attempt), self._maximum)

    def __repr__(self) -> str:
        inner = f'({self._inner!r})' if isinstance(self._inner, _Sum) else repr(self._inner)
        return f'{inner}.cap({self._maximum})'


class _Then(Backoff):
    def __init__(self, first: Backoff, n: int, rest: Backoff) -> None:
        self._first = first
        self._n = n
        self._rest = rest

    def __call__(self, attempt: int) -> float:
        if attempt <= self._n:
            return self._first(attempt)
        return self._rest(attempt - self._n)

    def __repr__(self) -> str:
        first = f'({self._first!r})' if isinstance(self._first, _Sum) else repr(self._first)
        return f'{first}.take({self._n}).then({self._rest!r})'


class _Constant(Backoff):
    def __init__(self, seconds: float) -> None:
        self._seconds = seconds

    def __call__(self, attempt: int) -> float:
        return self._seconds

    def __repr__(self) -> str:
        return f'backoff.constant({self._seconds})'


class _Exponential(Backoff):
    def __init__(self, base: float, factor: float) -> None:
        self._base = base
        self._factor = factor

    def __call__(self, attempt: int) -> float:
        try:
            return self._base * float(self._factor) ** (attempt - 1)
        except OverflowError:
            return math.inf

    def __repr__(self) -> str:
        return f'backoff.exponential({self._base}, factor={self._factor})'


class _Jitter(Backoff):
    def __init__(self, seconds: float, random: Callable[[], float]) -> None:
        self._seconds = seconds
        self._random = random

    def __call__(self, attempt: int) -> float:
        return self._seconds * self._random()

    def __repr__(self) -> str:
        return f'backoff.jitter({self._seconds})'


def constant(seconds: float) -> Backoff:
    """Pause the same `seconds` every time."""
    _check_non_negative('seconds', seconds)
    return _Constant(seconds)


def exponential(base: float, *, factor: float = 2) -> Backoff:
    """Pause `base`, then `base * factor`, `base * factor**2`, ... seconds."""
    _check_non_negative('base', base)
    if factor < 1:
        raise ValueError(f'factor must be at least 1, got {factor}')
    return _Exponential(base, factor)


def jitter(seconds: float, *, random: Callable[[], float] = _random.random) -> Backoff:
    """Random pause from 0 to `seconds`; add it to another strategy.

    Args:
        seconds: Upper bound of the random pause.
        random: Source of numbers in `[0, 1)`; pass a fixed one in tests.
    """
    _check_non_negative('seconds', seconds)
    return _Jitter(seconds, random)


def _check_non_negative(name: str, value: float) -> None:
    if value < 0:
        raise ValueError(f'{name} must be non-negative, got {value}')
