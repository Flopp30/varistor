"""When to stop retrying: `stop.attempts(5) | stop.elapsed(30)`."""

import typing as t

from varistor.strategies._composite import CallableComposite, Combinable

__all__ = ['Stop', 'attempts', 'elapsed']


class Stop(Combinable['Stop']):
    """Decides when retrying ends. Combine with `|` (either) and `&` (both)."""

    def __call__(self, attempt: int, elapsed: float) -> bool:
        """Return whether to stop after `attempt` attempts that took `elapsed` seconds."""
        raise NotImplementedError

    def _composite(self, op: str, parts: tuple[t.Any, ...]) -> 'Stop':
        return _StopComposite(op, parts)


class _StopComposite(CallableComposite, Stop):
    pass


class _Attempts(Stop):
    def __init__(self, n: int) -> None:
        self._n = n

    def __call__(self, attempt: int, elapsed: float) -> bool:
        return attempt >= self._n

    def __repr__(self) -> str:
        return f'stop.attempts({self._n})'


class _Elapsed(Stop):
    def __init__(self, seconds: float) -> None:
        self._seconds = seconds

    def __call__(self, attempt: int, elapsed: float) -> bool:
        return elapsed >= self._seconds

    def __repr__(self) -> str:
        return f'stop.elapsed({self._seconds})'


def attempts(n: int) -> Stop:
    """Stop after `n` attempts in total (the first call included)."""
    if n < 1:
        raise ValueError(f'attempts must be at least 1, got {n}')
    return _Attempts(n)


def elapsed(seconds: float) -> Stop:
    """Stop once `seconds` have passed since the first attempt started."""
    if seconds < 0:
        raise ValueError(f'seconds must be non-negative, got {seconds}')
    return _Elapsed(seconds)
