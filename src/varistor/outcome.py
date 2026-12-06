"""Outcome of one attempt and how to capture it."""

import dataclasses
import typing as t
from collections.abc import Awaitable, Callable

from varistor.errors import Permanent

__all__ = ['Outcome', 'capture', 'capture_async']

T = t.TypeVar('T')


@dataclasses.dataclass(frozen=True, slots=True)
class Outcome(t.Generic[T]):
    """Result of one attempt: either a value or an exception.

    `exception` is never a `Permanent`: the signal is unwrapped and recorded in `permanent`.
    """

    result: T | None = None
    exception: Exception | None = None
    permanent: bool = False

    def unwrap(self) -> T:
        """Return the result or raise the exception (re-wrapped in `Permanent` if it was)."""
        if self.exception is None:
            # `result` is `T` here, possibly None itself; mypy cannot narrow it.
            return t.cast(T, self.result)
        if self.permanent:
            raise Permanent(self.exception)
        raise self.exception


def capture(fn: Callable[[], T]) -> Outcome[T]:
    try:
        return Outcome(result=fn())
    except Permanent as signal:
        return Outcome(exception=signal.exc, permanent=True)
    except Exception as exc:
        return Outcome(exception=exc)


async def capture_async(fn: Callable[[], Awaitable[T]]) -> Outcome[T]:
    try:
        return Outcome(result=await fn())
    except Permanent as signal:
        return Outcome(exception=signal.exc, permanent=True)
    except Exception as exc:
        return Outcome(exception=exc)
