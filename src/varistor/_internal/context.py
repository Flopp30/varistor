"""State of one call shared by both modes."""

import dataclasses
import inspect
import typing as t
from collections.abc import Callable

from varistor._internal.interfaces import Clock
from varistor.events import Events

__all__ = ['BaseContext', 'Call', 'default_operation']


def default_operation(fn: Callable[..., t.Any]) -> str:
    """Operation name of `fn`: `module.qualname`."""
    return f'{getattr(fn, "__module__", None)}.{fn.__qualname__}'


class Call:
    """The function call: `fn` with `args` and `kwargs`. Middleware may change them."""

    __slots__ = ('_signature', 'args', 'fn', 'kwargs')

    def __init__(
        self,
        fn: Callable[..., t.Any],
        args: tuple[t.Any, ...],
        kwargs: dict[str, t.Any],
        signature: inspect.Signature | None = None,
    ) -> None:
        self.fn = fn
        self.args = args
        self.kwargs = kwargs
        self._signature = signature

    @property
    def arguments(self) -> dict[str, t.Any]:
        """Arguments by parameter name, defaults included. Recomputed on every access."""
        if self._signature is None:
            self._signature = inspect.signature(self.fn)
        bound = self._signature.bind(*self.args, **self.kwargs)
        bound.apply_defaults()
        return dict(bound.arguments)

    def copy(self) -> 'Call':
        """Return a call with the same function and arguments and its own `kwargs` dict."""
        return Call(self.fn, self.args, dict(self.kwargs), self._signature)

    def __repr__(self) -> str:
        return f'Call({self.fn.__qualname__}, args={self.args!r}, kwargs={self.kwargs!r})'


@dataclasses.dataclass(slots=True, kw_only=True, eq=False)
class BaseContext:
    """Fields shared by both modes.

    Attributes:
        operation: Name of the logical operation; by default `module.qualname` of the function.
        call: The function call.
        backend: Backend of the pipeline; each mode narrows its type.
        events: Events container of the pipeline.
        attempt: Number of the current attempt, starting from 1; set by Retry.
        items: Free-form data shared between middleware.
    """

    operation: str
    call: Call
    backend: Clock
    events: Events | None = None
    attempt: int = 1
    items: dict[str, t.Any] = dataclasses.field(default_factory=dict)
