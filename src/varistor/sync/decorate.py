"""Decoration: wrap a sync function into one step `(ctx, call_next)`."""

import functools
import inspect
import typing as t
from collections.abc import Callable

from varistor._internal.context import Call, default_operation
from varistor.errors import Permanent
from varistor.events import Events
from varistor.sync.context import Context
from varistor.sync.interfaces import Backend

__all__ = ['Step', 'decorate']

P = t.ParamSpec('P')
R = t.TypeVar('R')

Step = Callable[[Context, Callable[[Context], R]], R]


def decorate(
    fn: Callable[P, R],
    step: Step[R],
    *,
    backend: Backend,
    events: Events | None = None,
    operation: str | None = None,
) -> Callable[P, R]:
    """Sync function that runs `fn` through `step`; `TypeError` for `async def`."""
    if inspect.iscoroutinefunction(fn):
        raise TypeError(f'{fn.__qualname__} is a coroutine function, use varistor.aio')
    signature = inspect.signature(fn)
    name = operation or default_operation(fn)

    def invoke(ctx: Context) -> R:
        return t.cast(R, ctx.call.fn(*ctx.call.args, **ctx.call.kwargs))

    @functools.wraps(fn)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        call = Call(fn, args, kwargs, signature)
        ctx = Context(operation=name, call=call, backend=backend, events=events)
        try:
            return step(ctx, invoke)
        except Permanent as permanent:
            exc = permanent.exc
        raise exc

    return wrapper
