"""Decoration: wrap an `async def` function into one step `(ctx, call_next)`."""

import functools
import inspect
import typing as t
from collections.abc import Awaitable, Callable, Coroutine

from varistor._internal.context import Call, default_operation
from varistor.aio.context import Context
from varistor.aio.interfaces import Backend
from varistor.errors import Permanent
from varistor.events import Events

__all__ = ['Step', 'decorate']

P = t.ParamSpec('P')
R = t.TypeVar('R')

Step = Callable[[Context, Callable[[Context], Awaitable[R]]], Awaitable[R]]


def decorate(
    fn: Callable[P, Awaitable[R]],
    step: Step[R],
    *,
    backend: Backend,
    events: Events | None = None,
    operation: str | None = None,
) -> Callable[P, Coroutine[t.Any, t.Any, R]]:
    """Async function that runs `fn` through `step`; `TypeError` for a sync `def`."""
    if not inspect.iscoroutinefunction(fn):
        raise TypeError(f'{fn.__qualname__} is not a coroutine function, use varistor.sync')
    signature = inspect.signature(fn)
    name = operation or default_operation(fn)

    async def invoke(ctx: Context) -> R:
        return t.cast(R, await ctx.call.fn(*ctx.call.args, **ctx.call.kwargs))

    @functools.wraps(fn)
    async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        call = Call(fn, args, kwargs, signature)
        ctx = Context(operation=name, call=call, backend=backend, events=events)
        try:
            return await step(ctx, invoke)
        except Permanent as permanent:
            exc = permanent.exc
        raise exc

    return wrapper
