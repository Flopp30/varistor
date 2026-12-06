"""Sentry integration of async pipelines; needs the `varistor[sentry]` extra."""

import typing as t
from collections.abc import Awaitable, Callable

try:
    import sentry_sdk  # noqa: F401
except ImportError as error:
    message = "varistor.integrations.sentry.aio needs sentry-sdk: pip install 'varistor[sentry]'"
    raise ImportError(message) from error

from varistor.aio.context import Context
from varistor.aio.middleware import Middleware
from varistor.events import Event, Events
from varistor.integrations.sentry._common import (
    ATTEMPT_OP,
    OPERATION_OP,
    sentry_breadcrumbs,
    start_span,
)

__all__ = ['SentryMiddleware', 'instrument', 'sentry_breadcrumbs']


class SentryMiddleware(Middleware):
    """Open a Sentry span for the whole call and a child span for each attempt."""

    async def operation(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        with start_span(ctx.operation, OPERATION_OP, {}):
            return await call_next(ctx)

    async def attempt(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        with start_span(ctx.operation, ATTEMPT_OP, {'varistor.attempt': ctx.attempt}):
            return await call_next(ctx)


def instrument(events: Events) -> SentryMiddleware:
    """Subscribe `sentry_breadcrumbs` to every event of `events`; return the middleware."""
    events.subscribe(Event, sentry_breadcrumbs)
    return SentryMiddleware()
