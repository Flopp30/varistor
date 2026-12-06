"""Wide middleware: one class with a method per point of the pipeline."""

import typing as t
from collections.abc import Awaitable, Callable

from varistor.aio.context import Context

__all__ = ['Middleware']


class Middleware:
    """Base class of async middleware.

    Every method passes the call through; override the points you need. A pipeline puts
    only overridden methods into its chain.
    """

    async def operation(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        """Wrap the whole call, once."""
        return await call_next(ctx)

    async def attempt(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        """Wrap each attempt, right inside retry; once without retry."""
        return await call_next(ctx)

    async def call(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        """Wrap the function itself: each attempt and each hedge branch."""
        return await call_next(ctx)

    async def fallback(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        """Wrap the `fallback` step; called only when the slot is filled."""
        return await call_next(ctx)

    async def cache(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        """Wrap the `cache` step; called only when the slot is filled."""
        return await call_next(ctx)

    async def total_attempts_timeout(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        """Wrap the `total_attempts_timeout` step; called only when the slot is filled."""
        return await call_next(ctx)

    async def retry(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        """Wrap the `retry` step; called only when the slot is filled."""
        return await call_next(ctx)

    async def circuit_breaker(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        """Wrap the `circuit_breaker` step; called only when the slot is filled."""
        return await call_next(ctx)

    async def hedge(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        """Wrap the `hedge` step; called only when the slot is filled."""
        return await call_next(ctx)

    async def rate_limiter(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        """Wrap the `rate_limiter` step; called only when the slot is filled."""
        return await call_next(ctx)

    async def bulkhead(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        """Wrap the `bulkhead` step; called only when the slot is filled."""
        return await call_next(ctx)

    async def attempt_timeout(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        """Wrap the `attempt_timeout` step; called only when the slot is filled."""
        return await call_next(ctx)
