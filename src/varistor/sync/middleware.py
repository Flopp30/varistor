"""Wide middleware: one class with a method per point of the pipeline."""

import typing as t
from collections.abc import Callable

from varistor.sync.context import Context

__all__ = ['Middleware']


class Middleware:
    """Base class of sync middleware.

    Every method passes the call through; override the points you need. A pipeline puts
    only overridden methods into its chain.
    """

    def operation(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        """Wrap the whole call, once."""
        return call_next(ctx)

    def attempt(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        """Wrap each attempt, right inside retry; once without retry."""
        return call_next(ctx)

    def call(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        """Wrap the function itself, on each attempt."""
        return call_next(ctx)

    def fallback(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        """Wrap the `fallback` step; called only when the slot is filled."""
        return call_next(ctx)

    def cache(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        """Wrap the `cache` step; called only when the slot is filled."""
        return call_next(ctx)

    def retry(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        """Wrap the `retry` step; called only when the slot is filled."""
        return call_next(ctx)

    def circuit_breaker(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        """Wrap the `circuit_breaker` step; called only when the slot is filled."""
        return call_next(ctx)

    def rate_limiter(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        """Wrap the `rate_limiter` step; called only when the slot is filled."""
        return call_next(ctx)

    def bulkhead(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        """Wrap the `bulkhead` step; called only when the slot is filled."""
        return call_next(ctx)
