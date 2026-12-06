"""Prometheus metrics of async pipelines; needs the `varistor[prometheus]` extra.

Importing this module does not import `prometheus_client`; `PrometheusMetrics` does.
"""

import typing as t
from collections.abc import Awaitable, Callable

from varistor.aio.context import Context
from varistor.aio.middleware import Middleware
from varistor.events import Event, Events
from varistor.integrations.prometheus._common import PrometheusMetrics

__all__ = ['PrometheusMetrics', 'PrometheusMiddleware', 'instrument']


class PrometheusMiddleware(Middleware):
    """Observe durations of whole calls and of attempts, in backend time."""

    def __init__(self, metrics: PrometheusMetrics) -> None:
        self.metrics = metrics

    async def operation(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        start = ctx.backend.now()
        outcome = 'error'
        try:
            result = await call_next(ctx)
            outcome = 'success'
            return result
        finally:
            seconds = ctx.backend.now() - start
            self.metrics.operation_duration.labels(ctx.operation, outcome).observe(seconds)

    async def attempt(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        start = ctx.backend.now()
        outcome = 'error'
        try:
            result = await call_next(ctx)
            outcome = 'success'
            return result
        finally:
            seconds = ctx.backend.now() - start
            self.metrics.attempt_duration.labels(ctx.operation, outcome).observe(seconds)


def instrument(events: Events, metrics: PrometheusMetrics) -> PrometheusMiddleware:
    """Subscribe `metrics` to every event of `events`; return the middleware."""
    events.subscribe(Event, metrics.on_event)
    return PrometheusMiddleware(metrics)
