"""Prometheus metrics of sync pipelines; needs the `varistor[prometheus]` extra.

Importing this module does not import `prometheus_client`; `PrometheusMetrics` does.
"""

import typing as t
from collections.abc import Callable

from varistor.events import Event, Events
from varistor.integrations.prometheus._common import PrometheusMetrics
from varistor.sync.context import Context
from varistor.sync.middleware import Middleware

__all__ = ['PrometheusMetrics', 'PrometheusMiddleware', 'instrument']


class PrometheusMiddleware(Middleware):
    """Observe durations of whole calls and of attempts, in backend time."""

    def __init__(self, metrics: PrometheusMetrics) -> None:
        self.metrics = metrics

    def operation(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        start = ctx.backend.now()
        outcome = 'error'
        try:
            result = call_next(ctx)
            outcome = 'success'
            return result
        finally:
            seconds = ctx.backend.now() - start
            self.metrics.operation_duration.labels(ctx.operation, outcome).observe(seconds)

    def attempt(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        start = ctx.backend.now()
        outcome = 'error'
        try:
            result = call_next(ctx)
            outcome = 'success'
            return result
        finally:
            seconds = ctx.backend.now() - start
            self.metrics.attempt_duration.labels(ctx.operation, outcome).observe(seconds)


def instrument(events: Events, metrics: PrometheusMetrics) -> PrometheusMiddleware:
    """Subscribe `metrics` to every event of `events`; return the middleware."""
    events.subscribe(Event, metrics.on_event)
    return PrometheusMiddleware(metrics)
