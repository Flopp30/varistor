"""Prometheus metrics shared by both modes.

`prometheus_client` is imported only when `PrometheusMetrics` is made: it picks its
multiprocess mode by `PROMETHEUS_MULTIPROC_DIR` on import, which the application may set late.
"""

import typing as t
from collections.abc import Sequence

from varistor.events import CircuitClosed, CircuitEvent, CircuitHalfOpened, CircuitOpened, Event

__all__ = ['PrometheusMetrics']

_CIRCUIT_STATES: dict[type[CircuitEvent], int] = {
    CircuitClosed: 0,
    CircuitHalfOpened: 1,
    CircuitOpened: 2,
}


class PrometheusMetrics:
    """Metrics of varistor policies; make one per registry and share it by pipelines.

    Attributes:
        operation_duration: Histogram of whole calls, by `operation` and `outcome`.
        attempt_duration: Histogram of attempts, by `operation` and `outcome`.
        events: Counter of events, by `policy`, `operation` and `event` (class name).
        circuit_state: Gauge of circuits by `policy`: 0 closed, 1 half-open, 2 open.
    """

    def __init__(
        self,
        *,
        registry: t.Any = None,
        prefix: str = 'varistor',
        operation_buckets: Sequence[float] | None = None,
        attempt_buckets: Sequence[float] | None = None,
    ) -> None:
        """Register the metrics in `registry`.

        Args:
            registry: Registry of the metrics; the default one if None.
            prefix: Start of every metric name, e.g. `varistor_events_total`.
            operation_buckets: Upper bounds of `operation_duration` buckets in seconds,
                ascending; the default buckets of `prometheus_client` (up to 10 s) if None.
            attempt_buckets: The same for `attempt_duration`.
        """
        try:
            import prometheus_client  # here, not on import: see the module docstring
        except ImportError as error:
            message = 'PrometheusMetrics needs prometheus-client: '
            raise ImportError(message + "pip install 'varistor[prometheus]'") from error

        if registry is None:
            registry = prometheus_client.REGISTRY
        default_buckets = prometheus_client.Histogram.DEFAULT_BUCKETS
        common: dict[str, t.Any] = {'namespace': prefix, 'registry': registry}
        self.operation_duration = prometheus_client.Histogram(
            'operation_duration_seconds',
            'Duration of calls through varistor pipelines, retries and pauses included.',
            ['operation', 'outcome'],
            buckets=default_buckets if operation_buckets is None else operation_buckets,
            **common,
        )
        self.attempt_duration = prometheus_client.Histogram(
            'attempt_duration_seconds',
            'Duration of single attempts of calls through varistor pipelines.',
            ['operation', 'outcome'],
            buckets=default_buckets if attempt_buckets is None else attempt_buckets,
            **common,
        )
        self.events = prometheus_client.Counter(
            'events',
            'Events of varistor policies.',
            ['policy', 'operation', 'event'],
            **common,
        )
        self.circuit_state = prometheus_client.Gauge(
            'circuit_state',
            'State of circuit breakers: 0 closed, 1 half-open, 2 open.',
            ['policy'],
            multiprocess_mode='mostrecent',
            **common,
        )

    def on_event(self, event: Event) -> None:
        """Event listener: count the event; circuit events also set the circuit state."""
        self.events.labels(event.policy, event.operation, type(event).__name__).inc()
        if isinstance(event, CircuitEvent):
            self.circuit_state.labels(event.policy).set(_CIRCUIT_STATES[type(event)])
