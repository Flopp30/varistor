"""Prometheus integration against the real prometheus_client, one registry per test."""

import subprocess
import sys
from unittest import mock

import prometheus_client
import pytest

from tests.factories import make_async_fake_backend, make_fake_backend
from varistor import aio, sync
from varistor.errors import VaristorCircuitOpenError
from varistor.events import Events
from varistor.integrations.prometheus import aio as prometheus_aio
from varistor.integrations.prometheus import sync as prometheus_sync
from varistor.strategies import backoff, trip
from varistor.testing import FakeClock


@pytest.fixture
def registry() -> prometheus_client.CollectorRegistry:
    return prometheus_client.CollectorRegistry()


def test_durations_and_events(registry: prometheus_client.CollectorRegistry) -> None:
    clock = FakeClock()
    events = Events()
    metrics = prometheus_sync.PrometheusMetrics(registry=registry)
    calls = []

    @sync.Pipeline(
        retry=sync.Retry(attempts=2, backoff=backoff.constant(1)),
        middleware=[prometheus_sync.instrument(events, metrics)],
        events=events,
        backend=make_fake_backend(clock),
    )
    def fetch() -> int:
        calls.append(1)
        clock.advance(2)
        if len(calls) == 1:
            raise ConnectionError('refused')
        return 200

    assert fetch() == 200

    operation = f'{fetch.__module__}.{fetch.__qualname__}'

    def sample(name: str, **labels: str) -> float | None:
        return registry.get_sample_value(name, {'operation': operation, **labels})

    assert sample('varistor_operation_duration_seconds_sum', outcome='success') == 5
    assert sample('varistor_attempt_duration_seconds_sum', outcome='error') == 2
    assert sample('varistor_attempt_duration_seconds_sum', outcome='success') == 2
    assert sample('varistor_events_total', policy='retry', event='RetryAttempted') == 1


def test_circuit_state(registry: prometheus_client.CollectorRegistry) -> None:
    clock = FakeClock()
    events = Events()
    metrics = prometheus_sync.PrometheusMetrics(registry=registry, prefix='app')
    # reset() runs outside calls: its event goes to the breaker's own events
    breaker = sync.CircuitBreaker(
        'payments',
        trip=trip.consecutive(1),
        recovery_time=10,
        events=events,
    )

    @sync.Pipeline(
        circuit_breaker=breaker,
        middleware=[prometheus_sync.instrument(events, metrics)],
        events=events,
        backend=make_fake_backend(clock),
    )
    def fetch() -> int:
        raise ConnectionError('refused')

    def state() -> float | None:
        return registry.get_sample_value('app_circuit_state', {'policy': 'payments'})

    with pytest.raises(ConnectionError):
        fetch()
    assert state() == 2
    with pytest.raises(VaristorCircuitOpenError):
        fetch()
    clock.advance(10)
    with pytest.raises(ConnectionError):
        fetch()  # the probe fails: half-open, then open again
    assert state() == 2
    breaker.reset()
    assert state() == 0


async def test_async_durations(registry: prometheus_client.CollectorRegistry) -> None:
    clock = FakeClock()
    metrics = prometheus_aio.PrometheusMetrics(registry=registry)

    @aio.Pipeline(
        middleware=[prometheus_aio.instrument(Events(), metrics)],
        backend=make_async_fake_backend(clock),
    )
    async def fetch(code: int) -> int:
        clock.advance(3)
        if code >= 500:
            raise ConnectionError('refused')
        return code

    assert await fetch(200) == 200
    with pytest.raises(ConnectionError):
        await fetch(503)

    operation = f'{fetch.__module__}.{fetch.__qualname__}'
    for outcome in ('success', 'error'):
        labels = {'operation': operation, 'outcome': outcome}
        assert registry.get_sample_value('varistor_operation_duration_seconds_sum', labels) == 3
        assert registry.get_sample_value('varistor_attempt_duration_seconds_count', labels) == 1


def test_importing_the_modules_does_not_import_prometheus_client() -> None:
    code = (
        'import sys, varistor.integrations.prometheus.sync, varistor.integrations.prometheus.aio;'
        "sys.exit('prometheus_client' in sys.modules)"
    )
    subprocess.run([sys.executable, '-c', code], check=True)


def test_without_prometheus_client_metrics_say_what_to_install() -> None:
    with (
        mock.patch.dict(sys.modules, {'prometheus_client': None}),
        pytest.raises(ImportError, match=r"pip install 'varistor\[prometheus\]'"),
    ):
        prometheus_sync.PrometheusMetrics()


def test_default_registry() -> None:
    registry = prometheus_client.CollectorRegistry()
    with mock.patch('prometheus_client.REGISTRY', registry):
        metrics = prometheus_sync.PrometheusMetrics()
    metrics.events.labels('retry', 'op', 'RetryAttempted').inc()
    labels = {'policy': 'retry', 'operation': 'op', 'event': 'RetryAttempted'}
    assert registry.get_sample_value('varistor_events_total', labels) == 1


def test_instrument_per_pipeline_counts_once(registry: prometheus_client.CollectorRegistry) -> None:
    events = Events()
    metrics = prometheus_sync.PrometheusMetrics(registry=registry)
    retry = sync.Retry(attempts=2, backoff=backoff.constant(0))
    first, second = (
        sync.Pipeline(
            retry=retry,
            middleware=[prometheus_sync.instrument(events, metrics)],
            events=events,
        )
        for _ in range(2)
    )
    calls = []

    def fetch() -> int:
        calls.append(1)
        if len(calls) % 2:
            raise ConnectionError('refused')
        return 200

    assert first.call(fetch) == 200
    assert second.call(fetch) == 200

    operation = f'{fetch.__module__}.{fetch.__qualname__}'
    labels = {'policy': 'retry', 'operation': operation, 'event': 'RetryAttempted'}
    assert registry.get_sample_value('varistor_events_total', labels) == 2


def bucket_bounds(registry: prometheus_client.CollectorRegistry, histogram: str) -> list[float]:
    return [
        float(sample.labels['le'])
        for metric in registry.collect()
        if metric.name == histogram
        for sample in metric.samples
        if sample.name == f'{histogram}_bucket'
    ]


def test_buckets_per_prefix_in_one_registry(
    registry: prometheus_client.CollectorRegistry,
) -> None:
    clock = FakeClock()
    llm = prometheus_sync.PrometheusMetrics(
        registry=registry,
        prefix='llm',
        operation_buckets=(60, 300, 600),
        attempt_buckets=[30, 270],
    )
    billing = prometheus_sync.PrometheusMetrics(
        registry=registry,
        prefix='billing',
        operation_buckets=(1, 5),
        attempt_buckets=(0.5, 2),
    )

    def fetch() -> None:
        clock.advance(200)

    for metrics in (llm, billing):
        sync.Pipeline(
            middleware=[prometheus_sync.instrument(Events(), metrics)],
            backend=make_fake_backend(clock),
        ).call(fetch)

    inf = float('inf')
    assert bucket_bounds(registry, 'llm_operation_duration_seconds') == [60, 300, 600, inf]
    assert bucket_bounds(registry, 'llm_attempt_duration_seconds') == [30, 270, inf]
    assert bucket_bounds(registry, 'billing_operation_duration_seconds') == [1, 5, inf]
    assert bucket_bounds(registry, 'billing_attempt_duration_seconds') == [0.5, 2, inf]

    labels = {
        'operation': f'{fetch.__module__}.{fetch.__qualname__}',
        'outcome': 'success',
    }

    def count(histogram: str, le: str) -> float | None:
        return registry.get_sample_value(f'{histogram}_bucket', {**labels, 'le': le})

    assert count('llm_operation_duration_seconds', '60.0') == 0
    assert count('llm_operation_duration_seconds', '300.0') == 1
    assert count('billing_operation_duration_seconds', '5.0') == 0
    assert count('billing_operation_duration_seconds', '+Inf') == 1


def test_default_buckets(registry: prometheus_client.CollectorRegistry) -> None:
    metrics = prometheus_sync.PrometheusMetrics(registry=registry, attempt_buckets=(30, 270))
    metrics.operation_duration.labels('op', 'success')
    metrics.attempt_duration.labels('op', 'success')

    default = list(prometheus_client.Histogram.DEFAULT_BUCKETS)
    assert bucket_bounds(registry, 'varistor_operation_duration_seconds') == default
    assert bucket_bounds(registry, 'varistor_attempt_duration_seconds') == [30, 270, float('inf')]
