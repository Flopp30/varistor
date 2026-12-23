# Prometheus

!!! info "Modes"
    sync and async: `varistor.integrations.prometheus.sync` and
    `varistor.integrations.prometheus.aio`, with the same names.

```bash
pip install 'varistor[prometheus]'   # prometheus-client 0.18 or later
```

```python
from varistor import aio
from varistor.events import Events
from varistor.integrations.prometheus import aio as prometheus

events = Events()
metrics = prometheus.PrometheusMetrics(prefix='billing')
pipeline = aio.Pipeline(
    retry=aio.Retry(),
    middleware=[prometheus.instrument(events, metrics)],
    events=events,
)
```

`instrument(...)` subscribes the integration to an `Events` and returns a middleware. Pass the
same `Events` to the pipeline. One `Events` and one `instrument(...)` call can serve many
pipelines; calling it again with the same `Events` does not double the events.

`PrometheusMetrics(registry=None, prefix='varistor')` registers the metrics in `registry`, the
default one if `None`. Make it once per registry and share it among pipelines: registering the
same metric twice is an error in `prometheus_client`. Several `PrometheusMetrics` can share a
registry if their prefixes differ.

| Metric | Type | Labels |
|---|---|---|
| `{prefix}_operation_duration_seconds` | histogram | `operation`, `outcome` (`success`, `error`) |
| `{prefix}_attempt_duration_seconds` | histogram | `operation`, `outcome` |
| `{prefix}_events_total` | counter | `policy`, `operation`, `event` (the event type) |
| `{prefix}_circuit_state` | gauge | `policy`; `0` closed, `1` half-open, `2` open |

## Histogram buckets

By default the histograms use the standard buckets of `prometheus_client`, which end at 10
seconds: longer calls all land in `+Inf`. For slow calls, pass your own bounds in seconds, in
ascending order; `+Inf` is added for you. `operation_buckets` is for whole calls, retries and
pauses included, `attempt_buckets` for single attempts:

```python
llm_metrics = prometheus.PrometheusMetrics(
    prefix='llm',
    operation_buckets=(5, 15, 30, 60, 120, 300, 600),
    attempt_buckets=(1, 5, 15, 30, 60, 120, 300),
)
```

Each `PrometheusMetrics` has its own buckets, so domains with different durations can use
different prefixes and buckets in one registry.

## Multiprocess mode

`prometheus_client` is imported only when `PrometheusMetrics` is made, not on import of the module:
it picks the multiprocess mode by `PROMETHEUS_MULTIPROC_DIR` when imported, and the application
may set it late. In multiprocess mode, `circuit_state` keeps the most recent value of all
processes.

With a [shared circuit](redis.md#circuit-breaker), every process sets
`circuit_state` as soon as it learns about a transition from Redis, so the gauge shows the state
of the circuit, not of one process. A circuit opened in memory while Redis was down is corrected on
the first call after Redis is back.

## Example queries

```promql
# share of calls that failed after all retries
sum by (operation) (rate(billing_operation_duration_seconds_count{outcome="error"}[5m]))
  / sum by (operation) (rate(billing_operation_duration_seconds_count[5m]))

# retries per second
sum by (operation) (rate(billing_events_total{event="RetryAttempted"}[5m]))

# open circuits
max by (policy) (billing_circuit_state) == 2
```
