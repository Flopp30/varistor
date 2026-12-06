# varistor

**Composable resilience policies for Python.** Retries, circuit breakers, timeouts, rate limits,
bulkheads, hedging, caching and fallbacks — one pipeline, the same API for sync and async code.

> **Status:** alpha. The API may still change between minor versions.

**Documentation:** [English](https://flopp30.github.io/varistor/) · [Русский](https://flopp30.github.io/varistor/ru/)

```bash
pip install varistor
pip install 'varistor[redis]'        # shared state across processes
pip install 'varistor[sentry]'       # spans and breadcrumbs
pip install 'varistor[prometheus]'   # metrics
```

## Quick start

A pipeline holds the policies; decorate a function with it, or call through it once.

```python
import httpx

from varistor import aio
from varistor.strategies import backoff, on, trip

pipeline = aio.Pipeline(
    retry=aio.Retry(
        attempts=3,
        on=on(httpx.TransportError),
        backoff=backoff.exponential(0.2).cap(2) + backoff.jitter(0.1),
    ),
    circuit_breaker=aio.CircuitBreaker('payments', trip=trip.failure_rate(0.5)),
    attempt_timeout=2,
)


@pipeline
async def charge(order_id: int) -> dict:
    async with httpx.AsyncClient() as client:
        response = await client.post(f'https://payments.example/orders/{order_id}/charge')
        response.raise_for_status()
        return response.json()
```

Sync code uses the same names from `varistor.sync`:

```python
from varistor import sync

pipeline = sync.Pipeline(retry=sync.Retry(attempts=3, on=ConnectionError))
```

Every slot of the pipeline is optional, and the order is fixed: whatever you pass, the policies
always wrap the call the same way.

```
fallback → cache → total_attempts_timeout → retry → circuit_breaker → hedge
         → rate_limiter → bulkhead → attempt_timeout → your function
```

## Policies

| Policy | What it does | Modes |
|---|---|---|
| `Retry` | calls again on matching failures, with a backoff | sync, aio |
| `CircuitBreaker` | stops calling a failing resource for a while | sync, aio |
| `RateLimiter` | limits how often calls run: token bucket or sliding window | sync, aio |
| `Bulkhead` | limits how many calls run at once | sync, aio |
| `Cache` | returns a stored result instead of calling again | sync, aio |
| `Fallback` | returns a value instead of a failure | sync, aio |
| `Timeout` | limits one attempt (`attempt_timeout`) or all of them (`total_attempts_timeout`) | aio |
| `Hedge` | starts an extra call when the first one is slow | aio |

### Which outcomes count

`on=` decides what a policy handles: an exception type, a tuple of them, or a classifier.

```python
from varistor.strategies import on, on_result

on(ConnectionError, TimeoutError)
on(OSError, exclude=PermissionError)
on(httpx.HTTPStatusError, when=lambda e: e.response.status_code in {429, 502, 503})
on_result(lambda response: response.status_code >= 500)
on(httpx.TransportError) | on_result(lambda response: response.status_code >= 500)
```

To fail at once, without retries, raise `varistor.errors.Permanent(exc)`: the pipeline unwraps it
and raises `exc`.

### Naming calls

Events, metrics, spans and cache keys name a call by `module.qualname` of the function.
Give it a name of your own with `named()`:

```python
await pipeline.named('payments.charge').call(client.post, url, json=body)
```

## Observability

Policies report what they do as events. Subscribe a listener to an `Events` container and pass it
to the pipeline:

```python
from varistor.events import CircuitOpened, Events, RetryAttempted

events = Events()
events.subscribe(RetryAttempted, lambda event: log.warning('retry %s', event.operation))
events.subscribe(CircuitOpened, alert, policy='payments')

pipeline = aio.Pipeline(retry=aio.Retry(), events=events)
```

Middleware wraps the operation, every attempt or the call itself, e.g. to open spans. Ready-made
integrations:

```python
from varistor.integrations.prometheus import aio as prometheus
from varistor.integrations.sentry import aio as sentry

metrics = prometheus.PrometheusMetrics(prefix='billing')
pipeline = aio.Pipeline(
    retry=aio.Retry(),
    middleware=[sentry.instrument(events), prometheus.instrument(events, metrics)],
    events=events,
)
```

## Shared state

By default state lives in the process. To share circuits, rate limits and cache across processes,
pass a Redis storage:

```python
import redis.asyncio

from varistor import aio
from varistor.integrations.redis import aio as redis_storage
from varistor.strategies import rate

storage = redis_storage.RedisStorage(redis.asyncio.Redis(), prefix='billing')

breaker = aio.CircuitBreaker('payments', storage=storage)
limiter = aio.RateLimiter(rate.token_bucket(100, per=1), storage=storage)
cache = aio.Cache(ttl=60, storage=storage)
```

## Testing

Pipelines take time from a backend. With a fake one, backoffs, timeouts and recovery times pass
instantly and deterministically:

```python
from varistor import sync
from varistor.strategies import backoff
from varistor.sync.testing import FakeBackend
from varistor.testing import FakeClock


def test_retries_after_a_second() -> None:
    clock = FakeClock()
    calls = []

    @sync.Pipeline(
        retry=sync.Retry(attempts=2, on=ConnectionError, backoff=backoff.constant(1)),
        backend=FakeBackend(clock),
    )
    def fetch() -> int:
        calls.append(clock.now())
        if len(calls) == 1:
            raise ConnectionError
        return 200

    assert fetch() == 200
    assert calls == [0, 1]
```

`varistor.aio.testing.FakeBackend` does the same for async code.

## License

[MIT](LICENSE)
