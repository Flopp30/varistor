# Getting started

varistor wraps calls to unreliable resources — HTTP APIs, databases, LLM providers — in
resilience policies: retries, circuit breakers, timeouts, rate limits, bulkheads, hedging,
caching and fallbacks. The policies are combined in one pipeline, with the same API for sync and
async code.

## Installation

```bash
pip install varistor
```

Optional integrations are installed as extras:

| Extra | Gives |
|---|---|
| `varistor[redis]` | circuits, rate limits and cache shared across processes |
| `varistor[sentry]` | spans and breadcrumbs in Sentry |
| `varistor[prometheus]` | Prometheus metrics |

## Sync and async

Everything that depends on how your code runs lives in two packages under the same names:
`varistor.sync` and `varistor.aio`. Pick it by the function you wrap:
`def` — `sync`, `async def` — `aio`.

=== "async"

    ```python
    from varistor import aio

    pipeline = aio.Pipeline(retry=aio.Retry(attempts=3), attempt_timeout=2)


    @pipeline
    async def fetch(order_id: int) -> dict: ...
    ```

=== "sync"

    ```python
    from varistor import sync

    pipeline = sync.Pipeline(retry=sync.Retry(attempts=3))


    @pipeline
    def fetch(order_id: int) -> dict: ...
    ```

What does not depend on the mode is shared: strategies and classifiers in `varistor.strategies`,
errors in `varistor.errors`, events in `varistor.events`.

## Pipeline

A pipeline holds the policies. Each one has its own slot, every slot is optional, and the order
is always the same, whatever order you pass them in:

```
fallback → cache → total_attempts_timeout → retry → circuit_breaker → hedge
         → rate_limiter → bulkhead → attempt_timeout → your function
```

So a fallback sees the failure only after all retries, a retry sees circuit breaker rejections, and each attempt gets its own timeout.

A pipeline is immutable and can be reused by many functions. Use it as a decorator, or call
through it once:

```python
@pipeline
async def fetch(order_id: int) -> dict: ...


order = await pipeline.call(client.get_order, order_id)
```

A single policy works as a decorator as well, without a pipeline:

```python
@aio.Retry(attempts=3)
async def fetch(order_id: int) -> dict: ...
```

## Policies

| Policy | What it does | `sync` | `aio` |
|---|---|:---:|:---:|
| [Retry](policies/retry.md) | calls again on matching failures, with a pause | ✓ | ✓ |
| [Circuit breaker](policies/circuit-breaker.md) | stops calling a failing resource for a while | ✓ | ✓ |
| [Rate limiter](policies/rate-limiter.md) | limits how often calls run | ✓ | ✓ |
| [Bulkhead](policies/bulkhead.md) | limits how many calls run at once | ✓ | ✓ |
| [Cache](policies/cache.md) | returns a stored result instead of calling again | ✓ | ✓ |
| [Fallback](policies/fallback.md) | returns a value instead of a failure | ✓ | ✓ |
| [Timeout](policies/timeout.md) | limits how long a call may take | — | ✓ |
| [Hedge](policies/hedge.md) | starts an extra call when the first one is slow | — | ✓ |

Timeout and Hedge are async only: a sync call cannot be interrupted safely, and running it several
times at once needs tasks. All other policies have the same parameters in both modes.

## Which failures a policy handles

Policies that react to failures take `on=`: an exception type, a tuple of them, or a classifier
from `varistor.strategies`:

```python
from varistor.strategies import on, on_result

on(ConnectionError, TimeoutError)
on(OSError, exclude=PermissionError)
on(HTTPStatusError, when=lambda e: e.response.status_code in {429, 502, 503})
on_result(lambda response: response.status_code >= 500)
on(TransportError) | on_result(lambda response: response.status_code >= 500)
```

To fail at once, without retries, raise `varistor.errors.Permanent(exc)` from the function: no policy retries it,
and the caller gets `exc` itself.

## Errors

When a policy refuses a call, it raises a subclass of `varistor.errors.VaristorError`:

| Error | Raised when |
|---|---|
| `VaristorCircuitOpenError` | the circuit is open; `retry_after` says for how long |
| `VaristorRateLimitedError` | no permit within `max_wait`; `retry_after` says when one comes |
| `VaristorBulkheadFullError` | all slots and the queue are taken |
| `VaristorTimeoutError` | a timeout expired |

Exceptions of your function pass through unchanged.
