# Retry

!!! info "Modes"
    sync and async: `sync.Retry` and `aio.Retry`, with the same parameters.

Calls the function again when an attempt fails with an outcome it handles, with a pause between
attempts.

```python
from varistor import aio
from varistor.strategies import backoff, on

retry = aio.Retry(
    attempts=4,
    on=on(ConnectionError, TimeoutError),
    backoff=backoff.exponential(0.2).cap(5) + backoff.jitter(0.1),
)
pipeline = aio.Pipeline(retry=retry)
```

| Parameter | Default | Meaning |
|---|---|---|
| `attempts` | `3` | attempts in all, the first one included; `1` means no retries |
| `stop` | — | when to stop instead of `attempts`; see below |
| `on` | any exception but a refusal of the circuit breaker or the bulkhead | which outcomes to retry |
| `backoff` | `exponential(0.1).cap(5) + jitter(0.1)` | pause before the next attempt |
| `name` | `'retry'` | name in events and metrics |
| `events`, `on_retry`, `on_giveup` | — | see [Events](#events) |

When retrying is over, the caller gets the outcome of the last attempt: its exception is raised,
its result is returned.

## When to stop

`attempts=n` is a shortcut for `stop=stop.attempts(n)`. Pass `stop` to stop by time, or combine
conditions with `|` (whichever comes first) and `&` (both):

```python
from varistor.strategies import stop

aio.Retry(stop=stop.attempts(5) | stop.elapsed(10))
```

`stop.elapsed(seconds)` counts from the start of the first attempt. With a deadline from
`total_attempts_timeout`, Retry also stops when the next pause would not end before it.

## Backoff

| Strategy | Pause before attempt `n + 1` |
|---|---|
| `backoff.constant(d)` | `d` |
| `backoff.exponential(base, factor=2)` | `base * factor ** (n - 1)` |
| `backoff.jitter(d)` | random, from `0` to `d` |

Strategies combine:

```python
backoff.exponential(0.1).cap(5)  # no pause longer than 5 seconds
backoff.exponential(0.1) + backoff.jitter(0.1)  # add a random part
backoff.constant(0).take(1).then(backoff.exponential(0.5))  # first retry at once
```

If the exception has a numeric `retry_after` attribute, e.g. `VaristorRateLimitedError` or your
own one built from a `Retry-After` header, the pause is at least that long.

## Failures that are not exceptions

Some clients report a failure as a value. Retry it with `on_result`; when retrying is over, the
caller gets the last value:

```python
from varistor.strategies import on, on_result

aio.Retry(on=on(httpx.TransportError) | on_result(lambda r: r.status_code >= 500))
```

## Do not retry

Raise `varistor.errors.Permanent(exc)` from the function: Retry gives up at once, and the caller
gets `exc`.

```python
from varistor.errors import Permanent

if response.status_code == 400:
    raise Permanent(ValueError(response.text))
```

## Events

| Event | When | Fields |
|---|---|---|
| `RetryAttempted` | an attempt failed and another one follows | `attempt`, `delay`, `outcome` |
| `RetryExhausted` | the last attempt failed | `attempts`, `outcome` |

Subscribe to them in the pipeline's `Events`, pass `events=` to the policy, or pass a callback:
`on_retry=` for `RetryAttempted`, `on_giveup=` for `RetryExhausted`.
