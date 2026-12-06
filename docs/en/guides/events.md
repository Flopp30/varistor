# Events

!!! info "Modes"
    sync and async: events and `Events` in `varistor.events` are the same in both modes.

Policies report their decisions as events: a retry, an opened circuit, a rejected call, a cache
hit. Use them for logs, metrics and alerts.

```python
from varistor import aio
from varistor.events import CircuitOpened, Events, RetryAttempted

events = Events()


@events.on(RetryAttempted)
def log_retry(event: RetryAttempted) -> None:
    log.warning(
        '%s: attempt %d failed, retry in %.1fs', event.operation, event.attempt, event.delay
    )


events.subscribe(CircuitOpened, page_on_call, policy='payments')

pipeline = aio.Pipeline(retry=aio.Retry(), circuit_breaker=breaker, events=events)
```

## Subscribing

| Method | Does |
|---|---|
| `events.subscribe(EventType, listener, policy=None)` | calls `listener(event)` for every event of `EventType` or its subclasses |
| `@events.on(EventType, policy=None)` | the same, as a decorator |

- `Event` subscribes to all events; `CircuitEvent` to all three circuit transitions.
- `policy=` takes only the events of the policy with that name, e.g. one circuit breaker.
- Subscribing the same listener to the same type and policy again does nothing, so code that runs
  more than once does not double the events.

Listeners are synchronous and are called in the order they subscribed. A failing listener does not
fail the call: its exception is logged to the `varistor` logger.

## Where events go

A policy sends its events to its own `events=` if it has one, otherwise to the `events=` of the
pipeline. A policy's callback, e.g. `on_retry=`, is called first in either case.

Some events happen outside any call: `breaker.isolate()` and `breaker.reset()` report the
transition only to the breaker's own `events=` and callbacks. Give the breaker `events=` if you
watch its state.

Nobody listening means no cost: a policy does not build events nobody subscribed to.

## Event fields

Every event has:

| Field | Meaning |
|---|---|
| `policy` | name of the policy that made the decision |
| `operation` | name of the call; empty outside a call |
| `time` | when, by the clock of the pipeline's backend; `time.monotonic()` outside a call |

| Event | Policy | Fields |
|---|---|---|
| `RetryAttempted` | Retry | `attempt`, `delay`, `outcome` |
| `RetryExhausted` | Retry | `attempts`, `outcome` |
| `CircuitOpened`, `CircuitHalfOpened`, `CircuitClosed` | Circuit breaker | `reason`, `origin` |
| `CircuitStorageFailed` | Circuit breaker | `outcome` |
| `CircuitStorageRecovered` | Circuit breaker | — |
| `CallRejected` | Circuit breaker, Rate limiter, Bulkhead | `reason`: `'circuit_open'`, `'rate_limited'` or `'bulkhead_full'` |
| `RateLimitWaited` | Rate limiter | `key`, `delay` |
| `RateLimiterStorageFailed` | Rate limiter | `outcome` |
| `RateLimiterStorageRecovered` | Rate limiter | — |
| `CacheHit`, `CacheMiss` | Cache | `key` |
| `CacheStorageFailed` | Cache | `key`, `action`, `outcome` |
| `FallbackUsed` | Fallback | `outcome` |
| `TimeoutExceeded` | Timeout | `seconds` |
| `HedgeStarted` | Hedge | `branch` |

`outcome` is the outcome the decision was made on: `outcome.exception` or `outcome.result`.
Events are frozen dataclasses and do not hold the context of the call.
