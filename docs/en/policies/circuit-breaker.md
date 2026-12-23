# Circuit breaker

!!! info "Modes"
    sync and async: `sync.CircuitBreaker` and `aio.CircuitBreaker`, with the same parameters.

Stops calling a resource that keeps failing, and probes it again after a pause. While the circuit
is open, calls fail at once with `VaristorCircuitOpenError` instead of waiting for a timeout from
a resource that is down.

```python
from varistor import aio
from varistor.strategies import trip

breaker = aio.CircuitBreaker('payments', trip=trip.failure_rate(0.5), recovery_time=30)
pipeline = aio.Pipeline(circuit_breaker=breaker)
```

A breaker holds the state of one resource: make one instance per resource and share it among the
pipelines that call it.

| Parameter | Default | Meaning |
|---|---|---|
| `name` | required | name of the resource: the key of its state, the `policy` of its events |
| `on` | any exception but `VaristorRateLimitedError` and `VaristorBulkheadFullError` | which outcomes are failures |
| `trip` | `trip.failure_rate(0.5)` | when to open the circuit |
| `recovery_time` | `30` | seconds the circuit stays open before probing |
| `half_open_calls` | `1` | probes that must succeed to close the circuit |
| `probe_timeout` | `60` | seconds after which an unfinished probe is taken for lost; see [Lost probes](#lost-probes) |
| `storage` | in memory | where the state lives; see [Shared state](#shared-state) |
| `when_storage_down` | `'local'` | what to do when the storage fails |
| `events`, `on_open`, `on_half_open`, `on_close`, `on_reject`, `on_storage_error` | — | see [Events](#events) |

An outcome matching `on` is a failure, a result that does not match is a success, and other
exceptions are not counted.

## States

```
closed ──trip fires──▶ open ──recovery_time──▶ half_open ──probes succeed──▶ closed
                        ▲                          │
                        └──────a probe fails───────┘
```

- **closed**: calls pass, outcomes are counted by the trip strategy.
- **open**: calls fail at once with `VaristorCircuitOpenError`; its `retry_after` says when
  probing starts.
- **half_open**: up to `half_open_calls` calls pass as probes, others are rejected. All probes
  succeed — the circuit closes; one fails — it opens again.

`breaker.state` returns the last state known to the instance and does not read the storage.

### Lost probes

A probe takes one of the `half_open_calls` places until it finishes, however long `recovery_time`
is. If its process dies or the call hangs, the place would stay taken forever, so `probe_timeout`
seconds after the last probe started, unfinished probes are taken for lost and another call may
probe. The circuit stays half-open meanwhile, and a late outcome of a lost probe still counts.

Set `probe_timeout` above the longest call, e.g. above its timeout: with a smaller value extra
probes reach the resource while the first one runs. With a larger one, calls are rejected longer
after a process died during a probe.

```python
breaker = aio.CircuitBreaker('llm', recovery_time=30, probe_timeout=330)  # calls take up to 300 s
```

## When to open

| Strategy | Opens when |
|---|---|
| `trip.consecutive(n)` | `n` failures in a row |
| `trip.failure_rate(rate, window=60, min_calls=20)` | at least `rate` of the calls of the last `window` seconds failed |
| `trip.slow_calls(threshold, rate=..., window=60, min_calls=20)` | at least `rate` of the calls of the last `window` seconds took `threshold` seconds or more |

Rate strategies wait for `min_calls` calls in the window, so a single failure after a quiet
period does not open the circuit. Combine strategies with `|` (either one) and `&` (both):

```python
trip.failure_rate(0.5) | trip.slow_calls(2.0, rate=0.8)
```

## Manual control

```python
await breaker.isolate()  # open until reset(), e.g. for maintenance of the resource
await breaker.reset()  # close and forget the counted outcomes
```

In `varistor.sync` both methods are plain calls.

## Shared state

By default the state lives in the process. With several processes or hosts, each one learns about
a failing resource on its own. Pass a Redis storage to share the state:

```python
from varistor.integrations.redis import aio as redis_storage

storage = redis_storage.RedisStorage(redis.asyncio.Redis(), prefix='billing')
breaker = aio.CircuitBreaker('payments', storage=storage)
```

See [Redis](../integrations/redis.md) for the options of the storage.

If the storage fails, `when_storage_down` decides:

| Value | Behaviour |
|---|---|
| `'local'` | count in memory of this process until the storage answers again |
| `'allow'` | let every call through |
| `'reject'` | reject every call |

On the first call the storage answers, the breaker takes the state of the storage. If it differs
from the last reported one, e.g. the circuit opened in memory and is closed in Redis, the breaker
emits the event of the new state with `reason='storage_recovered'` after `CircuitStorageRecovered`.

## Events

| Event | When | Fields |
|---|---|---|
| `CircuitOpened` | the circuit opened | `reason`, `origin` |
| `CircuitHalfOpened` | probing started | `reason`, `origin` |
| `CircuitClosed` | the circuit closed | `reason`, `origin` |
| `CallRejected` | a call was rejected | `reason='circuit_open'` |
| `CircuitStorageFailed` | the storage failed | `outcome` |
| `CircuitStorageRecovered` | the storage answers again | — |

`reason` says why the state changed: `tripped`, `recovery_time_passed`, `probes_succeeded`,
`probe_failed`, `isolated`, `reset`, `expired` (the shared state expired), or `storage_recovered`
(the state of the storage after an outage). `origin` is `local` when this process changed the
state, and `remote` when it learned the change from the shared storage.

`CircuitStorageFailed` and `CircuitStorageRecovered` come once per outage from each breaker: ten
breakers on one storage report ten failures, each with its own `policy`.
