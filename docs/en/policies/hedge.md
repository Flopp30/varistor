# Hedge

!!! warning "Modes"
    async only: `aio.Hedge`. Running a call several times at once needs tasks.

Starts one more call when the first one has not answered in time, and takes the first answer. It
cuts the tail latency of a resource where some calls are slow for no reason, e.g. an LLM
provider or a replicated read.

```python
from varistor import aio

hedge = aio.Hedge(0.5, max_extra=2)
pipeline = aio.Pipeline(hedge=hedge)
```

| Parameter | Default | Meaning |
|---|---|---|
| `delay` | required | seconds to wait for the running calls before starting another one |
| `max_extra` | `1` | extra calls at most |
| `on` | `Exception` | outcomes that lose: the next call starts at once, without waiting for `delay` |
| `name` | `'hedge'` | the `policy` of its events |
| `events`, `on_hedge` | — | see [Events](#events) |

The first outcome that does not match `on` wins: the caller gets it, and the other calls are
cancelled. When every call loses, the caller gets the last outcome. `Permanent` always wins.

!!! warning "Idempotent operations only"
    The same call may run several times at once. Hedge reads and other operations that can be
    repeated safely, not payments or writes without an idempotency key.

In the pipeline, Hedge sits inside Retry and the circuit breaker: an attempt of Retry is the whole
race, and the breaker counts its outcome once. Each call of the race gets its own
`attempt_timeout`.

## Events

| Event | When | Fields |
|---|---|---|
| `HedgeStarted` | an extra call started | `branch`: number of the extra call, from `1` |
