# Bulkhead

!!! info "Modes"
    sync and async: `sync.Bulkhead` and `aio.Bulkhead`, with the same parameters.

Limits how many calls run at once, so a slow resource cannot take all connections, threads or
tasks of the application.

```python
from varistor import aio

bulkhead = aio.Bulkhead(10, max_queue=20, max_wait=1)
pipeline = aio.Pipeline(bulkhead=bulkhead)
```

| Parameter | Default | Meaning |
|---|---|---|
| `max_concurrent` | required | calls running at once |
| `max_queue` | `0` | calls waiting for a free slot; `0` rejects at once |
| `max_wait` | `None` | longest wait in the queue, in seconds; `None` waits without limit |
| `name` | `'bulkhead'` | the `policy` of its events |
| `events`, `on_reject` | — | see [Events](#events) |

A call that finds no free slot and no place in the queue, or waits longer than `max_wait`, fails
with `VaristorBulkheadFullError`. The queue is not first-in, first-out.

The limit is per instance and per process: share one instance among the pipelines that call the
same resource. `aio.Bulkhead` limits asyncio tasks, `sync.Bulkhead` limits threads.

Retry's default `on` does not retry `VaristorBulkheadFullError`: when the bulkhead is full, a retry
would only add load.

## Events

| Event | When | Fields |
|---|---|---|
| `CallRejected` | a call got no slot | `reason='bulkhead_full'` |
