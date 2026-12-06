# Timeout

!!! warning "Modes"
    async only: `aio.Timeout`. A sync function cannot be interrupted safely.

Limits how long a call may take.

The pipeline has two slots for timeouts; pass seconds or a `Timeout`:

```python
from varistor import aio

pipeline = aio.Pipeline(
    retry=aio.Retry(attempts=3),
    attempt_timeout=2,  # each attempt
    total_attempts_timeout=5,  # all attempts and pauses together
)
```

| Slot | Limits |
|---|---|
| `attempt_timeout` | one attempt; the next attempt gets the full time again |
| `total_attempts_timeout` | all attempts with the pauses between them |

When the time is up, the call fails with `VaristorTimeoutError`, a subclass of `TimeoutError`.
Retry's default `on` retries it. With `total_attempts_timeout`, Retry does not start a pause that
would end after the deadline, and a rate limiter does not wait past it.

## Parameters

```python
aio.Timeout(2, strategy='abandon', name='llm')
```

| Parameter | Default | Meaning |
|---|---|---|
| `seconds` | required | time limit |
| `strategy` | `'cancel'` | `'cancel'`: cancel the call and wait for it to finish; `'abandon'`: raise at once and leave the call running in the background |
| `name` | `'timeout'` | the `policy` of its events |
| `events`, `on_timeout` | — | see [Events](#events) |

Use `'abandon'` only for calls that react to cancellation slowly or not at all: the abandoned call still
holds its resources until it ends.

## Events

| Event | When | Fields |
|---|---|---|
| `TimeoutExceeded` | the time was up | `seconds` |
