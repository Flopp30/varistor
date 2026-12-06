# Rate limiter

!!! info "Modes"
    sync and async: `sync.RateLimiter` and `aio.RateLimiter`, with the same parameters.

Runs calls no more often than a given rate, e.g. to stay within the quota of an API.

```python
from varistor import aio
from varistor.strategies import rate

limiter = aio.RateLimiter(rate.token_bucket(10, per=1), max_wait=2)
pipeline = aio.Pipeline(rate_limiter=limiter)
```

| Parameter | Default | Meaning |
|---|---|---|
| `rate` | required | how often calls may run |
| `max_wait` | `0` | longest wait for a permit, in seconds; `0` fails at once |
| `key` | — | splits the limit: one limit per value of `key(ctx)` |
| `storage` | in memory | where the state lives |
| `when_storage_down` | `'local'` | what to do when the storage fails; see [Shared state](#shared-state) |
| `name` | `'rate_limiter'` | name of the limit: the key of its state, the `policy` of its events |
| `events`, `on_reject`, `on_wait`, `on_storage_error` | — | see [Events](#events) |

A call that would wait longer than `max_wait`, or past the deadline of the pipeline's
`total_attempts_timeout`, fails at once with `VaristorRateLimitedError`; its `retry_after` says
when a permit comes. For a shorter wait the permit is reserved at once and the call sleeps until its turn,
so waiting calls do not race each other.

## Rates

| Rate | Allows |
|---|---|
| `rate.token_bucket(n, per=s, burst=n)` | `n` calls per `s` seconds on average, up to `burst` at once after a quiet period |
| `rate.sliding_window(n, per=s)` | at most `n` calls in any `s` seconds |

A token bucket smooths the load and lets short bursts through; a sliding window gives a hard
upper bound, as most API quotas are stated.

## A limit per key

`key` gives each value its own limit, e.g. per user or per tenant:

```python
limiter = aio.RateLimiter(
    rate.sliding_window(100, per=60),
    key=lambda ctx: ctx.call.arguments['tenant_id'],
)
```

The state of each value is stored as `'{name}:{key}'`.

## Shared state

The state lives in the process by default, so with four processes the total rate is four times
higher. Pass a Redis storage to share one limit:

```python
from varistor.integrations.redis import aio as redis_storage

storage = redis_storage.RedisStorage(redis.asyncio.Redis(), prefix='billing')
limiter = aio.RateLimiter(rate.token_bucket(10, per=1), storage=storage)
```

See [Redis](../integrations/redis.md) for the options of the storage.

If the storage fails, `when_storage_down` decides:

| Value | Behaviour |
|---|---|
| `'local'` | limit in memory of this process until the storage answers again |
| `'allow'` | let every call through |
| `'reject'` | reject every call with `VaristorRateLimitedError` |

With `'local'` each process has the full rate of its own during the outage, so the total rate is
higher than the shared one for that time.

## Retry after a rejection

Retry's default `on` retries `VaristorRateLimitedError`, and pauses at least its `retry_after`.
With your own `on`, include the error, or rejections of the limiter are not retried:

```python
from varistor.errors import VaristorRateLimitedError

aio.Retry(on=(ConnectionError, VaristorRateLimitedError))
```

## Events

| Event | When | Fields |
|---|---|---|
| `RateLimitWaited` | a call waited for a permit | `key`, `delay` |
| `CallRejected` | a call got no permit within `max_wait` | `reason='rate_limited'` |
| `RateLimiterStorageFailed` | the storage failed | `outcome` |
| `RateLimiterStorageRecovered` | the storage answers again | — |
