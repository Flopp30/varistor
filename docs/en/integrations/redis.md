# Redis

!!! info "Modes"
    sync and async: `varistor.integrations.redis.sync.RedisStorage` on `redis.Redis` and
    `varistor.integrations.redis.aio.RedisStorage` on `redis.asyncio.Redis`.

By default, circuits, rate limits and cached results live in the memory of one process. With several processes or hosts that is often not enough: each process opens its circuit on its
own, four processes let through four times the limit, and a result cached by one process is
fetched again by the others.

A Redis storage shares the state among all processes that use the same Redis and prefix.

```bash
pip install 'varistor[redis]'   # redis-py 6 or later
```

```python
import redis.asyncio

from varistor import aio
from varistor.integrations.redis import aio as redis_storage
from varistor.strategies import rate

storage = redis_storage.RedisStorage(redis.asyncio.Redis(), prefix='billing')

breaker = aio.CircuitBreaker('payments', storage=storage)
limiter = aio.RateLimiter(rate.token_bucket(100, per=1), storage=storage)
cache = aio.Cache(ttl=300, storage=storage)
```

One storage serves every policy. Make it once per application and share it.

## Connecting

| Way | Client |
|---|---|
| `RedisStorage(client, ...)` | yours: `close()` leaves it open |
| `RedisStorage.from_url('redis://...', ...)` | made by the storage and closed by `close()` |
| `RedisStorage.from_sentinel(sentinel, 'mymaster', ...)` | the master in Sentinel, following failovers; closed by `close()` |

The storage is also a context manager that calls `close()`: `async with` in `aio`, `with` in
`sync`. Redis Cluster is not supported.

| Parameter | Default | Meaning |
|---|---|---|
| `prefix` | `'varistor'` | start of every key; separate applications or environments by it |
| `timeout` | `0.2` | seconds each storage operation may take; `None` waits without limit |
| `cache` | `CacheOptions()` | options of the cache |
| `circuit` | `CircuitOptions()` | options of circuit breakers |

The timeout is short on purpose: a hung Redis must not hang the calls it protects.

## Keys

| Policy | Keys |
|---|---|
| Circuit breaker | `{prefix}:cb:{name}` |
| Rate limiter | `{{prefix}:rl:{name}}` or `{{prefix}:rl:{name}:{key}}`; the braces are a hash tag |
| Cache | `{prefix}:cache:{operation}:{key}`, `{prefix}:cache:{key}` for a key function, and `{prefix}:cache-generation` |

The storage never scans keys. Keys expire by themselves: results with their `ttl`, circuits and
limits when they are not used. An isolated circuit stays until `reset()`. A circuit nobody calls
expires after twice its `recovery_time` or `probe_timeout`, whichever is longer, and at least the
longest window of `trip`; an expired circuit is closed.

## Circuit breaker

The circuit is shared, the counting is local. Each process counts outcomes in its memory and
writes to Redis only when it changes the state, so a healthy circuit costs little: a process reads
a closed or open circuit from Redis at most once per `sync_interval`.

```python
storage = redis_storage.RedisStorage(
    client,
    circuit=redis_storage.CircuitOptions(sync_interval=1.0, retry_interval=1.0),
)
```

| Option | Default | Meaning |
|---|---|---|
| `sync_interval` | `1.0` | seconds a process trusts the state of the circuit it read before reading it again; `None` reads it on every call. Probes always go to Redis |
| `retry_interval` | `1.0` | after Redis failed, seconds during which the breaker does not try it again |

So another process learns about an opened circuit within `sync_interval`, and reports the change
with `origin='remote'` in its [events](../guides/events.md). The time of the circuit is Redis time: clocks of
the hosts do not have to agree.

## Cache

Values are stored with `pickle` by default. Pass another serializer — any object with
`dumps(value) -> bytes` and `loads(data)` — e.g. to store JSON:

```python
import json


class JsonSerializer:
    def dumps(self, value: object) -> bytes:
        return json.dumps(value).encode()

    def loads(self, data: bytes) -> object:
        return json.loads(data)


storage = redis_storage.RedisStorage(
    client, cache=redis_storage.CacheOptions(serializer=JsonSerializer())
)
```

!!! warning "pickle"
    Whoever can write to the Redis can run code in every process that reads the cache with
    `pickle`. Use another serializer if the Redis is not trusted as much as the application.

`cache.clear()` does not delete keys: it makes every result of the prefix unreachable at once, and
they expire with their own `ttl`.

## When Redis fails

| Policy | Behaviour |
|---|---|
| Circuit breaker | by `when_storage_down`: counts in memory (`'local'`, the default), lets every call through (`'allow'`) or rejects every call (`'reject'`); emits `CircuitStorageFailed` and `CircuitStorageRecovered`, then the state of the circuit in Redis if it differs |
| Cache | the call goes on: a read is a miss, a write is skipped, `CacheStorageFailed` is emitted; `invalidate` and `clear` raise |
| Rate limiter | by `when_storage_down`, as the circuit breaker; emits `RateLimiterStorageFailed` and `RateLimiterStorageRecovered` |
