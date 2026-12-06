# Cache

!!! info "Modes"
    sync and async: `sync.Cache` and `aio.Cache`, with the same parameters.

Returns a stored result instead of calling the function again, for `ttl` seconds.

```python
from varistor import aio

cache = aio.Cache(ttl=300)
pipeline = aio.Pipeline(cache=cache, retry=aio.Retry())


@pipeline
async def exchange_rate(currency: str) -> float: ...
```

| Parameter | Default | Meaning |
|---|---|---|
| `ttl` | `60` | seconds a result is kept; `None` keeps it until it is pushed out |
| `key` | automatic | how to build the key; see [Keys](#keys) |
| `key_serializer` | — | turns argument values of other types into ones the automatic key takes |
| `storage` | `MemoryStorage()` | where results live |
| `operation` | name of the call | replaces the operation in the key, so several functions share results |
| `cache_if` | — | store a result only if `cache_if(result)` is true |
| `name` | `'cache'` | the `policy` of its events |
| `events`, `on_hit`, `on_miss`, `on_storage_error` | — | see [Events](#events) |

Only results are stored, never exceptions. The cache is outside Retry in the pipeline: on a hit the function is not called at all, and a result is stored once, after all
retries.

## Keys

| `key` | Key | Example |
|---|---|---|
| not set | the operation and every argument by name | `exchange_rate('EUR')` |
| a template | the operation and the template filled from the arguments | `key='{user.id}:{currency}'` |
| a function of the context | what the function returns; the operation is not added | `key=lambda ctx: ctx.call.arguments['url']` |

The automatic key takes `str`, `int`, `float`, `bool`, `None`, `bytes`, enums, `UUID`, `date`,
`datetime`, named tuples and dataclasses of them, and lists, tuples, sets and dicts of them.
For other types it raises `TypeError` with a hint: pass `key=`, or a `key_serializer` that turns such a value into a supported one.

A template is checked when the function is decorated: a name that is not a parameter raises
`ValueError`.

## Removing results

```python
await cache.invalidate(exchange_rate, 'EUR')  # the result of exchange_rate('EUR')
await cache.clear()  # every result in the storage
```

`invalidate` takes the function and the arguments of the call, and builds the key the same way.
If the call went through a named pipeline, remove it through the same pipeline, so the key has
the same name:

```python
rates = pipeline.named('rates.exchange')
await rates.call(fetch_rate, 'EUR')
await rates.invalidate(fetch_rate, 'EUR')
```

`clear()` removes the results of every cache that shares the storage. To clear them separately,
give them separate storages.

In `varistor.sync` these methods are plain calls.

## Storage

`MemoryStorage(maxsize=1024)` keeps results in the memory of the process. Beyond `maxsize` entries,
the least recently used ones are dropped; `maxsize=None` removes the limit. Several caches may share one storage and its
`maxsize`.

To share results across processes, pass a Redis storage:

```python
from varistor.integrations.redis import aio as redis_storage

storage = redis_storage.RedisStorage(redis.asyncio.Redis(), prefix='billing')
cache = aio.Cache(ttl=300, storage=storage)
```

See [Redis](../integrations/redis.md) for the options of the storage.

A failing storage never fails the call: a read counts as a miss, a write is skipped, and both
emit `CacheStorageFailed`. `invalidate` and `clear` do raise: an explicit removal must not leave
stale results silently.

## Events

| Event | When | Fields |
|---|---|---|
| `CacheHit` | a stored result was returned | `key` |
| `CacheMiss` | no stored result, the function is called | `key` |
| `CacheStorageFailed` | the storage failed | `key`, `action` (`'get'` or `'set'`), `outcome` |
