# Fallback

!!! info "Modes"
    sync and async: `sync.Fallback` and `aio.Fallback`, with the same parameters.

Returns a value instead of a failure: an empty list, a default, a stale copy. It is the outermost
slot of the pipeline, so it sees a failure only after retries and the other policies gave up.

```python
from varistor import aio

pipeline = aio.Pipeline(
    retry=aio.Retry(attempts=3),
    fallback=aio.Fallback(value=[]),
)
```

| Parameter | Default | Meaning |
|---|---|---|
| `value` | — | value to return |
| `factory` | — | function that makes the value; pass either `value` or `factory` |
| `on` | `Exception` | which outcomes to replace |
| `name` | `'fallback'` | the `policy` of its events |
| `events`, `on_fallback` | — | see [Events](#events) |

## Factory

`factory(ctx, outcome)` gets the context of the call and the outcome it replaces, e.g. to read a
copy from elsewhere or to choose the value by the error. In `varistor.aio` it is an `async def`
function, in `varistor.sync` a plain one.

```python
from varistor.errors import VaristorCircuitOpenError
from varistor.outcome import Outcome


async def cached_rates(ctx: aio.Context, outcome: Outcome[dict]) -> dict:
    if isinstance(outcome.exception, VaristorCircuitOpenError):
        log.warning('rates service is down, serving stale rates')
    return await stale_rates.get()


fallback = aio.Fallback(factory=cached_rates)
```

If the factory fails, its exception goes to the caller, with the replaced one as `__cause__`.

## Which outcomes

`on` takes the same classifiers as other policies, so a fallback can also replace a result:

```python
from varistor.strategies import on, on_result

aio.Fallback(value=None, on=on(httpx.HTTPError) | on_result(lambda r: r.status_code == 404))
```

`Permanent` is replaced as well when its exception matches `on`: it stops retries, not the
fallback.

## Events

| Event | When | Fields |
|---|---|---|
| `FallbackUsed` | an outcome was replaced | `outcome` |
