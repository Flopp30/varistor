# Middleware

!!! info "Modes"
    sync and async: `sync.Middleware` and `aio.Middleware`. The async one has the points of the
    async-only slots as well.

Middleware wraps points of the pipeline: the whole call, each attempt, the function itself, or a
policy step. Use it for spans, logs, metrics, or to change the call on its way.

```python
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

from varistor import aio

log = logging.getLogger(__name__)


class SlowCalls(aio.Middleware):
    async def attempt(
        self,
        ctx: aio.Context,
        call_next: Callable[[aio.Context], Awaitable[Any]],
    ) -> Any:
        start = time.monotonic()
        try:
            return await call_next(ctx)
        finally:
            if (seconds := time.monotonic() - start) > 1:
                log.warning('%s attempt %d took %.1fs', ctx.operation, ctx.attempt, seconds)


pipeline = aio.Pipeline(retry=aio.Retry(), middleware=[SlowCalls()])
```

Subclass `Middleware` and override the points you need. Every method takes the context and the
next step, `(ctx, call_next)`, and returns what the call returns. Methods you do not override
cost nothing: the pipeline leaves them out.

## Points

| Point | Wraps | Runs |
|---|---|---|
| `operation` | everything | once per call |
| `attempt` | one attempt, right inside Retry | on every attempt; once without Retry |
| `call` | the function itself | on every attempt and every hedge branch |
| `fallback`, `cache`, `retry`, `circuit_breaker`, `rate_limiter`, `bulkhead` | the step of that policy | only when the slot is filled |
| `total_attempts_timeout`, `hedge`, `attempt_timeout` | the step of that policy | only in `aio`, only when the slot is filled |

With several middleware at one point, the first in `middleware=[...]` is the outermost.

## Context

`ctx` is the state of one call. It is mutable: middleware changes its fields directly.

| Field | Meaning |
|---|---|
| `operation` | name of the call: `module.qualname` of the function, or the one given by `named()` |
| `attempt` | number of the current attempt, from `1` |
| `call` | the function call: `fn`, `args`, `kwargs`, and `arguments` by parameter name |
| `items` | a dict for data shared between middleware |
| `events` | the `Events` of the pipeline |
| `backend` | time and sleeping of the pipeline |
| `deadline` | `aio` only: deadline set by `total_attempts_timeout`, by `backend.now()` |

For example, a middleware may add a header to every attempt:

```python
class RequestId(aio.Middleware):
    async def call(
        self,
        ctx: aio.Context,
        call_next: Callable[[aio.Context], Awaitable[Any]],
    ) -> Any:
        ctx.call.kwargs['headers'] = {
            **ctx.call.kwargs.get('headers', {}),
            'X-Request-Id': new_id(),
        }
        return await call_next(ctx)
```

## Middleware or events

Middleware runs around the call and may change it; [events](events.md) report decisions of
policies after they are made, without a way to change them. Spans and durations need middleware,
counters of retries and rejections need events. The [Sentry](../integrations/sentry.md) and
[Prometheus](../integrations/prometheus.md) integrations use both.
