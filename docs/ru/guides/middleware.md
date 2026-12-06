# Middleware

!!! info "Режимы"
    sync и async: `sync.Middleware` и `aio.Middleware`. У async-версии есть ещё точки для слотов,
    которых нет в sync.

Middleware оборачивает точки pipeline: весь вызов, каждую попытку, саму функцию или шаг политики.
Подходит для span'ов, логов и метрик, а также чтобы менять вызов на ходу.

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

Унаследуйтесь от `Middleware` и переопределите нужные точки. Каждый метод получает контекст и
следующий шаг, `(ctx, call_next)`, и возвращает результат вызова. Методы, которые вы не
переопределили, ничего не стоят: pipeline их пропускает.

## Точки

| Точка | Оборачивает | Выполняется |
|---|---|---|
| `operation` | всё | один раз на вызов |
| `attempt` | одну попытку, сразу внутри Retry | на каждую попытку; без Retry — один раз |
| `call` | саму функцию | на каждую попытку и каждую ветку hedge |
| `fallback`, `cache`, `retry`, `circuit_breaker`, `rate_limiter`, `bulkhead` | шаг этой политики | только если слот заполнен |
| `total_attempts_timeout`, `hedge`, `attempt_timeout` | шаг этой политики | только в `aio` и только если слот заполнен |

Если в одной точке несколько middleware, первый в `middleware=[...]` — самый внешний.

## Контекст

`ctx` — состояние одного вызова. Он изменяемый: middleware меняет поля напрямую.

| Поле | Значение |
|---|---|
| `operation` | имя вызова: `module.qualname` функции или имя из `named()` |
| `attempt` | номер текущей попытки, с `1` |
| `call` | вызов функции: `fn`, `args`, `kwargs` и `arguments` по именам параметров |
| `items` | словарь для данных, общих для нескольких middleware |
| `events` | `Events` pipeline |
| `backend` | часы и ожидание, которые использует pipeline |
| `deadline` | только в `aio`: дедлайн от `total_attempts_timeout`, по `backend.now()` |

Например, middleware может добавлять заголовок к каждой попытке:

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

## Middleware или события

Middleware выполняется вокруг вызова и может его изменить; [события](events.md) сообщают о
решениях политик, когда те уже приняты, и изменить их не могут. Для span'ов и длительностей нужен
middleware, для счётчиков повторов и отказов — события. Интеграции с
[Sentry](../integrations/sentry.md) и [Prometheus](../integrations/prometheus.md) используют и
то, и другое.
