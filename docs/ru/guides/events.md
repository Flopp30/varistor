# События

!!! info "Режимы"
    sync и async: события и `Events` из `varistor.events` одинаковые в обоих режимах.

Политики сообщают о своих решениях событиями: повтор, открытый circuit, отклонённый вызов,
попадание в кеш. Их используют для логов, метрик и алертов.

```python
from varistor import aio
from varistor.events import CircuitOpened, Events, RetryAttempted

events = Events()


@events.on(RetryAttempted)
def log_retry(event: RetryAttempted) -> None:
    log.warning(
        '%s: attempt %d failed, retry in %.1fs', event.operation, event.attempt, event.delay
    )


events.subscribe(CircuitOpened, page_on_call, policy='payments')

pipeline = aio.Pipeline(retry=aio.Retry(), circuit_breaker=breaker, events=events)
```

## Подписка

| Метод | Что делает |
|---|---|
| `events.subscribe(EventType, listener, policy=None)` | вызывает `listener(event)` для каждого события `EventType` или его наследников |
| `@events.on(EventType, policy=None)` | то же, в виде декоратора |

- `Event` подписывает на все события; `CircuitEvent` — на все три перехода circuit.
- `policy=` оставляет только события политики с этим именем, например одного circuit breaker.
- Повторная подписка того же слушателя на тот же тип и политику ничего не делает, поэтому код,
  который выполняется несколько раз, не удваивает события.

Слушатели синхронные и вызываются в порядке подписки. Упавший слушатель не роняет вызов: его
исключение пишется в логгер `varistor`.

## Куда уходят события

Политика отправляет события в свой `events=`, если он задан, иначе — в `events=` pipeline. Колбэк
политики, например `on_retry=`, в любом случае вызывается первым.

Некоторые события происходят вне вызова: `breaker.isolate()` и `breaker.reset()` сообщают о
переходе только в собственный `events=` breaker'а и его колбэки. Если следите за состоянием
breaker'а, передайте ему `events=`.

Если никто не слушает, это ничего не стоит: политика не создаёт события, на которые никто не
подписан.

## Поля событий

У каждого события есть:

| Поле | Значение |
|---|---|
| `policy` | имя политики, принявшей решение |
| `operation` | имя вызова; пустое вне вызова |
| `time` | когда, по часам бэкенда pipeline; вне вызова — `time.monotonic()` |

| Событие | Политика | Поля |
|---|---|---|
| `RetryAttempted` | Retry | `attempt`, `delay`, `outcome` |
| `RetryExhausted` | Retry | `attempts`, `outcome` |
| `CircuitOpened`, `CircuitHalfOpened`, `CircuitClosed` | Circuit breaker | `reason`, `origin` |
| `CircuitStorageFailed` | Circuit breaker | `outcome` |
| `CircuitStorageRecovered` | Circuit breaker | — |
| `CallRejected` | Circuit breaker, Rate limiter, Bulkhead | `reason`: `'circuit_open'`, `'rate_limited'` или `'bulkhead_full'` |
| `RateLimitWaited` | Rate limiter | `key`, `delay` |
| `RateLimiterStorageFailed` | Rate limiter | `outcome` |
| `RateLimiterStorageRecovered` | Rate limiter | — |
| `CacheHit`, `CacheMiss` | Cache | `key` |
| `CacheStorageFailed` | Cache | `key`, `action`, `outcome` |
| `FallbackUsed` | Fallback | `outcome` |
| `TimeoutExceeded` | Timeout | `seconds` |
| `HedgeStarted` | Hedge | `branch` |

`outcome` — исход, по которому принято решение: `outcome.exception` или `outcome.result`.
События — неизменяемые dataclass и не хранят ссылку на контекст вызова.
