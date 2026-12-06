# Начало работы

varistor оборачивает вызовы ненадёжных ресурсов — HTTP API, баз данных, LLM-провайдеров — в
политики устойчивости: повторы, circuit breaker, таймауты, ограничение частоты, bulkhead,
hedging, кеш и запасные значения. Политики собираются в один pipeline с одинаковым API для
синхронного и асинхронного кода.

## Установка

```bash
pip install varistor
```

Интеграции ставятся как дополнения:

| Дополнение | Что даёт |
|---|---|
| `varistor[redis]` | общие для процессов circuit breaker, лимиты и кеш |
| `varistor[sentry]` | span'ы и breadcrumbs в Sentry |
| `varistor[prometheus]` | метрики Prometheus |

## Sync и async

Всё, что зависит от того, как выполняется код, лежит в двух пакетах под одинаковыми именами:
`varistor.sync` и `varistor.aio`. Выбирайте пакет по оборачиваемой функции:
`def` — `sync`, `async def` — `aio`.

=== "async"

    ```python
    from varistor import aio

    pipeline = aio.Pipeline(retry=aio.Retry(attempts=3), attempt_timeout=2)


    @pipeline
    async def fetch(order_id: int) -> dict: ...
    ```

=== "sync"

    ```python
    from varistor import sync

    pipeline = sync.Pipeline(retry=sync.Retry(attempts=3))


    @pipeline
    def fetch(order_id: int) -> dict: ...
    ```

Общее для обоих режимов лежит отдельно: стратегии и классификаторы — в `varistor.strategies`,
ошибки — в `varistor.errors`, события — в `varistor.events`.

## Pipeline

Pipeline хранит политики. У каждой свой слот, все слоты необязательны, а порядок всегда один и
тот же, в каком бы порядке вы их ни передали:

```
fallback → cache → total_attempts_timeout → retry → circuit_breaker → hedge
         → rate_limiter → bulkhead → attempt_timeout → ваша функция
```

Поэтому fallback видит сбой только после всех повторов, retry видит отказы circuit breaker,
а у каждой попытки свой таймаут.

Pipeline неизменяемый, поэтому один pipeline можно применять ко многим функциям — декоратором или
для разового вызова.

```python
@pipeline
async def fetch(order_id: int) -> dict: ...


order = await pipeline.call(client.get_order, order_id)
```

Одна политика тоже работает как декоратор, без pipeline:

```python
@aio.Retry(attempts=3)
async def fetch(order_id: int) -> dict: ...
```

## Политики

| Политика | Что делает | `sync` | `aio` |
|---|---|:---:|:---:|
| [Retry](policies/retry.md) | повторяет вызов при подходящих сбоях, с паузой | ✓ | ✓ |
| [Circuit breaker](policies/circuit-breaker.md) | на время перестаёт вызывать сбоящий ресурс | ✓ | ✓ |
| [Rate limiter](policies/rate-limiter.md) | ограничивает частоту вызовов | ✓ | ✓ |
| [Bulkhead](policies/bulkhead.md) | ограничивает число одновременных вызовов | ✓ | ✓ |
| [Cache](policies/cache.md) | возвращает сохранённый результат вместо вызова | ✓ | ✓ |
| [Fallback](policies/fallback.md) | возвращает значение вместо сбоя | ✓ | ✓ |
| [Timeout](policies/timeout.md) | ограничивает длительность вызова | — | ✓ |
| [Hedge](policies/hedge.md) | запускает дополнительный вызов, если первый медленный | — | ✓ |

Timeout и Hedge есть только в async: синхронный вызов нельзя безопасно прервать, а чтобы
выполнять его несколько раз одновременно, нужны задачи. У остальных политик параметры в обоих
режимах одинаковые.

## Какие сбои обрабатывает политика

Политики, которые реагируют на сбои, принимают `on=`: тип исключения, кортеж типов или
классификатор из `varistor.strategies`:

```python
from varistor.strategies import on, on_result

on(ConnectionError, TimeoutError)
on(OSError, exclude=PermissionError)
on(HTTPStatusError, when=lambda e: e.response.status_code in {429, 502, 503})
on_result(lambda response: response.status_code >= 500)
on(TransportError) | on_result(lambda response: response.status_code >= 500)
```

Чтобы вызов завершился сразу, без повторов, бросьте из функции `varistor.errors.Permanent(exc)`:
ни одна политика не станет его повторять, а вызывающий код получит само `exc`.

## Ошибки

Когда политика отказывает в вызове, она бросает наследника `varistor.errors.VaristorError`:

| Ошибка | Когда |
|---|---|
| `VaristorCircuitOpenError` | circuit открыт; `retry_after` — на сколько |
| `VaristorRateLimitedError` | разрешение не получено за `max_wait`; `retry_after` — когда появится |
| `VaristorBulkheadFullError` | заняты все слоты и очередь |
| `VaristorTimeoutError` | истёк таймаут |

Исключения вашей функции пробрасываются без изменений.
