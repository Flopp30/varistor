# Fallback

!!! info "Режимы"
    sync и async: `sync.Fallback` и `aio.Fallback` с одинаковыми параметрами.

Возвращает значение вместо сбоя: пустой список, значение по умолчанию, устаревшую копию. Это
самый внешний слот pipeline, поэтому сбой доходит до него, только когда повторы и остальные политики уже
не помогли.

```python
from varistor import aio

pipeline = aio.Pipeline(
    retry=aio.Retry(attempts=3),
    fallback=aio.Fallback(value=[]),
)
```

| Параметр | По умолчанию | Значение |
|---|---|---|
| `value` | — | значение, которое вернуть |
| `factory` | — | функция, которая создаёт значение; передайте либо `value`, либо `factory` |
| `on` | `Exception` | какие исходы заменять |
| `name` | `'fallback'` | `policy` в событиях |
| `events`, `on_fallback` | — | см. [События](#events) |

## Factory

`factory(ctx, outcome)` получает контекст вызова и исход, который заменяет, — например, чтобы
прочитать копию из другого места или выбрать значение по ошибке. В `varistor.aio` это функция
`async def`, в `varistor.sync` — обычная.

```python
from varistor.errors import VaristorCircuitOpenError
from varistor.outcome import Outcome


async def cached_rates(ctx: aio.Context, outcome: Outcome[dict]) -> dict:
    if isinstance(outcome.exception, VaristorCircuitOpenError):
        log.warning('rates service is down, serving stale rates')
    return await stale_rates.get()


fallback = aio.Fallback(factory=cached_rates)
```

Если factory сама падает, вызывающий код получает её исключение, а исходное — в его `__cause__`.

## Какие исходы

`on` принимает те же классификаторы, что и другие политики, поэтому fallback может заменить и
результат:

```python
from varistor.strategies import on, on_result

aio.Fallback(value=None, on=on(httpx.HTTPError) | on_result(lambda r: r.status_code == 404))
```

`Permanent` тоже заменяется, если его исключение подходит под `on`: он отменяет повторы, но не
fallback.

## События { #events }

| Событие | Когда | Поля |
|---|---|---|
| `FallbackUsed` | исход заменён | `outcome` |
