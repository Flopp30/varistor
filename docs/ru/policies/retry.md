# Retry

!!! info "Режимы"
    sync и async: `sync.Retry` и `aio.Retry` с одинаковыми параметрами.

Повторяет вызов, если попытка завершилась исходом, подходящим под `on`, и делает паузы между
попытками.

```python
from varistor import aio
from varistor.strategies import backoff, on

retry = aio.Retry(
    attempts=4,
    on=on(ConnectionError, TimeoutError),
    backoff=backoff.exponential(0.2).cap(5) + backoff.jitter(0.1),
)
pipeline = aio.Pipeline(retry=retry)
```

| Параметр | По умолчанию | Значение |
|---|---|---|
| `attempts` | `3` | всего попыток, включая первую; `1` — без повторов |
| `stop` | — | когда остановиться, вместо `attempts`; см. ниже |
| `on` | любое исключение, кроме отказа circuit breaker или bulkhead | какие исходы повторять |
| `backoff` | `exponential(0.1).cap(5) + jitter(0.1)` | пауза перед следующей попыткой |
| `name` | `'retry'` | имя в событиях и метриках |
| `events`, `on_retry`, `on_giveup` | — | см. [События](#events) |

Когда попытки закончились, вызывающий код получает исход последней: её исключение или её
результат.

## Когда остановиться

`attempts=n` — сокращение для `stop=stop.attempts(n)`. Передайте `stop`, чтобы остановиться по
времени, или объедините условия через `|` (что наступит раньше) и `&` (оба):

```python
from varistor.strategies import stop

aio.Retry(stop=stop.attempts(5) | stop.elapsed(10))
```

`stop.elapsed(seconds)` отсчитывается от начала первой попытки. Если задан `total_attempts_timeout`, Retry также
останавливается, когда следующая пауза не успеет закончиться до дедлайна.

## Паузы

| Стратегия | Пауза перед попыткой `n + 1` |
|---|---|
| `backoff.constant(d)` | `d` |
| `backoff.exponential(base, factor=2)` | `base * factor ** (n - 1)` |
| `backoff.jitter(d)` | случайная, от `0` до `d` |

Стратегии комбинируются:

```python
backoff.exponential(0.1).cap(5)  # пауза не больше 5 секунд
backoff.exponential(0.1) + backoff.jitter(0.1)  # добавить случайную часть
backoff.constant(0).take(1).then(backoff.exponential(0.5))  # первый повтор сразу
```

Если у исключения есть числовой атрибут `retry_after` — например, у `VaristorRateLimitedError`
или у вашего исключения, построенного по заголовку `Retry-After`, — пауза будет не короче него.

## Сбои без исключения

Некоторые клиенты сообщают о сбое значением. Чтобы повторять такие вызовы, используйте
`on_result`; когда попытки закончатся, вызывающий код получит последнее значение:

```python
from varistor.strategies import on, on_result

aio.Retry(on=on(httpx.TransportError) | on_result(lambda r: r.status_code >= 500))
```

## Не повторять

Бросьте из функции `varistor.errors.Permanent(exc)`: Retry сразу сдаётся, а вызывающий код
получает `exc`.

```python
from varistor.errors import Permanent

if response.status_code == 400:
    raise Permanent(ValueError(response.text))
```

## События { #events }

| Событие | Когда | Поля |
|---|---|---|
| `RetryAttempted` | попытка не удалась, будет следующая | `attempt`, `delay`, `outcome` |
| `RetryExhausted` | не удалась последняя попытка | `attempts`, `outcome` |

Подпишитесь на них в `Events` pipeline, передайте политике `events=` или колбэк: `on_retry=` для
`RetryAttempted`, `on_giveup=` для `RetryExhausted`.
