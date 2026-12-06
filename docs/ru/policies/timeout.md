# Timeout

!!! warning "Режимы"
    только async: `aio.Timeout`. Синхронную функцию нельзя безопасно прервать.

Ограничивает, сколько может длиться вызов.

У pipeline два слота для таймаутов; передайте секунды или `Timeout`:

```python
from varistor import aio

pipeline = aio.Pipeline(
    retry=aio.Retry(attempts=3),
    attempt_timeout=2,  # каждая попытка
    total_attempts_timeout=5,  # все попытки и паузы вместе
)
```

| Слот | Ограничивает |
|---|---|
| `attempt_timeout` | одну попытку; следующая снова получает всё время |
| `total_attempts_timeout` | все попытки вместе с паузами между ними |

Когда время вышло, вызов завершается с `VaristorTimeoutError` — наследником `TimeoutError`. Retry с настройками по умолчанию его повторяет. С `total_attempts_timeout` Retry не начинает паузу, которая
закончится после дедлайна, а rate limiter не ждёт дольше него.

## Параметры

```python
aio.Timeout(2, strategy='abandon', name='llm')
```

| Параметр | По умолчанию | Значение |
|---|---|---|
| `seconds` | обязателен | ограничение по времени |
| `strategy` | `'cancel'` | `'cancel'`: отменить вызов и дождаться его завершения; `'abandon'`: сразу бросить ошибку, а вызов оставить работать в фоне |
| `name` | `'timeout'` | `policy` в событиях |
| `events`, `on_timeout` | — | см. [События](#events) |

`'abandon'` нужен только для вызовов, которые долго или вовсе не реагируют на отмену: брошенный вызов
держит свои ресурсы, пока не закончится.

## События { #events }

| Событие | Когда | Поля |
|---|---|---|
| `TimeoutExceeded` | время вышло | `seconds` |
