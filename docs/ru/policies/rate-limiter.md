# Rate limiter

!!! info "Режимы"
    sync и async: `sync.RateLimiter` и `aio.RateLimiter` с одинаковыми параметрами.

Выполняет вызовы не чаще заданной частоты, например чтобы уложиться в квоту API.

```python
from varistor import aio
from varistor.strategies import rate

limiter = aio.RateLimiter(rate.token_bucket(10, per=1), max_wait=2)
pipeline = aio.Pipeline(rate_limiter=limiter)
```

| Параметр | По умолчанию | Значение |
|---|---|---|
| `rate` | обязателен | как часто можно вызывать |
| `max_wait` | `0` | сколько секунд можно ждать разрешения; `0` — отказ сразу |
| `key` | — | делит лимит: свой лимит на каждое значение `key(ctx)` |
| `storage` | в памяти | где хранится состояние |
| `when_storage_down` | `'local'` | что делать, если хранилище недоступно; см. [Общее состояние](#shared-state) |
| `name` | `'rate_limiter'` | имя лимита: ключ его состояния и `policy` в событиях |
| `events`, `on_reject`, `on_wait`, `on_storage_error` | — | см. [События](#events) |

Вызов, которому пришлось бы ждать дольше `max_wait` или дольше, чем осталось до дедлайна
`total_attempts_timeout`, сразу завершается с `VaristorRateLimitedError`; его `retry_after` —
когда появится разрешение. Если ждать нужно меньше, разрешение бронируется сразу, а вызов спит
до своей очереди, поэтому ждущие вызовы не конкурируют друг с другом.

## Частоты

| Частота | Разрешает |
|---|---|
| `rate.token_bucket(n, per=s, burst=n)` | в среднем `n` вызовов за `s` секунд, после затишья — до `burst` сразу |
| `rate.sliding_window(n, per=s)` | не больше `n` вызовов за любые `s` секунд |

Token bucket сглаживает нагрузку и пропускает короткие всплески; скользящее окно даёт жёсткую
верхнюю границу — так обычно и формулируют квоты API.

## Лимит на ключ

`key` даёт каждому значению свой лимит, например на пользователя или тенанта:

```python
limiter = aio.RateLimiter(
    rate.sliding_window(100, per=60),
    key=lambda ctx: ctx.call.arguments['tenant_id'],
)
```

Состояние каждого значения хранится как `'{name}:{key}'`.

## Общее состояние { #shared-state }

По умолчанию состояние хранится в процессе, поэтому при четырёх процессах общая частота в четыре
раза выше. Чтобы лимит был общим, передайте Redis-хранилище:

```python
from varistor.integrations.redis import aio as redis_storage

storage = redis_storage.RedisStorage(redis.asyncio.Redis(), prefix='billing')
limiter = aio.RateLimiter(rate.token_bucket(10, per=1), storage=storage)
```

Настройки хранилища — на странице [Redis](../integrations/redis.md).

Если хранилище недоступно, решает `when_storage_down`:

| Значение | Поведение |
|---|---|
| `'local'` | вести лимит в памяти процесса, пока хранилище снова не ответит |
| `'allow'` | пропускать все вызовы |
| `'reject'` | отклонять все вызовы с `VaristorRateLimitedError` |

С `'local'` на время сбоя у каждого процесса своя полная частота, поэтому общая частота в это
время выше заданной.

## Повтор после отказа

Retry с настройками по умолчанию повторяет `VaristorRateLimitedError` и ждёт не меньше его
`retry_after`. Если задаёте свой `on`, добавьте в него эту ошибку, иначе отказы лимитера повторяться не будут:

```python
from varistor.errors import VaristorRateLimitedError

aio.Retry(on=(ConnectionError, VaristorRateLimitedError))
```

## События { #events }

| Событие | Когда | Поля |
|---|---|---|
| `RateLimitWaited` | вызов ждал разрешения | `key`, `delay` |
| `CallRejected` | вызов не получил разрешения за `max_wait` | `reason='rate_limited'` |
| `RateLimiterStorageFailed` | хранилище недоступно | `outcome` |
| `RateLimiterStorageRecovered` | хранилище снова отвечает | — |
