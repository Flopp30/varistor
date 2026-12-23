# Redis

!!! info "Режимы"
    sync и async: `varistor.integrations.redis.sync.RedisStorage` на `redis.Redis` и
    `varistor.integrations.redis.aio.RedisStorage` на `redis.asyncio.Redis`.

По умолчанию circuit, лимиты и сохранённые результаты живут в памяти одного процесса. Если
процессов или хостов несколько, этого часто мало: каждый процесс открывает circuit сам по себе, четыре процесса пропускают
вчетверо больше вызовов, чем задано лимитом, а результат, закешированный одним процессом, другие
запрашивают заново.

Redis-хранилище делит состояние между всеми процессами с тем же Redis и префиксом.

```bash
pip install 'varistor[redis]'   # redis-py 6 и новее
```

```python
import redis.asyncio

from varistor import aio
from varistor.integrations.redis import aio as redis_storage
from varistor.strategies import rate

storage = redis_storage.RedisStorage(redis.asyncio.Redis(), prefix='billing')

breaker = aio.CircuitBreaker('payments', storage=storage)
limiter = aio.RateLimiter(rate.token_bucket(100, per=1), storage=storage)
cache = aio.Cache(ttl=300, storage=storage)
```

Одно хранилище обслуживает все политики. Создайте его один раз на приложение и используйте везде.

## Подключение

| Способ | Клиент |
|---|---|
| `RedisStorage(client, ...)` | ваш: `close()` его не закрывает |
| `RedisStorage.from_url('redis://...', ...)` | создаётся хранилищем и закрывается `close()` |
| `RedisStorage.from_sentinel(sentinel, 'mymaster', ...)` | мастер из Sentinel, с переключением при отказе; закрывается `close()` |

Хранилище — ещё и контекстный менеджер, который вызывает `close()`: `async with` в `aio`, `with` в
`sync`. Redis Cluster не поддерживается.

| Параметр | По умолчанию | Значение |
|---|---|---|
| `prefix` | `'varistor'` | начало каждого ключа; по нему разделяют приложения и окружения |
| `timeout` | `0.2` | сколько секунд может длиться одна операция хранилища; `None` — без ограничения |
| `cache` | `CacheOptions()` | настройки кеша |
| `circuit` | `CircuitOptions()` | настройки circuit breaker |

Таймаут короткий намеренно: зависший Redis не должен вешать вызовы, которые он защищает.

## Ключи

| Политика | Ключи |
|---|---|
| Circuit breaker | `{prefix}:cb:{name}` |
| Rate limiter | `{{prefix}:rl:{name}}` или `{{prefix}:rl:{name}:{key}}`; фигурные скобки — hash tag |
| Cache | `{prefix}:cache:{operation}:{key}`, `{prefix}:cache:{key}` для ключа-функции и `{prefix}:cache-generation` |

Хранилище никогда не обходит ключи. Ключи истекают сами: результаты — по своему `ttl`, circuit и
лимиты — когда ими не пользуются. Изолированный circuit остаётся до `reset()`. Circuit, который
никто не вызывает, истекает через удвоенный `recovery_time` или `probe_timeout`, смотря что больше,
но не раньше самого длинного окна `trip`; истёкший circuit закрыт.

## Circuit breaker

Circuit общий, подсчёт локальный. Каждый процесс считает исходы у себя в памяти и пишет в Redis,
только когда меняет состояние, поэтому здоровый circuit обходится дёшево: закрытый или открытый
circuit процесс читает из Redis не чаще раза за `sync_interval`.

```python
storage = redis_storage.RedisStorage(
    client,
    circuit=redis_storage.CircuitOptions(sync_interval=1.0, retry_interval=1.0),
)
```

| Настройка | По умолчанию | Значение |
|---|---|---|
| `sync_interval` | `1.0` | сколько секунд процесс доверяет прочитанному состоянию circuit, прежде чем перечитать его; `None` — читать на каждом вызове. Пробы всегда идут в Redis |
| `retry_interval` | `1.0` | сколько секунд после сбоя Redis breaker не пробует его снова |

Так другой процесс узнаёт об открытом circuit в пределах `sync_interval` и сообщает об изменении с
`origin='remote'` в [событиях](../guides/events.md). Время circuit — время Redis: часы хостов могут не
совпадать.

## Кеш

По умолчанию значения хранятся через `pickle`. Передайте другой сериализатор — любой объект с
`dumps(value) -> bytes` и `loads(data)`, — например, чтобы хранить JSON:

```python
import json


class JsonSerializer:
    def dumps(self, value: object) -> bytes:
        return json.dumps(value).encode()

    def loads(self, data: bytes) -> object:
        return json.loads(data)


storage = redis_storage.RedisStorage(
    client, cache=redis_storage.CacheOptions(serializer=JsonSerializer())
)
```

!!! warning "pickle"
    Тот, кто может писать в Redis, может выполнить код в каждом процессе, который читает кеш
    через `pickle`. Используйте другой сериализатор, если доверяете Redis меньше, чем
    самому приложению.

`cache.clear()` не удаляет ключи: он разом делает недоступными все результаты префикса, а они
истекают по своему `ttl`.

## Когда Redis недоступен

| Политика | Поведение |
|---|---|
| Circuit breaker | по `when_storage_down`: ведёт circuit в памяти процесса (`'local'`, по умолчанию), пропускает все вызовы (`'allow'`) или отклоняет все вызовы (`'reject'`); отправляет `CircuitStorageFailed` и `CircuitStorageRecovered`, затем состояние circuit в Redis, если оно другое |
| Cache | вызов продолжается: чтение — промах, запись пропускается, отправляется `CacheStorageFailed`; `invalidate` и `clear` бросают ошибку |
| Rate limiter | по `when_storage_down`, как circuit breaker; отправляет `RateLimiterStorageFailed` и `RateLimiterStorageRecovered` |
