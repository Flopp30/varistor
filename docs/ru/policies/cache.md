# Cache

!!! info "Режимы"
    sync и async: `sync.Cache` и `aio.Cache` с одинаковыми параметрами.

Возвращает сохранённый результат вместо повторного вызова функции в течение `ttl` секунд.

```python
from varistor import aio

cache = aio.Cache(ttl=300)
pipeline = aio.Pipeline(cache=cache, retry=aio.Retry())


@pipeline
async def exchange_rate(currency: str) -> float: ...
```

| Параметр | По умолчанию | Значение |
|---|---|---|
| `ttl` | `60` | сколько секунд хранить результат; `None` — пока его не вытеснят |
| `key` | автоматический | как строить ключ; см. [Ключи](#keys) |
| `key_serializer` | — | приводит аргументы неподдерживаемых типов к типам, которые понимает автоматический ключ |
| `storage` | `MemoryStorage()` | где хранятся результаты |
| `operation` | имя вызова | имя операции в ключе; одно имя у нескольких функций — общие результаты |
| `cache_if` | — | сохранять результат, только если `cache_if(result)` истинно |
| `name` | `'cache'` | `policy` в событиях |
| `events`, `on_hit`, `on_miss`, `on_storage_error` | — | см. [События](#events) |

Сохраняются только результаты, исключения — никогда. В pipeline кеш стоит снаружи Retry: при попадании в кеш функция не вызывается вовсе, а результат сохраняется один раз — после всех
повторов.

## Ключи { #keys }

| `key` | Ключ | Пример |
|---|---|---|
| не задан | операция и все аргументы по имени | `exchange_rate('EUR')` |
| шаблон | операция и шаблон, заполненный из аргументов | `key='{user.id}:{currency}'` |
| функция от контекста | то, что вернула функция; операция не добавляется | `key=lambda ctx: ctx.call.arguments['url']` |

Автоматический ключ принимает `str`, `int`, `float`, `bool`, `None`, `bytes`, перечисления,
`UUID`, `date`, `datetime`, named tuple и dataclass из них, а также списки, кортежи, множества и
словари из них. Для остальных типов он бросает `TypeError` с подсказкой: передайте `key=` или `key_serializer`,
который приведёт такое значение к поддерживаемому типу.

Шаблон проверяется при декорировании: имя, которого нет среди параметров, даёт `ValueError`.

## Удаление результатов

```python
await cache.invalidate(exchange_rate, 'EUR')  # результат exchange_rate('EUR')
await cache.clear()  # все результаты хранилища
```

`invalidate` принимает функцию и аргументы вызова и строит ключ тем же способом. Если вызов шёл
через именованный pipeline, удаляйте через тот же pipeline, чтобы в ключе было то же имя:

```python
rates = pipeline.named('rates.exchange')
await rates.call(fetch_rate, 'EUR')
await rates.invalidate(fetch_rate, 'EUR')
```

`clear()` удаляет результаты всех кешей, которые делят хранилище. Чтобы очищать их раздельно,
дайте им разные хранилища.

В `varistor.sync` эти методы — обычные вызовы.

## Хранилище

`MemoryStorage(maxsize=1024)` хранит результаты в памяти процесса. Когда записей становится
больше `maxsize`, удаляются те, к которым дольше всего не обращались; `maxsize=None` снимает
ограничение. Несколько кешей могут делить
одно хранилище и его `maxsize`.

Чтобы результаты были общими для процессов, передайте Redis-хранилище:

```python
from varistor.integrations.redis import aio as redis_storage

storage = redis_storage.RedisStorage(redis.asyncio.Redis(), prefix='billing')
cache = aio.Cache(ttl=300, storage=storage)
```

Настройки хранилища — на странице [Redis](../integrations/redis.md).

Сбой хранилища никогда не роняет вызов: чтение считается промахом, запись пропускается, и в обоих
случаях приходит `CacheStorageFailed`. А вот `invalidate` и `clear` ошибку хранилища
пробрасывают: явное
удаление не должно молча оставлять устаревшие результаты.

## События { #events }

| Событие | Когда | Поля |
|---|---|---|
| `CacheHit` | возвращён сохранённый результат | `key` |
| `CacheMiss` | сохранённого результата нет, функция вызывается | `key` |
| `CacheStorageFailed` | хранилище недоступно | `key`, `action` (`'get'` или `'set'`), `outcome` |
