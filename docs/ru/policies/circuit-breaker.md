# Circuit breaker

!!! info "Режимы"
    sync и async: `sync.CircuitBreaker` и `aio.CircuitBreaker` с одинаковыми параметрами.

Перестаёт вызывать ресурс, который постоянно сбоит, и через паузу пробует его снова. Пока circuit
открыт, вызовы сразу завершаются с `VaristorCircuitOpenError` и не ждут таймаута от лежащего
ресурса.

```python
from varistor import aio
from varistor.strategies import trip

breaker = aio.CircuitBreaker('payments', trip=trip.failure_rate(0.5), recovery_time=30)
pipeline = aio.Pipeline(circuit_breaker=breaker)
```

Breaker хранит состояние одного ресурса: создайте один экземпляр на ресурс и используйте его во
всех pipeline, которые к этому ресурсу обращаются.

| Параметр | По умолчанию | Значение |
|---|---|---|
| `name` | обязателен | имя ресурса: ключ его состояния и `policy` в событиях |
| `on` | любое исключение, кроме `VaristorRateLimitedError` и `VaristorBulkheadFullError` | какие исходы считать сбоями |
| `trip` | `trip.failure_rate(0.5)` | когда открывать circuit |
| `recovery_time` | `30` | сколько секунд circuit открыт до пробных вызовов |
| `half_open_calls` | `1` | сколько пробных вызовов должно пройти успешно, чтобы circuit закрылся |
| `probe_timeout` | `60` | через сколько секунд незавершённая проба считается потерянной; см. [Потерянные пробы](#lost-probes) |
| `storage` | в памяти | где хранится состояние; см. [Общее состояние](#shared-state) |
| `when_storage_down` | `'local'` | что делать, если хранилище недоступно |
| `events`, `on_open`, `on_half_open`, `on_close`, `on_reject`, `on_storage_error` | — | см. [События](#events) |

Исход, подходящий под `on`, считается сбоем, результат, не подходящий под `on`, — успехом, а
прочие исключения не учитываются.

## Состояния

```
closed ──сработал trip──▶ open ──recovery_time──▶ half_open ──пробы успешны──▶ closed
                           ▲                          │
                           └─────проба не удалась─────┘
```

- **closed**: вызовы проходят, исходы учитывает стратегия `trip`.
- **open**: вызовы сразу завершаются с `VaristorCircuitOpenError`; его `retry_after` — когда
  начнутся пробы.
- **half_open**: проходят до `half_open_calls` пробных вызовов, остальные отклоняются. Все пробы
  успешны — circuit закрывается; одна не удалась — снова открывается.

`breaker.state` возвращает последнее известное экземпляру состояние и не обращается к хранилищу.

### Потерянные пробы { #lost-probes }

Проба занимает одно из `half_open_calls` мест, пока не завершится, каким бы ни был
`recovery_time`. Если её процесс умер или вызов завис, место осталось бы занятым навсегда, поэтому
через `probe_timeout` секунд после старта последней пробы незавершённые пробы считаются
потерянными и пробовать может другой вызов. Circuit при этом остаётся half-open, а опоздавший
исход потерянной пробы всё равно учитывается.

Задайте `probe_timeout` больше самого долгого вызова, например больше его таймаута: при меньшем
значении к ресурсу уйдут лишние пробы, пока идёт первая. При большем — вызовы дольше отклоняются
после того, как процесс умер во время пробы.

```python
breaker = aio.CircuitBreaker('llm', recovery_time=30, probe_timeout=330)  # вызовы до 300 с
```

## Когда открывать

| Стратегия | Открывает, когда |
|---|---|
| `trip.consecutive(n)` | `n` сбоев подряд |
| `trip.failure_rate(rate, window=60, min_calls=20)` | доля сбоев среди вызовов за последние `window` секунд — не меньше `rate` |
| `trip.slow_calls(threshold, rate=..., window=60, min_calls=20)` | доля вызовов, длившихся `threshold` секунд или дольше, за последние `window` секунд — не меньше `rate` |

Стратегии по доле срабатывают, только когда в окне набралось `min_calls` вызовов, поэтому
одиночный сбой после затишья circuit не откроет. Стратегии объединяются через `|` (любая) и `&` (обе):

```python
trip.failure_rate(0.5) | trip.slow_calls(2.0, rate=0.8)
```

## Ручное управление

```python
await breaker.isolate()  # открыть до reset(), например на время обслуживания ресурса
await breaker.reset()  # закрыть и забыть учтённые исходы
```

В `varistor.sync` оба метода — обычные вызовы.

## Общее состояние { #shared-state }

По умолчанию состояние хранится в процессе. Если процессов или хостов несколько, каждый узнаёт о сбоях ресурса самостоятельно. Чтобы состояние было общим, передайте Redis-хранилище:

```python
from varistor.integrations.redis import aio as redis_storage

storage = redis_storage.RedisStorage(redis.asyncio.Redis(), prefix='billing')
breaker = aio.CircuitBreaker('payments', storage=storage)
```

Настройки хранилища — на странице [Redis](../integrations/redis.md).

Если хранилище недоступно, решает `when_storage_down`:

| Значение | Поведение |
|---|---|
| `'local'` | вести circuit в памяти процесса, пока хранилище снова не ответит |
| `'allow'` | пропускать все вызовы |
| `'reject'` | отклонять все вызовы |

На первом вызове, на который хранилище ответило, breaker принимает состояние из хранилища. Если
оно отличается от последнего сообщённого, например circuit открылся в памяти, а в Redis закрыт,
breaker после `CircuitStorageRecovered` отправляет событие нового состояния с
`reason='storage_recovered'`.

## События { #events }

| Событие | Когда | Поля |
|---|---|---|
| `CircuitOpened` | circuit открылся | `reason`, `origin` |
| `CircuitHalfOpened` | начались пробы | `reason`, `origin` |
| `CircuitClosed` | circuit закрылся | `reason`, `origin` |
| `CallRejected` | вызов отклонён | `reason='circuit_open'` |
| `CircuitStorageFailed` | хранилище недоступно | `outcome` |
| `CircuitStorageRecovered` | хранилище снова отвечает | — |

`reason` — почему изменилось состояние: `tripped`, `recovery_time_passed`, `probes_succeeded`,
`probe_failed`, `isolated`, `reset`, `expired` (истекло общее состояние) или `storage_recovered`
(состояние хранилища после сбоя). `origin` — `local`, если состояние изменил этот процесс, и
`remote`, если он узнал об изменении из общего хранилища.

`CircuitStorageFailed` и `CircuitStorageRecovered` каждый breaker отправляет один раз за сбой:
десять breaker'ов на одном хранилище сообщат о десяти сбоях, каждый со своим `policy`.
