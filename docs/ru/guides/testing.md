# Тестирование

!!! info "Режимы"
    sync и async: `varistor.sync.testing.FakeBackend` и `varistor.aio.testing.FakeBackend`, оба на
    `varistor.testing.FakeClock`.

Политики работают со временем: Retry делает паузы между попытками, circuit остаётся открытым
`recovery_time` секунд, таймауты истекают. В тестах запускайте их в виртуальном времени: ничего не спит, и каждый тест
длится одинаково при каждом запуске.

Pipeline берёт время у своего бэкенда. Передайте ему `FakeBackend` на `FakeClock`:

```python
from varistor import sync
from varistor.strategies import backoff
from varistor.sync.testing import FakeBackend
from varistor.testing import FakeClock


def test_retries_after_a_second() -> None:
    clock = FakeClock()
    starts = []

    @sync.Pipeline(
        retry=sync.Retry(attempts=2, on=ConnectionError, backoff=backoff.constant(1)),
        backend=FakeBackend(clock),
    )
    def fetch() -> int:
        starts.append(clock.now())
        if len(starts) == 1:
            raise ConnectionError
        return 200

    assert fetch() == 200
    assert starts == [0, 1]  # вторая попытка началась через виртуальную секунду
```

## Виртуальное время

| | Что делает |
|---|---|
| `FakeClock()` | виртуальное время: начинается с `0` и движется, только когда его сдвигают |
| `clock.now()` | текущее виртуальное время |
| `clock.advance(seconds)` | сдвигает время вперёд, например за `recovery_time` |
| `FakeBackend(clock)` | бэкенд, у которого `sleep()` сдвигает часы и сразу возвращается |

Несколько бэкендов могут делить одни часы. В `aio` по этим часам истекают и таймауты: вызов,
который спит на фейковом бэкенде дольше `attempt_timeout`, завершается с `VaristorTimeoutError`
ровно в дедлайн.

```python
import pytest

from varistor import aio
from varistor.aio.testing import FakeBackend
from varistor.errors import VaristorTimeoutError
from varistor.testing import FakeClock


async def test_slow_call_times_out() -> None:
    clock = FakeClock()
    backend = FakeBackend(clock)

    @aio.Pipeline(attempt_timeout=2, backend=backend)
    async def fetch() -> int:
        await backend.sleep(5)  # медленный ответ, в виртуальном времени
        return 200

    with pytest.raises(VaristorTimeoutError):
        await fetch()
    assert clock.now() == 2
```

## Circuit breaker

Вместо ожидания сдвиньте часы за `recovery_time`:

```python
from varistor.errors import VaristorCircuitOpenError
from varistor.strategies import trip


def test_circuit_recovers() -> None:
    clock = FakeClock()
    healthy = False

    @sync.Pipeline(
        circuit_breaker=sync.CircuitBreaker('payments', trip=trip.consecutive(1), recovery_time=30),
        backend=FakeBackend(clock),
    )
    def charge() -> str:
        if not healthy:
            raise ConnectionError
        return 'ok'

    with pytest.raises(ConnectionError):
        charge()
    with pytest.raises(VaristorCircuitOpenError):
        charge()  # открыт: функция не вызывается

    healthy = True
    clock.advance(30)
    assert charge() == 'ok'  # проба успешна, circuit закрывается
```

Если тесты модуля используют общий экземпляр breaker'а, его состояние переходит из теста в тест.
Создавайте политики в тесте или вызывайте `breaker.reset()` в фикстуре.

## Проверка решений

Чтобы проверить, что сделали политики, соберите их события:

```python
from varistor.events import Event, Events, RetryAttempted


def test_retries_once() -> None:
    events = Events()
    seen: list[Event] = []
    events.subscribe(Event, seen.append)
    calls = []

    @sync.Pipeline(
        retry=sync.Retry(attempts=3, on=ConnectionError),
        events=events,
        backend=FakeBackend(FakeClock()),
    )
    def fetch() -> int:
        calls.append(1)
        if len(calls) == 1:
            raise ConnectionError
        return 200

    assert fetch() == 200
    assert [type(e) for e in seen] == [RetryAttempted]
    assert seen[0].operation.endswith('fetch')
```

## Pipeline приложения

Бэкенд задаётся при создании pipeline. Создавайте pipeline в функции или DI-провайдере, который
принимает бэкенд, — тогда тесты смогут передать фейковый:

```python
def make_payments_pipeline(backend: aio.Backend | None = None) -> aio.Pipeline:
    return aio.Pipeline(
        retry=aio.Retry(attempts=3),
        circuit_breaker=aio.CircuitBreaker('payments'),
        attempt_timeout=2,
        backend=backend,
    )
```

`backend=None` — настоящий бэкенд.
