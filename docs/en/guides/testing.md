# Testing

!!! info "Modes"
    sync and async: `varistor.sync.testing.FakeBackend` and `varistor.aio.testing.FakeBackend`,
    both on `varistor.testing.FakeClock`.

Policies depend on time: Retry pauses between attempts, a circuit stays open for `recovery_time`
seconds, timeouts expire. In tests, run them on virtual time: nothing sleeps, and every test takes the same time on
every run.

A pipeline takes time from its backend. Give it a `FakeBackend` on a `FakeClock`:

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
    assert starts == [0, 1]  # the second attempt started one virtual second later
```

## Virtual time

| | Does |
|---|---|
| `FakeClock()` | time that starts at `0` and moves only when told to |
| `clock.now()` | the current virtual time |
| `clock.advance(seconds)` | moves the time forward, e.g. past `recovery_time` |
| `FakeBackend(clock)` | a backend whose `sleep()` moves the clock and returns at once |

Several backends may share one clock. In `aio`, timeouts expire on the clock as well: a call that
sleeps on the fake backend past `attempt_timeout` fails with `VaristorTimeoutError` exactly at the
deadline.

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
        await backend.sleep(5)  # a slow response, in virtual time
        return 200

    with pytest.raises(VaristorTimeoutError):
        await fetch()
    assert clock.now() == 2
```

## Circuit breaker

Move the clock past `recovery_time` instead of waiting:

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
        charge()  # open: the function is not called

    healthy = True
    clock.advance(30)
    assert charge() == 'ok'  # the probe succeeds, the circuit closes
```

If the tests of a module share one breaker, its state carries over from test to test. Make policies in
the test, or call `breaker.reset()` in a fixture.

## Checking decisions

To check what the policies did, collect their events:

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

## Pipelines of the application

A backend is given when a pipeline is made. Make pipelines in a function or a DI provider that
takes the backend, so tests can pass a fake one:

```python
def make_payments_pipeline(backend: aio.Backend | None = None) -> aio.Pipeline:
    return aio.Pipeline(
        retry=aio.Retry(attempts=3),
        circuit_breaker=aio.CircuitBreaker('payments'),
        attempt_timeout=2,
        backend=backend,
    )
```

`backend=None` means the real one.
