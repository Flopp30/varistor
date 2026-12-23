import asyncio
import contextlib
from collections.abc import Callable

import pytest

from tests.factories import make_async_fake_backend, make_fake_backend
from varistor import aio, sync
from varistor._internal.circuit import (
    CircuitSettings,
    MemoryCircuitBreakerStorage,
    Permit,
    Result,
    Transition,
)
from varistor.errors import VaristorCircuitOpenError, VaristorRateLimitedError
from varistor.events import (
    CallRejected,
    CircuitClosed,
    CircuitHalfOpened,
    CircuitOpened,
    CircuitStorageFailed,
    CircuitStorageRecovered,
    Event,
    Events,
)
from varistor.outcome import Outcome
from varistor.strategies import backoff, on_result, trip
from varistor.testing import FakeClock

TWO_IN_A_ROW = trip.consecutive(2)


def ok() -> str:
    return 'ok'


def broken() -> str:
    raise ConnectionError


def call_ignoring_errors(pipeline: sync.Pipeline, fn: Callable[[], str]) -> None:
    with contextlib.suppress(ConnectionError):
        pipeline.call(fn)


def test_opens_and_rejects() -> None:
    breaker = sync.CircuitBreaker('api', trip=TWO_IN_A_ROW, recovery_time=10)
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend())
    for _ in range(2):
        with pytest.raises(ConnectionError):
            pipeline.call(broken)
    assert breaker.state == 'open'
    with pytest.raises(VaristorCircuitOpenError) as info:
        pipeline.call(ok)
    assert info.value.retry_after == 10


def test_full_cycle() -> None:
    clock = FakeClock()
    breaker = sync.CircuitBreaker('api', trip=TWO_IN_A_ROW, recovery_time=10, half_open_calls=2)
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend(clock))
    for _ in range(2):
        call_ignoring_errors(pipeline, broken)
    clock.advance(10)
    states = [breaker.state]
    pipeline.call(ok)
    states.append(breaker.state)
    pipeline.call(ok)
    states.append(breaker.state)
    assert states == ['open', 'half_open', 'closed']


def test_failed_probe_reopens() -> None:
    clock = FakeClock()
    breaker = sync.CircuitBreaker('api', trip=TWO_IN_A_ROW, recovery_time=10)
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend(clock))
    for _ in range(2):
        call_ignoring_errors(pipeline, broken)
    clock.advance(10)
    call_ignoring_errors(pipeline, broken)
    assert breaker.state == 'open'


def test_what_counts_as_a_failure() -> None:
    breaker = sync.CircuitBreaker('api', on=on_result(lambda result: result is None))
    assert breaker.classify(Outcome(result=None)) == 'failure'
    assert breaker.classify(Outcome(result='ok')) == 'success'
    assert breaker.classify(Outcome(exception=ValueError())) == 'ignored'
    default = sync.CircuitBreaker('api')
    assert default.classify(Outcome(exception=ValueError())) == 'failure'
    assert default.classify(Outcome(exception=VaristorRateLimitedError(1))) == 'ignored'


def test_slow_calls_trip() -> None:
    clock = FakeClock()
    breaker = sync.CircuitBreaker('api', trip=trip.slow_calls(1, rate=1, min_calls=1))
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend(clock))

    def slow() -> str:
        clock.advance(2)
        return 'ok'

    assert pipeline.call(slow) == 'ok'
    assert breaker.state == 'open'


def test_events() -> None:
    clock = FakeClock()
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    log: list[str] = []
    breaker = sync.CircuitBreaker(
        'api',
        trip=TWO_IN_A_ROW,
        recovery_time=10,
        on_open=lambda e: log.append('open'),
        on_half_open=lambda e: log.append('half_open'),
        on_close=lambda e: log.append('close'),
        on_reject=lambda e: log.append('reject'),
    )
    pipeline = sync.Pipeline(
        circuit_breaker=breaker,
        events=events,
        backend=make_fake_backend(clock),
    )
    for _ in range(2):
        call_ignoring_errors(pipeline, broken)
    with pytest.raises(VaristorCircuitOpenError):
        pipeline.call(ok)
    clock.advance(10)
    pipeline.call(ok)
    assert log == ['open', 'reject', 'half_open', 'close']
    opened, rejected, half_opened, closed = received
    assert isinstance(opened, CircuitOpened)
    assert (opened.policy, opened.reason, opened.origin, opened.time) == (
        'api',
        'tripped',
        'local',
        0,
    )
    assert isinstance(rejected, CallRejected)
    assert rejected.reason == 'circuit_open'
    assert isinstance(half_opened, CircuitHalfOpened)
    assert isinstance(closed, CircuitClosed)
    assert closed.reason == 'probes_succeeded'


def test_isolate_and_reset() -> None:
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    breaker = sync.CircuitBreaker('api', events=events)
    breaker.isolate()
    states = [breaker.state]
    with pytest.raises(VaristorCircuitOpenError):
        sync.Pipeline(circuit_breaker=breaker).call(ok)
    breaker.reset()
    states.append(breaker.state)
    breaker.reset()  # already closed: no event
    assert sync.Pipeline(circuit_breaker=breaker).call(ok) == 'ok'
    assert states == ['open', 'closed']
    opened, _rejected, closed = received
    assert isinstance(opened, CircuitOpened)
    assert (opened.reason, opened.operation) == ('isolated', '')
    assert isinstance(closed, CircuitClosed)


def test_manual_events_are_not_built_without_listeners() -> None:
    breaker = sync.CircuitBreaker('api', events=Events())
    breaker.isolate()
    assert breaker.state == 'open'


def test_retry_does_not_retry_an_open_circuit() -> None:
    breaker = sync.CircuitBreaker('api', trip=TWO_IN_A_ROW)
    calls: list[int] = []

    def failing() -> str:
        calls.append(1)
        raise ConnectionError

    pipeline = sync.Pipeline(
        retry=sync.Retry(attempts=5, backoff=backoff.constant(0)),
        circuit_breaker=breaker,
        backend=make_fake_backend(),
    )
    with pytest.raises(VaristorCircuitOpenError):
        pipeline.call(failing)
    assert len(calls) == 2


def test_cancelled_probe_frees_its_slot() -> None:
    clock = FakeClock()
    breaker = aio.CircuitBreaker('api', trip=TWO_IN_A_ROW, recovery_time=10)
    pipeline = aio.Pipeline(circuit_breaker=breaker, backend=make_async_fake_backend(clock))

    async def failing() -> str:
        raise ConnectionError

    async def cancelled() -> str:
        raise asyncio.CancelledError

    async def working() -> str:
        return 'ok'

    async def scenario() -> None:
        for _ in range(2):
            with pytest.raises(ConnectionError):
                await pipeline.call(failing)
        clock.advance(10)
        with pytest.raises(asyncio.CancelledError):
            await pipeline.call(cancelled)
        assert await pipeline.call(working) == 'ok'

    asyncio.run(scenario())
    assert breaker.state == 'closed'


def test_sync_interrupt_frees_the_probe_slot() -> None:
    clock = FakeClock()
    breaker = sync.CircuitBreaker('api', trip=TWO_IN_A_ROW, recovery_time=10)
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend(clock))
    for _ in range(2):
        call_ignoring_errors(pipeline, broken)
    clock.advance(10)

    def interrupted() -> str:
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        pipeline.call(interrupted)
    assert pipeline.call(ok) == 'ok'


def test_decorator() -> None:
    @sync.CircuitBreaker('api', trip=trip.consecutive(1))
    def work() -> str:
        raise ConnectionError

    @aio.CircuitBreaker('api', trip=trip.consecutive(1))
    async def work_async() -> str:
        raise ConnectionError

    with pytest.raises(ConnectionError):
        work()
    with pytest.raises(ConnectionError):
        asyncio.run(work_async())
    with pytest.raises(VaristorCircuitOpenError):
        work()
    with pytest.raises(VaristorCircuitOpenError):
        asyncio.run(work_async())


class AsyncStorage:
    """Async storage that lets every call through and records outcomes."""

    def __init__(self) -> None:
        self.results: list[Result] = []
        self.isolated = False

    async def circuit_acquire(self, name: str, settings: CircuitSettings, now: float) -> Permit:
        return Permit(allowed=True)

    async def circuit_record(
        self,
        name: str,
        settings: CircuitSettings,
        now: float,
        permit: Permit,
        result: Result,
        duration: float,
    ) -> Transition | None:
        self.results.append(result)
        return None

    async def circuit_isolate(self, name: str) -> Transition | None:
        self.isolated = True
        return Transition(state='open', reason='isolated')

    async def circuit_reset(self, name: str, settings: CircuitSettings) -> Transition | None:
        return Transition(state='closed', reason='reset')


def test_async_storage() -> None:
    storage = AsyncStorage()
    breaker = aio.CircuitBreaker('api', storage=storage)

    async def work() -> str:
        return 'ok'

    async def scenario() -> None:
        assert await aio.Pipeline(circuit_breaker=breaker).call(work) == 'ok'
        await breaker.isolate()
        states = [breaker.state]
        await breaker.reset()
        states.append(breaker.state)
        assert states == ['open', 'closed']

    asyncio.run(scenario())
    assert storage.results == ['success']
    assert storage.isolated


def test_mode_mismatch() -> None:
    with pytest.raises(TypeError, match=r'varistor\.sync needs varistor\.sync\.CircuitBreaker'):
        sync.Pipeline(circuit_breaker=aio.CircuitBreaker('api'))  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=r'varistor\.aio needs varistor\.aio\.CircuitBreaker'):
        aio.Pipeline(circuit_breaker=sync.CircuitBreaker('api'))  # type: ignore[arg-type]

    async def work_async() -> None:
        pass

    with pytest.raises(TypeError, match=r'use varistor\.aio'):
        sync.CircuitBreaker('api')(work_async)
    with pytest.raises(TypeError, match=r'use varistor\.sync'):
        aio.CircuitBreaker('api')(lambda: None)


def test_validation() -> None:
    with pytest.raises(ValueError, match='recovery_time'):
        sync.CircuitBreaker('api', recovery_time=0)
    with pytest.raises(ValueError, match='half_open_calls'):
        aio.CircuitBreaker('api', half_open_calls=0)
    with pytest.raises(ValueError, match='probe_timeout'):
        sync.CircuitBreaker('api', probe_timeout=0)
    with pytest.raises(ValueError, match='when_storage_down'):
        sync.CircuitBreaker('api', when_storage_down='ignore')  # type: ignore[arg-type]


def test_repr() -> None:
    breaker = sync.CircuitBreaker('api', trip=trip.consecutive(5))
    assert repr(breaker) == "CircuitBreaker('api', trip=trip.consecutive(5))"


class FlakyStorage(MemoryCircuitBreakerStorage):
    """Memory storage that fails while `down`."""

    def __init__(self) -> None:
        super().__init__()
        self.down = True

    def circuit_acquire(self, name: str, settings: CircuitSettings, now: float) -> Permit:
        if self.down:
            raise ConnectionError('storage is down')
        return super().circuit_acquire(name, settings, now)

    def circuit_record(
        self,
        name: str,
        settings: CircuitSettings,
        now: float,
        permit: Permit,
        result: Result,
        duration: float,
    ) -> Transition | None:
        if self.down:
            raise ConnectionError('storage is down')
        return super().circuit_record(name, settings, now, permit, result, duration)


def test_local_circuit_while_the_storage_is_down() -> None:
    storage = FlakyStorage()
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    failed: list[CircuitStorageFailed] = []
    breaker = sync.CircuitBreaker(
        'api',
        trip=trip.consecutive(1),
        storage=storage,
        on_storage_error=failed.append,
    )
    pipeline = sync.Pipeline(circuit_breaker=breaker, events=events, backend=make_fake_backend())
    call_ignoring_errors(pipeline, broken)  # opens the circuit of this instance
    with pytest.raises(VaristorCircuitOpenError):
        pipeline.call(ok)
    storage.down = False
    assert pipeline.call(ok) == 'ok'  # the circuit of the storage is closed
    assert [type(e) for e in received] == [
        CircuitStorageFailed,
        CircuitOpened,
        CallRejected,
        CircuitStorageRecovered,
        CircuitClosed,
    ]
    closed = received[-1]
    assert isinstance(closed, CircuitClosed)
    assert (closed.reason, closed.origin) == ('storage_recovered', 'remote')
    assert breaker.state == 'closed'
    assert len(failed) == 1  # once per outage
    assert isinstance(failed[0].outcome.exception, ConnectionError)


def test_local_probe_closes_the_local_circuit() -> None:
    clock = FakeClock()
    breaker = sync.CircuitBreaker(
        'api',
        trip=trip.consecutive(1),
        recovery_time=10,
        storage=FlakyStorage(),
    )
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend(clock))
    call_ignoring_errors(pipeline, broken)
    states = [breaker.state]
    clock.advance(10)
    assert pipeline.call(ok) == 'ok'
    states.append(breaker.state)
    assert states == ['open', 'closed']


def test_outcome_of_a_finished_outage_is_dropped() -> None:
    storage = FlakyStorage()
    breaker = sync.CircuitBreaker('api', trip=trip.consecutive(1), storage=storage)
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend())

    def recovers_and_fails() -> str:
        storage.down = False
        pipeline.call(ok)
        raise ConnectionError

    call_ignoring_errors(pipeline, recovers_and_fails)  # let through by the local circuit
    assert pipeline.call(ok) == 'ok'
    storage.down = True
    assert pipeline.call(ok) == 'ok'  # the next outage starts closed


def test_late_outcome_does_not_end_the_outage() -> None:
    storage = FlakyStorage()
    storage.down = False
    breaker = sync.CircuitBreaker('api', trip=trip.consecutive(1), storage=storage)
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend())

    def outlives_the_start_of_an_outage() -> str:
        storage.down = True
        call_ignoring_errors(pipeline, broken)  # opens the local circuit
        storage.down = False  # `circuit_record` of this call answers
        return 'ok'

    assert pipeline.call(outlives_the_start_of_an_outage) == 'ok'
    storage.down = True
    with pytest.raises(VaristorCircuitOpenError):
        pipeline.call(ok)


def test_allow_while_the_storage_is_down() -> None:
    breaker = sync.CircuitBreaker(
        'api',
        trip=trip.consecutive(1),
        when_storage_down='allow',
        storage=FlakyStorage(),
    )
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend())
    call_ignoring_errors(pipeline, broken)
    assert pipeline.call(ok) == 'ok'


def test_reject_while_the_storage_is_down() -> None:
    breaker = sync.CircuitBreaker('api', when_storage_down='reject', storage=FlakyStorage())
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend())
    with pytest.raises(VaristorCircuitOpenError):
        pipeline.call(ok)


class AsyncFlakyStorage:
    """Async face of `FlakyStorage`."""

    def __init__(self) -> None:
        self.storage = FlakyStorage()

    async def circuit_acquire(self, name: str, settings: CircuitSettings, now: float) -> Permit:
        return self.storage.circuit_acquire(name, settings, now)

    async def circuit_record(
        self,
        name: str,
        settings: CircuitSettings,
        now: float,
        permit: Permit,
        result: Result,
        duration: float,
    ) -> Transition | None:
        return self.storage.circuit_record(name, settings, now, permit, result, duration)

    async def circuit_isolate(self, name: str) -> Transition | None:
        return self.storage.circuit_isolate(name)

    async def circuit_reset(self, name: str, settings: CircuitSettings) -> Transition | None:
        return self.storage.circuit_reset(name, settings)


async def test_async_local_circuit_while_the_storage_is_down() -> None:
    storage = AsyncFlakyStorage()
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    breaker = aio.CircuitBreaker('api', trip=trip.consecutive(1), storage=storage, events=events)
    pipeline = aio.Pipeline(circuit_breaker=breaker, backend=make_async_fake_backend())

    async def fail() -> None:
        raise ConnectionError

    async def work() -> str:
        return 'ok'

    with pytest.raises(ConnectionError):
        await pipeline.call(fail)
    with pytest.raises(VaristorCircuitOpenError):
        await pipeline.call(work)
    storage.storage.down = False
    assert await pipeline.call(work) == 'ok'
    assert [type(e) for e in received] == [
        CircuitStorageFailed,
        CircuitOpened,
        CallRejected,
        CircuitStorageRecovered,
        CircuitClosed,
    ]
    assert breaker.state == 'closed'


def test_unchanged_state_is_not_reported_after_an_outage() -> None:
    storage = FlakyStorage()
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    breaker = sync.CircuitBreaker('api', trip=trip.consecutive(1), storage=storage, events=events)
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend())
    assert pipeline.call(ok) == 'ok'
    storage.down = False
    assert pipeline.call(ok) == 'ok'  # closed before, during and after the outage
    storage.down = True
    call_ignoring_errors(pipeline, broken)
    storage.circuit_isolate('api')  # as if by another process
    storage.down = False
    with pytest.raises(VaristorCircuitOpenError):
        pipeline.call(ok)  # open during and after the outage
    assert [type(e) for e in received] == [
        CircuitStorageFailed,
        CircuitStorageRecovered,
        CircuitStorageFailed,
        CircuitOpened,
        CircuitStorageRecovered,
        CallRejected,
    ]


def test_storage_that_does_not_tell_its_state() -> None:
    class SilentStorage(FlakyStorage):
        def circuit_acquire(self, name: str, settings: CircuitSettings, now: float) -> Permit:
            super().circuit_acquire(name, settings, now)
            return Permit(allowed=True)

    storage = SilentStorage()
    breaker = sync.CircuitBreaker('api', trip=trip.consecutive(1), storage=storage)
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend())
    call_ignoring_errors(pipeline, broken)
    storage.down = False
    assert pipeline.call(ok) == 'ok'
    assert breaker.state == 'open'  # nothing to report


def test_hung_probe_gives_way_to_another() -> None:
    clock = FakeClock()
    breaker = sync.CircuitBreaker('api', trip=TWO_IN_A_ROW, recovery_time=10, probe_timeout=30)
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend(clock))
    for _ in range(2):
        call_ignoring_errors(pipeline, broken)
    clock.advance(10)

    def hung() -> str:
        clock.advance(29)
        with pytest.raises(VaristorCircuitOpenError):
            pipeline.call(ok)
        clock.advance(1)
        assert pipeline.call(ok) == 'ok'  # another probe
        return 'late'

    assert pipeline.call(hung) == 'late'
    assert breaker.state == 'closed'


async def test_async_hung_probe_gives_way_to_another() -> None:
    clock = FakeClock()
    breaker = aio.CircuitBreaker(
        'api',
        trip=trip.consecutive(1),
        recovery_time=10,
        probe_timeout=30,
    )
    pipeline = aio.Pipeline(circuit_breaker=breaker, backend=make_async_fake_backend(clock))

    async def fail() -> None:
        raise ConnectionError

    async def work() -> str:
        return 'ok'

    async def hung() -> str:
        clock.advance(29)
        with pytest.raises(VaristorCircuitOpenError):
            await pipeline.call(work)
        clock.advance(1)
        assert await pipeline.call(work) == 'ok'
        return 'late'

    with pytest.raises(ConnectionError):
        await pipeline.call(fail)
    clock.advance(10)
    assert await pipeline.call(hung) == 'late'
    assert breaker.state == 'closed'
