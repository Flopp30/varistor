import asyncio
import logging
import typing as t
from collections.abc import Awaitable, Callable

import pytest

from tests.factories import make_async_fake_backend
from varistor import aio
from varistor.errors import VaristorTimeoutError
from varistor.events import Event, Events, TimeoutExceeded
from varistor.strategies import backoff
from varistor.testing import FakeClock


async def test_fast_step_passes() -> None:
    backend = make_async_fake_backend()

    async def fetch() -> str:
        await backend.sleep(1)
        return 'ok'

    assert await aio.Pipeline(attempt_timeout=2, backend=backend).call(fetch) == 'ok'


async def test_slow_step_is_cancelled() -> None:
    clock = FakeClock()
    backend = make_async_fake_backend(clock)
    log: list[str] = []

    async def fetch() -> None:
        try:
            await backend.sleep(5)
        except asyncio.CancelledError:
            log.append('cancelled')
            raise

    with pytest.raises(VaristorTimeoutError):
        await aio.Pipeline(attempt_timeout=2, backend=backend).call(fetch)
    assert log == ['cancelled']
    assert clock.now() == 2


async def test_timeout_error_is_a_builtin_timeout_error() -> None:
    backend = make_async_fake_backend()

    async def fetch() -> None:
        await backend.sleep(5)

    with pytest.raises(TimeoutError):
        await aio.Pipeline(attempt_timeout=2, backend=backend).call(fetch)


async def test_abandoned_step_runs_on() -> None:
    clock = FakeClock()
    backend = make_async_fake_backend(clock)
    log: list[str] = []

    async def fetch() -> None:
        await backend.sleep(5)
        log.append('finished')

    pipeline = aio.Pipeline(attempt_timeout=aio.Timeout(2, strategy='abandon'), backend=backend)
    with pytest.raises(VaristorTimeoutError):
        await pipeline.call(fetch)
    assert log == []
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert log == ['finished']
    assert clock.now() == 5


async def test_abandoned_step_failure_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    backend = make_async_fake_backend()

    async def fetch() -> None:
        await backend.sleep(5)
        raise ConnectionError('late')

    pipeline = aio.Pipeline(attempt_timeout=aio.Timeout(2, strategy='abandon'), backend=backend)
    with caplog.at_level(logging.ERROR, logger='varistor'), pytest.raises(VaristorTimeoutError):
        await pipeline.call(fetch)
    for _ in range(3):
        await asyncio.sleep(0)
    [record] = caplog.records
    assert record.message == 'abandoned step failed'
    assert isinstance(record.exc_info and record.exc_info[1], ConnectionError)


async def test_abandon_passes_a_fast_failure_through(caplog: pytest.LogCaptureFixture) -> None:
    backend = make_async_fake_backend()

    async def fetch() -> None:
        raise ConnectionError

    pipeline = aio.Pipeline(attempt_timeout=aio.Timeout(2, strategy='abandon'), backend=backend)
    with pytest.raises(ConnectionError):
        await pipeline.call(fetch)
    assert caplog.records == []


async def test_event() -> None:
    backend = make_async_fake_backend()
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    log: list[str] = []

    async def fetch() -> None:
        await backend.sleep(5)

    timeout = aio.Timeout(2, on_timeout=lambda e: log.append('on_timeout'))
    pipeline = aio.Pipeline(attempt_timeout=timeout, backend=backend, events=events)
    with pytest.raises(VaristorTimeoutError):
        await pipeline.call(fetch)
    assert log == ['on_timeout']
    [event] = received
    assert isinstance(event, TimeoutExceeded)
    assert (event.policy, event.seconds, event.time) == ('timeout', 2, 2)


async def test_retry_gives_up_before_the_total_deadline() -> None:
    clock = FakeClock()
    backend = make_async_fake_backend(clock)
    calls = 0

    async def fetch() -> None:
        nonlocal calls
        calls += 1
        raise ConnectionError

    pipeline = aio.Pipeline(
        total_attempts_timeout=2.5,
        retry=aio.Retry(attempts=10, backoff=backoff.constant(1)),
        backend=backend,
    )
    with pytest.raises(ConnectionError):
        await pipeline.call(fetch)
    assert calls == 3
    assert clock.now() == 2


class Deadlines(aio.Middleware):
    def __init__(self) -> None:
        self.log: list[tuple[str, float | None]] = []

    async def attempt(
        self,
        ctx: aio.Context,
        call_next: Callable[[aio.Context], Awaitable[t.Any]],
    ) -> t.Any:
        self.log.append(('attempt', ctx.deadline))
        try:
            return await call_next(ctx)
        finally:
            self.log.append(('after attempt', ctx.deadline))

    async def call(
        self,
        ctx: aio.Context,
        call_next: Callable[[aio.Context], Awaitable[t.Any]],
    ) -> t.Any:
        self.log.append(('call', ctx.deadline))
        return await call_next(ctx)


async def test_deadline_is_the_nearest_and_restored() -> None:
    backend = make_async_fake_backend()
    deadlines = Deadlines()

    async def fetch() -> None:
        raise ConnectionError

    pipeline = aio.Pipeline(
        total_attempts_timeout=10,
        retry=aio.Retry(attempts=2, backoff=backoff.constant(1)),
        attempt_timeout=aio.Timeout(2),
        middleware=[deadlines],
        backend=backend,
    )
    with pytest.raises(ConnectionError):
        await pipeline.call(fetch)
    assert deadlines.log == [
        ('attempt', 10),
        ('call', 2),
        ('after attempt', 10),
        ('attempt', 10),
        ('call', 3),
        ('after attempt', 10),
    ]


async def test_nested_timeout_reports_only_itself() -> None:
    backend = make_async_fake_backend()
    received: list[str] = []
    events = Events()
    events.subscribe(TimeoutExceeded, lambda e: received.append(e.policy))

    async def fetch() -> None:
        await backend.sleep(5)

    pipeline = aio.Pipeline(
        total_attempts_timeout=aio.Timeout(10, name='total'),
        retry=aio.Retry(attempts=2, backoff=backoff.constant(0)),
        attempt_timeout=aio.Timeout(1, name='attempt'),
        backend=backend,
        events=events,
    )
    with pytest.raises(VaristorTimeoutError):
        await pipeline.call(fetch)
    assert received == ['attempt', 'attempt']


async def test_decorator() -> None:
    @aio.Timeout(1)
    async def fetch(x: int) -> int:
        return x

    assert await fetch(1) == 1


def test_decorator_rejects_sync_function() -> None:
    with pytest.raises(TypeError, match=r'use varistor\.sync'):
        aio.Timeout(1)(lambda: None)


def test_validation() -> None:
    with pytest.raises(ValueError, match='positive'):
        aio.Timeout(0)
    with pytest.raises(ValueError, match='strategy'):
        aio.Timeout(1, strategy='wait')  # type: ignore[arg-type]


def test_repr() -> None:
    assert repr(aio.Timeout(2)) == "Timeout(2, strategy='cancel')"
