import asyncio
import contextlib

import pytest

import varistor.aio.testing
from varistor.errors import VaristorTimeoutError
from varistor.sync.testing import FakeBackend
from varistor.testing import FakeClock


def test_clock_starts_at_zero_and_advances() -> None:
    clock = FakeClock()
    assert clock.now() == 0
    clock.advance(1.5)
    assert clock.now() == 1.5


def test_clock_rejects_negative_advance() -> None:
    with pytest.raises(ValueError, match='backwards'):
        FakeClock().advance(-1)


def test_sync_sleep_advances_clock() -> None:
    clock = FakeClock()
    backend = FakeBackend(clock)
    backend.sleep(2)
    backend.sleep(-1)
    assert backend.now() == clock.now() == 2


async def test_async_sleep_advances_clock() -> None:
    clock = FakeClock()
    backend = varistor.aio.testing.FakeBackend(clock)
    await backend.sleep(2)
    await backend.sleep(-1)
    assert backend.now() == clock.now() == 2


async def test_backends_share_clock() -> None:
    clock = FakeClock()
    FakeBackend(clock).sleep(1)
    await varistor.aio.testing.FakeBackend(clock).sleep(2)
    clock.advance(3)
    assert FakeBackend(clock).now() == varistor.aio.testing.FakeBackend(clock).now() == 6


async def test_async_sleep_yields_control() -> None:
    backend = varistor.aio.testing.FakeBackend(FakeClock())
    ran = False

    async def other() -> None:
        nonlocal ran
        ran = True

    task = asyncio.create_task(other())
    await backend.sleep(0)
    assert ran
    await task


async def test_timeout_stops_sleep_at_deadline() -> None:
    clock = FakeClock()
    backend = varistor.aio.testing.FakeBackend(clock)
    with pytest.raises(VaristorTimeoutError):
        async with backend.timeout_scope(1):
            await backend.sleep(10)
    assert clock.now() == 1
    assert asyncio.current_task().cancelling() == 0  # type: ignore[union-attr]


async def test_timeout_does_not_fire_before_deadline() -> None:
    clock = FakeClock()
    backend = varistor.aio.testing.FakeBackend(clock)
    async with backend.timeout_scope(1):
        await backend.sleep(0.5)
    await backend.sleep(10)  # the cancelled timer does not fire later
    assert clock.now() == 10.5


async def test_timeout_fires_on_clock_advance() -> None:
    clock = FakeClock()
    backend = varistor.aio.testing.FakeBackend(clock)

    async def body() -> None:
        async with backend.timeout_scope(1):
            clock.advance(5)
            await asyncio.sleep(0)

    with pytest.raises(VaristorTimeoutError):
        await body()
    assert clock.now() == 5


async def test_timeout_needs_the_body_to_yield() -> None:
    clock = FakeClock()
    backend = varistor.aio.testing.FakeBackend(clock)
    async with backend.timeout_scope(1):
        clock.advance(5)  # the deadline passed, but the body finished without yielding
    await asyncio.sleep(0)  # no stray cancellation leaks out of the scope
    assert asyncio.current_task().cancelling() == 0  # type: ignore[union-attr]


async def test_timeout_swallowed_by_the_body() -> None:
    clock = FakeClock()
    backend = varistor.aio.testing.FakeBackend(clock)
    async with backend.timeout_scope(1):
        with contextlib.suppress(asyncio.CancelledError):
            await backend.sleep(10)
    assert clock.now() == 1
    assert asyncio.current_task().cancelling() == 0  # type: ignore[union-attr]


async def test_nested_timeouts_inner_expires_first() -> None:
    clock = FakeClock()
    backend = varistor.aio.testing.FakeBackend(clock)
    async with backend.timeout_scope(5):
        with pytest.raises(VaristorTimeoutError):
            async with backend.timeout_scope(1):
                await backend.sleep(10)
        await backend.sleep(1)
    assert clock.now() == 2


async def test_nested_timeouts_outer_expires_first() -> None:
    clock = FakeClock()
    backend = varistor.aio.testing.FakeBackend(clock)

    async def body() -> None:
        async with backend.timeout_scope(1), backend.timeout_scope(5):
            await backend.sleep(10)

    with pytest.raises(VaristorTimeoutError):
        await body()
    assert clock.now() == 1


async def test_timeout_passes_through_own_timeout_error() -> None:
    backend = varistor.aio.testing.FakeBackend(FakeClock())
    with pytest.raises(TimeoutError) as info:
        async with backend.timeout_scope(1):
            raise TimeoutError('from the body')
    assert type(info.value) is TimeoutError


async def test_outer_cancellation_is_not_a_timeout() -> None:
    clock = FakeClock()
    backend = varistor.aio.testing.FakeBackend(clock)
    started = asyncio.Event()

    async def body() -> None:
        async with backend.timeout_scope(10):
            started.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(body())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_timeout_scope_requires_task() -> None:
    backend = varistor.aio.testing.FakeBackend(FakeClock())
    scope = backend.timeout_scope(1)
    loop = asyncio.get_running_loop()
    # Run __aenter__ outside of any task via a plain loop callback.
    future: asyncio.Future[None] = loop.create_future()

    def enter() -> None:
        coro = scope.__aenter__()
        try:
            coro.send(None)
        except RuntimeError as exc:
            future.set_exception(exc)
        finally:
            coro.close()

    loop.call_soon(enter)
    with pytest.raises(RuntimeError, match='inside a task'):
        await future
