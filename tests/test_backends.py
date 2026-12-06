import asyncio

import pytest

from varistor.aio.backend import AsyncioBackend
from varistor.errors import VaristorTimeoutError
from varistor.sync.backend import SystemBackend


def test_sync_sleep_advances_now() -> None:
    backend = SystemBackend()
    start = backend.now()
    backend.sleep(0.01)
    assert backend.now() - start >= 0.01


async def test_async_sleep_advances_now() -> None:
    backend = AsyncioBackend()
    start = backend.now()
    await backend.sleep(0.01)
    assert backend.now() - start >= 0.01


async def test_timeout_scope_expires() -> None:
    with pytest.raises(VaristorTimeoutError):
        async with AsyncioBackend().timeout_scope(0.01):
            await asyncio.sleep(1)


async def test_timeout_scope_passes_through_own_timeout_error() -> None:
    with pytest.raises(TimeoutError) as info:
        async with AsyncioBackend().timeout_scope(1):
            raise TimeoutError('from the body')
    assert type(info.value) is TimeoutError


async def test_timeout_scope_without_expiry() -> None:
    async with AsyncioBackend().timeout_scope(1):
        await asyncio.sleep(0)


async def test_task_group_runs_tasks() -> None:
    done: list[int] = []

    async def work(n: int) -> None:
        await asyncio.sleep(0)
        done.append(n)

    async with AsyncioBackend().task_group() as group:
        group.start_soon(lambda: work(1))
        group.start_soon(lambda: work(2))
    assert sorted(done) == [1, 2]


async def test_task_group_cancel() -> None:
    started = asyncio.Event()
    finished = False

    async def hang() -> None:
        nonlocal finished
        started.set()
        await asyncio.sleep(1)
        finished = True

    async with AsyncioBackend().task_group() as group:
        group.start_soon(hang)
        await started.wait()
        group.cancel()
    assert not finished


async def test_task_group_propagates_failures() -> None:
    async def fail() -> None:
        raise ValueError('boom')

    with pytest.RaisesGroup(ValueError):
        async with AsyncioBackend().task_group() as group:
            group.start_soon(fail)
