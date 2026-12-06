import asyncio
import threading
import time
import typing as t
from collections.abc import Callable

import pytest

from varistor import aio, sync
from varistor.errors import VaristorBulkheadFullError
from varistor.events import CallRejected, Event, Events


class Gate:
    """Calls wait inside until the test opens the gate."""

    def __init__(self) -> None:
        self.entered = threading.Semaphore(0)
        self.opened = threading.Event()

    def pass_through(self) -> str:
        self.entered.release()
        assert self.opened.wait(5)
        return 'ok'

    def wait_entered(self, calls: int) -> None:
        for _ in range(calls):
            assert self.entered.acquire(timeout=5)


def start(fn: Callable[[], t.Any]) -> threading.Thread:
    thread = threading.Thread(target=fn, daemon=True)
    thread.start()
    return thread


def test_limits_concurrent_calls() -> None:
    gate = Gate()

    @sync.Bulkhead(2)
    def work() -> str:
        return gate.pass_through()

    threads = [start(work) for _ in range(2)]
    gate.wait_entered(2)
    with pytest.raises(VaristorBulkheadFullError):
        work()
    gate.opened.set()
    for thread in threads:
        thread.join(5)
    assert work() == 'ok'


def test_queued_call_runs_when_a_slot_frees() -> None:
    gate = Gate()
    results: list[str] = []

    @sync.Bulkhead(1, max_queue=1)
    def work() -> None:
        results.append(gate.pass_through())

    first = start(work)
    gate.wait_entered(1)
    second = start(work)
    time.sleep(0.05)  # let the second call reach the queue
    gate.opened.set()
    first.join(5)
    second.join(5)
    assert results == ['ok', 'ok']


def test_max_wait() -> None:
    gate = Gate()

    @sync.Bulkhead(1, max_queue=1, max_wait=0.01)
    def work() -> str:
        return gate.pass_through()

    thread = start(work)
    gate.wait_entered(1)
    with pytest.raises(VaristorBulkheadFullError):
        work()
    gate.opened.set()
    thread.join(5)


def test_slot_is_released_after_an_exception() -> None:
    @sync.Bulkhead(1)
    def work(fail: bool) -> str:
        if fail:
            raise ConnectionError
        return 'ok'

    with pytest.raises(ConnectionError):
        work(True)
    assert work(False) == 'ok'


def test_rejection_event() -> None:
    gate = Gate()
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    log: list[str] = []
    bulkhead = sync.Bulkhead(1, on_reject=lambda e: log.append('on_reject'))
    pipeline = sync.Pipeline(bulkhead=bulkhead, events=events)

    def work() -> str:
        return gate.pass_through()

    thread = start(lambda: pipeline.call(work))
    gate.wait_entered(1)
    with pytest.raises(VaristorBulkheadFullError):
        pipeline.call(work)
    gate.opened.set()
    thread.join(5)
    assert log == ['on_reject']
    [event] = received
    assert isinstance(event, CallRejected)
    assert (event.policy, event.reason) == ('bulkhead', 'bulkhead_full')


async def test_async_limits_concurrent_calls() -> None:
    opened = asyncio.Event()

    @aio.Bulkhead(2)
    async def work() -> str:
        await opened.wait()
        return 'ok'

    tasks = [asyncio.create_task(work()) for _ in range(2)]
    await asyncio.sleep(0)
    with pytest.raises(VaristorBulkheadFullError):
        await work()
    opened.set()
    assert await asyncio.gather(*tasks) == ['ok', 'ok']


async def test_async_queue() -> None:
    opened = asyncio.Event()

    @aio.Bulkhead(1, max_queue=1)
    async def work() -> str:
        await opened.wait()
        return 'ok'

    first = asyncio.create_task(work())
    await asyncio.sleep(0)
    second = asyncio.create_task(work())
    await asyncio.sleep(0)
    with pytest.raises(VaristorBulkheadFullError):
        await work()
    opened.set()
    assert [await first, await second] == ['ok', 'ok']


async def test_async_max_wait() -> None:
    opened = asyncio.Event()

    @aio.Bulkhead(1, max_queue=1, max_wait=0.01)
    async def work() -> str:
        await opened.wait()
        return 'ok'

    first = asyncio.create_task(work())
    await asyncio.sleep(0)
    with pytest.raises(VaristorBulkheadFullError):
        await work()
    opened.set()
    assert await first == 'ok'


async def test_async_slot_is_released_after_an_exception() -> None:
    pipeline = aio.Pipeline(bulkhead=aio.Bulkhead(1))

    async def fail() -> None:
        raise ConnectionError

    async def work() -> str:
        return 'ok'

    with pytest.raises(ConnectionError):
        await pipeline.call(fail)
    assert await pipeline.call(work) == 'ok'


def test_mode_mismatch() -> None:
    with pytest.raises(TypeError, match=r'varistor\.sync needs varistor\.sync\.Bulkhead'):
        sync.Pipeline(bulkhead=aio.Bulkhead(1))  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=r'varistor\.aio needs varistor\.aio\.Bulkhead'):
        aio.Pipeline(bulkhead=sync.Bulkhead(1))  # type: ignore[arg-type]

    async def work_async() -> None:
        pass

    with pytest.raises(TypeError, match=r'use varistor\.aio'):
        sync.Bulkhead(1)(work_async)
    with pytest.raises(TypeError, match=r'use varistor\.sync'):
        aio.Bulkhead(1)(lambda: None)


def test_validation() -> None:
    with pytest.raises(ValueError, match='max_concurrent'):
        sync.Bulkhead(0)
    with pytest.raises(ValueError, match='max_queue'):
        aio.Bulkhead(1, max_queue=-1)
    with pytest.raises(ValueError, match='max_wait'):
        sync.Bulkhead(1, max_wait=-1)


def test_repr() -> None:
    assert repr(aio.Bulkhead(2, max_queue=5)) == 'Bulkhead(2, max_queue=5, max_wait=None)'
