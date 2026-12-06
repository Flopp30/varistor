"""Hedge runs on real asyncio time: the fake backend does not order concurrent sleeps.

A slow branch waits for an event nobody sets, so the tests do not depend on exact delays;
`asyncio.timeout(5)` turns a hang into a failure.
"""

import asyncio
import typing as t
from collections.abc import Awaitable, Callable

import pytest

from varistor import aio
from varistor.errors import Permanent
from varistor.events import Event, Events, HedgeStarted
from varistor.strategies import on_result

SHORT = 0.01  # seconds before an extra branch starts
LONG = 60  # a delay the test never waits for


class Branches:
    """Test function whose `n`-th call plays the `n`-th step.

    A step is a value to return, an exception to raise, or `HANG` to wait until cancelled.
    """

    HANG: t.Final = object()

    def __init__(self, *steps: t.Any) -> None:
        self.steps = steps
        self.calls = 0
        self.cancelled = 0

    async def __call__(self) -> t.Any:
        step = self.steps[self.calls]
        self.calls += 1
        if step is Branches.HANG:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.cancelled += 1
                raise
        if isinstance(step, BaseException):
            raise step
        return step


HANG = Branches.HANG


async def run(hedge: aio.Hedge, fn: Callable[[], Awaitable[t.Any]], **kwargs: t.Any) -> t.Any:
    async def call() -> t.Any:
        return await fn()

    async with asyncio.timeout(5):
        return await aio.Pipeline(hedge=hedge, **kwargs).call(call)


async def test_fast_answer_starts_no_extra_branch() -> None:
    fn = Branches('ok')
    assert await run(aio.Hedge(LONG), fn) == 'ok'
    assert fn.calls == 1


async def test_slow_branch_is_hedged_and_cancelled() -> None:
    fn = Branches(HANG, 'fast')
    assert await run(aio.Hedge(SHORT), fn) == 'fast'
    assert (fn.calls, fn.cancelled) == (2, 1)


async def test_lost_branch_starts_the_next_at_once() -> None:
    fn = Branches(ConnectionError(), 'ok')
    assert await run(aio.Hedge(LONG), fn) == 'ok'
    assert fn.calls == 2


async def test_unmatched_exception_wins() -> None:
    fn = Branches(HANG, ValueError('bug'), 'never')
    with pytest.raises(ValueError, match='bug'):
        await run(aio.Hedge(SHORT, max_extra=2, on=ConnectionError), fn)
    assert (fn.calls, fn.cancelled) == (2, 1)


async def test_permanent_wins() -> None:
    fn = Branches(Permanent(ConnectionError()), 'never')
    with pytest.raises(ConnectionError):
        await run(aio.Hedge(LONG), fn)
    assert fn.calls == 1


async def test_all_lost_raises_the_last_exception() -> None:
    last = ConnectionError('last')
    fn = Branches(ConnectionError('first'), ConnectionError('second'), last)
    with pytest.raises(ConnectionError) as info:
        await run(aio.Hedge(LONG, max_extra=2), fn)
    assert info.value is last


async def test_all_lost_returns_the_last_result() -> None:
    fn = Branches(None, None)
    assert await run(aio.Hedge(LONG, on=on_result(lambda r: r is None)), fn) is None
    assert fn.calls == 2


async def test_a_branch_ending_after_the_winner_is_ignored() -> None:
    calls: list[int] = []

    async def fn() -> str:
        calls.append(len(calls))
        if len(calls) == 2:
            return 'winner'
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return 'late'  # ignores the cancellation
        return 'never'

    assert await run(aio.Hedge(SHORT), fn) == 'winner'


async def test_branches_get_their_own_context() -> None:
    seen: list[aio.Context] = []

    class Record(aio.Middleware):
        async def call(
            self,
            ctx: aio.Context,
            call_next: Callable[[aio.Context], Awaitable[t.Any]],
        ) -> t.Any:
            seen.append(ctx)
            ctx.items['branch'] = len(seen)
            return await call_next(ctx)

    fn = Branches(HANG, 'ok')
    assert await run(aio.Hedge(SHORT), fn, middleware=[Record()]) == 'ok'
    first, second = seen
    assert first is not second
    assert (first.items, second.items) == ({'branch': 1}, {'branch': 2})


async def test_event() -> None:
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    log: list[int] = []

    def on_hedge(event: HedgeStarted) -> None:
        log.append(event.branch)

    fn = Branches(HANG, HANG, 'ok')
    hedge = aio.Hedge(SHORT, max_extra=2, on_hedge=on_hedge)
    assert await run(hedge, fn, events=events) == 'ok'
    assert log == [1, 2]
    assert [(e.policy, e.branch) for e in received if isinstance(e, HedgeStarted)] == [
        ('hedge', 1),
        ('hedge', 2),
    ]


async def test_decorator() -> None:
    fn = Branches(HANG, 'ok')

    @aio.Hedge(SHORT)
    async def call() -> t.Any:
        return await fn()

    async with asyncio.timeout(5):
        assert await call() == 'ok'
    with pytest.raises(TypeError, match=r'use varistor\.sync'):
        aio.Hedge(SHORT)(lambda: None)


def test_validation() -> None:
    with pytest.raises(ValueError, match='delay'):
        aio.Hedge(-1)
    with pytest.raises(ValueError, match='max_extra'):
        aio.Hedge(1, max_extra=0)


def test_repr() -> None:
    hedge = aio.Hedge(0.1, max_extra=2, on=ConnectionError)
    assert repr(hedge) == 'Hedge(0.1, max_extra=2, on=on(ConnectionError))'
