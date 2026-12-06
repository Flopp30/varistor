import inspect
import typing as t
from collections.abc import Awaitable, Callable

import pytest

from tests.factories import Script, make_async_fake_backend, make_fake_backend
from varistor import aio, sync
from varistor.errors import Permanent
from varistor.events import Event, Events, RetryAttempted, RetryExhausted
from varistor.strategies import backoff, rate
from varistor.testing import FakeClock

ONE_SECOND = backoff.constant(1)


class Points(sync.Middleware):
    """Records which middleware points a call passes through."""

    def __init__(self) -> None:
        self.log: list[str] = []

    def operation(self, ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        self.log.append('operation')
        return call_next(ctx)

    def retry(self, ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        self.log.append('retry')
        return call_next(ctx)

    def attempt(self, ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        self.log.append(f'attempt {ctx.attempt}')
        return call_next(ctx)

    def call(self, ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        self.log.append('call')
        return call_next(ctx)


class AsyncPoints(aio.Middleware):
    def __init__(self) -> None:
        self.log: list[str] = []

    async def attempt(
        self,
        ctx: aio.Context,
        call_next: Callable[[aio.Context], Awaitable[t.Any]],
    ) -> t.Any:
        self.log.append(f'attempt {ctx.attempt}')
        return await call_next(ctx)


def test_without_slots_calls_the_function() -> None:
    assert sync.Pipeline().call(lambda x: x + 1, 1) == 2


def test_retry_slot() -> None:
    clock = FakeClock()
    script = Script(ConnectionError(), 'ok')
    pipeline = sync.Pipeline(retry=sync.Retry(backoff=ONE_SECOND), backend=make_fake_backend(clock))

    @pipeline
    def fetch(url: str) -> str:
        return f'{script()} {url}'

    assert fetch('a') == 'ok a'
    assert script.calls == 2
    assert clock.now() == 1


def test_middleware_points_around_retry() -> None:
    points = Points()
    script = Script(ConnectionError(), 'ok')
    pipeline = sync.Pipeline(
        retry=sync.Retry(backoff=ONE_SECOND),
        middleware=[points],
        backend=make_fake_backend(),
    )
    assert pipeline.call(lambda: script()) == 'ok'
    assert points.log == ['operation', 'retry', 'attempt 1', 'call', 'attempt 2', 'call']


def test_attempt_point_without_retry() -> None:
    points = Points()
    sync.Pipeline(middleware=[points]).call(lambda: None)
    assert points.log == ['operation', 'attempt 1', 'call']


def test_events_reach_the_pipeline_container() -> None:
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    pipeline = sync.Pipeline(
        retry=sync.Retry(attempts=2, backoff=ONE_SECOND),
        backend=make_fake_backend(),
        events=events,
    )

    def fetch() -> None:
        raise ConnectionError

    with pytest.raises(ConnectionError):
        pipeline.call(fetch)
    assert [type(e) for e in received] == [RetryAttempted, RetryExhausted]
    assert received[0].operation == f'{__name__}.{fetch.__qualname__}'


def test_permanent_leaves_unwrapped() -> None:
    inner = ConnectionError()

    def fetch() -> None:
        raise Permanent(inner)

    with pytest.raises(ConnectionError) as info:
        sync.Pipeline(retry=sync.Retry()).call(fetch)
    assert info.value is inner


def test_rejects_async_middleware() -> None:
    with pytest.raises(TypeError, match=r'expects varistor\.sync\.Middleware'):
        sync.Pipeline(middleware=[AsyncPoints()])  # type: ignore[list-item]


def test_rejects_async_function() -> None:
    async def fetch() -> None:
        pass

    with pytest.raises(TypeError, match='is a coroutine function'):
        sync.Pipeline()(fetch)


async def test_async_retry_slot() -> None:
    clock = FakeClock()
    script = Script(ConnectionError(), 'ok')
    pipeline = aio.Pipeline(
        retry=aio.Retry(backoff=ONE_SECOND),
        backend=make_async_fake_backend(clock),
    )

    @pipeline
    async def fetch(url: str) -> str:
        return f'{script()} {url}'

    assert inspect.iscoroutinefunction(fetch)
    assert await fetch('a') == 'ok a'
    assert script.calls == 2
    assert clock.now() == 1


async def test_async_call_and_middleware() -> None:
    points = AsyncPoints()
    script = Script(ConnectionError(), 'ok')
    pipeline = aio.Pipeline(
        retry=aio.Retry(backoff=ONE_SECOND),
        middleware=[points],
        backend=make_async_fake_backend(),
    )

    async def fetch() -> str:
        return str(script())

    assert await pipeline.call(fetch) == 'ok'
    assert points.log == ['attempt 1', 'attempt 2']


async def test_async_hedge_slot_sits_between_breaker_and_limiter() -> None:
    log: list[str] = []

    class Slots(aio.Middleware):
        async def circuit_breaker(
            self,
            ctx: aio.Context,
            call_next: Callable[[aio.Context], Awaitable[t.Any]],
        ) -> t.Any:
            log.append('circuit_breaker')
            return await call_next(ctx)

        async def hedge(
            self,
            ctx: aio.Context,
            call_next: Callable[[aio.Context], Awaitable[t.Any]],
        ) -> t.Any:
            log.append('hedge')
            return await call_next(ctx)

        async def rate_limiter(
            self,
            ctx: aio.Context,
            call_next: Callable[[aio.Context], Awaitable[t.Any]],
        ) -> t.Any:
            log.append('rate_limiter')
            return await call_next(ctx)

    pipeline = aio.Pipeline(
        rate_limiter=aio.RateLimiter(rate.token_bucket(10, per=1)),
        hedge=aio.Hedge(60),
        circuit_breaker=aio.CircuitBreaker('api'),
        middleware=[Slots()],
        backend=make_async_fake_backend(),
    )

    async def fetch() -> str:
        return 'ok'

    assert await pipeline.call(fetch) == 'ok'
    assert log == ['circuit_breaker', 'hedge', 'rate_limiter']


def test_async_rejects_sync_middleware() -> None:
    with pytest.raises(TypeError, match=r'expects varistor\.aio\.Middleware'):
        aio.Pipeline(middleware=[Points()])  # type: ignore[list-item]


def test_async_rejects_sync_function() -> None:
    with pytest.raises(TypeError, match='is not a coroutine function'):
        aio.Pipeline()(lambda: None)


class Operations(sync.Middleware):
    def __init__(self) -> None:
        self.seen: list[str] = []

    def operation(self, ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        self.seen.append(ctx.operation)
        return call_next(ctx)


class AsyncOperations(aio.Middleware):
    def __init__(self) -> None:
        self.seen: list[str] = []

    async def operation(
        self,
        ctx: aio.Context,
        call_next: Callable[[aio.Context], Awaitable[t.Any]],
    ) -> t.Any:
        self.seen.append(ctx.operation)
        return await call_next(ctx)


def test_named_pipeline_names_its_calls() -> None:
    operations = Operations()
    pipeline = sync.Pipeline(middleware=[operations], backend=make_fake_backend())

    def fetch(order_id: int) -> int:
        return order_id

    assert pipeline.named('orders.fetch')(fetch)(1) == 1
    assert pipeline.named('orders.get').call(fetch, 2) == 2
    assert pipeline.call(fetch, 3) == 3  # the pipeline itself keeps the default name
    assert operations.seen == ['orders.fetch', 'orders.get', f'{__name__}.{fetch.__qualname__}']


async def test_async_named_pipeline_names_its_calls() -> None:
    operations = AsyncOperations()
    pipeline = aio.Pipeline(middleware=[operations], backend=make_async_fake_backend())

    async def fetch(order_id: int) -> int:
        return order_id

    assert await pipeline.named('orders.fetch')(fetch)(1) == 1
    assert await pipeline.named('orders.get').call(fetch, 2) == 2
    assert await pipeline.call(fetch, 3) == 3
    assert operations.seen == ['orders.fetch', 'orders.get', f'{__name__}.{fetch.__qualname__}']


def test_named_pipeline_invalidates_its_cached_calls() -> None:
    orders = sync.Pipeline(cache=sync.Cache(), backend=make_fake_backend()).named('orders')
    calls = []

    def fetch(order_id: int) -> int:
        calls.append(order_id)
        return order_id

    assert orders.call(fetch, 1) == 1
    assert orders.call(fetch, 1) == 1
    assert calls == [1]
    orders.invalidate(fetch, 1)
    assert orders.call(fetch, 1) == 1
    assert calls == [1, 1]
    with pytest.raises(TypeError, match='the pipeline has no cache'):
        sync.Pipeline().invalidate(fetch, 1)


async def test_async_named_pipeline_invalidates_its_cached_calls() -> None:
    orders = aio.Pipeline(cache=aio.Cache(), backend=make_async_fake_backend()).named('orders')
    calls = []

    async def fetch(order_id: int) -> int:
        calls.append(order_id)
        return order_id

    assert await orders.call(fetch, 1) == 1
    assert await orders.call(fetch, 1) == 1
    await orders.invalidate(fetch, 1)
    assert await orders.call(fetch, 1) == 1
    assert calls == [1, 1]
    with pytest.raises(TypeError, match='the pipeline has no cache'):
        await aio.Pipeline().invalidate(fetch, 1)
