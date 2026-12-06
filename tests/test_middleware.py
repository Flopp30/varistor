import typing as t
from collections.abc import Awaitable, Callable

import pytest

from tests.factories import make_async_ctx, make_ctx
from varistor import aio, sync
from varistor._internal.chain import overridden

SYNC_POINTS = [
    'operation',
    'attempt',
    'call',
    'fallback',
    'cache',
    'retry',
    'circuit_breaker',
    'rate_limiter',
    'bulkhead',
]
ASYNC_ONLY = ['total_attempts_timeout', 'hedge', 'attempt_timeout']


@pytest.mark.parametrize('point', SYNC_POINTS)
def test_sync_points_pass_through(point: str) -> None:
    method = getattr(sync.Middleware(), point)
    assert method(make_ctx(), lambda ctx: 'result') == 'result'


@pytest.mark.parametrize('point', SYNC_POINTS + ASYNC_ONLY)
async def test_async_points_pass_through(point: str) -> None:
    async def call_next(ctx: aio.Context) -> str:
        return 'result'

    method = getattr(aio.Middleware(), point)
    assert await method(make_ctx(), call_next) == 'result'


@pytest.mark.parametrize('point', ASYNC_ONLY)
def test_sync_middleware_has_no_async_only_points(point: str) -> None:
    assert not hasattr(sync.Middleware, point)


class Tracing(sync.Middleware):
    def operation(self, ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        return call_next(ctx)


class Inherited(Tracing):
    pass


class Metrics(sync.Middleware):
    def attempt(self, ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        return call_next(ctx)


def test_overridden_keeps_declaration_order() -> None:
    first, second, metrics = Tracing(), Inherited(), Metrics()
    hooks = overridden([first, metrics, second], sync.Middleware, 'operation')
    assert hooks == [first.operation, second.operation]
    assert overridden([first, metrics, second], sync.Middleware, 'call') == []


class AsyncTracing(aio.Middleware):
    async def hedge(
        self,
        ctx: aio.Context,
        call_next: Callable[[aio.Context], Awaitable[t.Any]],
    ) -> t.Any:
        return await call_next(ctx)


def test_overridden_async() -> None:
    tracing = AsyncTracing()
    assert overridden([tracing], aio.Middleware, 'hedge') == [tracing.hedge]
    assert overridden([tracing], aio.Middleware, 'operation') == []


async def test_middleware_can_change_arguments() -> None:
    class Inject(aio.Middleware):
        async def call(
            self,
            ctx: aio.Context,
            call_next: Callable[[aio.Context], Awaitable[t.Any]],
        ) -> t.Any:
            ctx.call.kwargs['token'] = 'secret'
            return await call_next(ctx)

    ctx = make_async_ctx(dict)

    async def call_next(ctx: aio.Context) -> t.Any:
        return ctx.call.fn(*ctx.call.args, **ctx.call.kwargs)

    assert await Inject().call(ctx, call_next) == {'token': 'secret'}
