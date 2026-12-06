import typing as t
from collections.abc import Awaitable, Callable

from tests.factories import make_async_ctx, make_ctx
from varistor import aio, sync
from varistor._internal.chain import Handler, assemble

SLOTS = ['fallback', 'cache', 'retry', 'circuit_breaker', 'rate_limiter', 'bulkhead']


class Recorder:
    def __init__(self) -> None:
        self.log: list[str] = []

    def layer(self, label: str) -> Handler[sync.Context]:
        def handler(ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
            self.log.append(f'enter {label}')
            result = call_next(ctx)
            self.log.append(f'exit {label}')
            return result

        return handler

    def twice(self, label: str) -> Handler[sync.Context]:
        def handler(ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
            self.log.append(label)
            call_next(ctx)
            return call_next(ctx)

        return handler

    def terminal(self, _ctx: sync.Context) -> str:
        self.log.append('fn')
        return 'result'


class Tracing(sync.Middleware):
    def __init__(self, recorder: Recorder, label: str) -> None:
        self.recorder = recorder
        self.label = label

    def _log(
        self,
        point: str,
        ctx: sync.Context,
        call_next: Callable[[sync.Context], t.Any],
    ) -> t.Any:
        return self.recorder.layer(f'{self.label}.{point}')(ctx, call_next)

    def operation(self, ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        return self._log('operation', ctx, call_next)

    def attempt(self, ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        return self._log('attempt', ctx, call_next)

    def call(self, ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        return self._log('call', ctx, call_next)

    def cache(self, ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        return self._log('cache', ctx, call_next)

    def circuit_breaker(
        self,
        ctx: sync.Context,
        call_next: Callable[[sync.Context], t.Any],
    ) -> t.Any:
        return self._log('circuit_breaker', ctx, call_next)


def slots(**filled: Handler[sync.Context]) -> list[tuple[str, Handler[sync.Context] | None]]:
    return [(name, filled.get(name)) for name in SLOTS]


def test_canonical_order() -> None:
    rec = Recorder()
    step = assemble(
        slots(cache=rec.layer('cache'), retry=rec.layer('retry'), bulkhead=rec.layer('bulkhead')),
        [Tracing(rec, 'a'), Tracing(rec, 'b')],
        sync.Middleware,
    )
    assert step(make_ctx(), rec.terminal) == 'result'
    enters = [entry.removeprefix('enter ') for entry in rec.log if entry.startswith('enter')]
    assert enters == [
        'a.operation',
        'b.operation',
        'a.cache',
        'b.cache',
        'cache',
        'retry',
        'a.attempt',
        'b.attempt',
        'bulkhead',
        'a.call',
        'b.call',
    ]
    assert rec.log[len(enters)] == 'fn'
    assert rec.log[-1] == 'exit a.operation'


def test_empty_slots_skip_their_points() -> None:
    rec = Recorder()
    step = assemble(slots(), [Tracing(rec, 'a')], sync.Middleware)
    step(make_ctx(), rec.terminal)
    assert rec.log == [
        'enter a.operation',
        'enter a.attempt',
        'enter a.call',
        'fn',
        'exit a.call',
        'exit a.attempt',
        'exit a.operation',
    ]


def test_attempt_and_call_on_each_attempt() -> None:
    rec = Recorder()
    step = assemble(slots(retry=rec.twice('retry')), [Tracing(rec, 'a')], sync.Middleware)
    step(make_ctx(), rec.terminal)
    assert rec.log.count('enter a.operation') == 1
    assert rec.log.count('enter a.attempt') == 2
    assert rec.log.count('enter a.call') == 2
    assert rec.log.count('fn') == 2


def test_without_middleware_and_slots() -> None:
    rec = Recorder()
    step = assemble(slots(), [], sync.Middleware)
    assert step(make_ctx(), rec.terminal) == 'result'
    assert rec.log == ['fn']


def test_step_is_reusable() -> None:
    rec = Recorder()
    step = assemble(slots(retry=rec.layer('retry')), [], sync.Middleware)
    step(make_ctx(), rec.terminal)
    step(make_ctx(), rec.terminal)
    assert rec.log == ['enter retry', 'fn', 'exit retry'] * 2


class AsyncTracing(aio.Middleware):
    def __init__(self, log: list[str]) -> None:
        self.log = log

    async def attempt(
        self,
        ctx: aio.Context,
        call_next: Callable[[aio.Context], Awaitable[t.Any]],
    ) -> t.Any:
        self.log.append('attempt')
        return await call_next(ctx)

    async def hedge(
        self,
        ctx: aio.Context,
        call_next: Callable[[aio.Context], Awaitable[t.Any]],
    ) -> t.Any:
        self.log.append('mw.hedge')
        return await call_next(ctx)


async def test_async() -> None:
    log: list[str] = []

    async def hedge(
        ctx: aio.Context,
        call_next: Callable[[aio.Context], Awaitable[t.Any]],
    ) -> t.Any:
        log.append('hedge')
        return await call_next(ctx)

    async def terminal(_ctx: aio.Context) -> str:
        log.append('fn')
        return 'result'

    step = assemble(
        [('retry', None), ('circuit_breaker', None), ('hedge', hedge)],
        [AsyncTracing(log)],
        aio.Middleware,
    )
    context = make_async_ctx()
    assert await step(context, terminal) == 'result'
    assert log == ['attempt', 'mw.hedge', 'hedge', 'fn']
