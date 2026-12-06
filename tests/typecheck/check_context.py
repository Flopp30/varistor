import typing as t

import varistor.aio.testing
from varistor import aio, sync
from varistor._internal.context import Call
from varistor.sync.testing import FakeBackend
from varistor.testing import FakeClock

ctx = sync.Context(operation='op', call=Call(len, (), {}), backend=FakeBackend(FakeClock()))
t.assert_type(ctx.backend, sync.Backend)
ctx.deadline = 1.0  # type: ignore[attr-defined]

async_ctx = aio.Context(
    operation='op',
    call=Call(len, (), {}),
    backend=varistor.aio.testing.FakeBackend(FakeClock()),
)
t.assert_type(async_ctx.backend, aio.Backend)
t.assert_type(async_ctx.deadline, float | None)

sync.Context(
    operation='op',
    call=Call(len, (), {}),
    backend=varistor.aio.testing.FakeBackend(FakeClock()),  # type: ignore[arg-type]
)


def operation(any_ctx: sync.Context | aio.Context) -> str:
    return f'{any_ctx.operation}:{any_ctx.attempt}'  # shared fields need no narrowing
