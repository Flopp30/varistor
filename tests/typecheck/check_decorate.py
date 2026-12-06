import typing as t
from collections.abc import Awaitable, Callable

import varistor.aio.decorate
import varistor.aio.testing
from varistor import aio, sync
from varistor.sync.decorate import decorate
from varistor.sync.testing import FakeBackend
from varistor.testing import FakeClock


def passthrough(ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
    return call_next(ctx)


async def passthrough_async(
    ctx: aio.Context,
    call_next: Callable[[aio.Context], Awaitable[t.Any]],
) -> t.Any:
    return await call_next(ctx)


def greet(name: str, *, loud: bool = False) -> str:
    return name.upper() if loud else name


async def greet_async(name: str, *, loud: bool = False) -> str:
    return name.upper() if loud else name


wrapped = decorate(greet, passthrough, backend=FakeBackend(FakeClock()))
t.assert_type(wrapped('ann', loud=True), str)
wrapped(1)  # type: ignore[arg-type]
wrapped('ann', quiet=True)  # type: ignore[call-arg]


async def use() -> None:
    wrapped_async = varistor.aio.decorate.decorate(
        greet_async,
        passthrough_async,
        backend=varistor.aio.testing.FakeBackend(FakeClock()),
    )
    t.assert_type(await wrapped_async('ann', loud=True), str)
    await wrapped_async(1)  # type: ignore[arg-type]


varistor.aio.decorate.decorate(
    greet_async,
    passthrough_async,
    backend=FakeBackend(FakeClock()),  # type: ignore[arg-type]
)
varistor.aio.decorate.decorate(
    greet_async,
    passthrough,  # type: ignore[arg-type]
    backend=varistor.aio.testing.FakeBackend(FakeClock()),
)
decorate(greet, passthrough_async, backend=FakeBackend(FakeClock()))  # type: ignore[arg-type]
