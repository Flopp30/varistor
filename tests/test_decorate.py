import inspect
import typing as t
from collections.abc import Awaitable, Callable

import pytest

import varistor.aio.decorate
from tests.factories import make_async_fake_backend, make_fake_backend
from varistor import aio, sync
from varistor.errors import Permanent
from varistor.sync.decorate import decorate

P = t.ParamSpec('P')
R = t.TypeVar('R')


def passthrough(ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
    return call_next(ctx)


async def passthrough_async(
    ctx: aio.Context,
    call_next: Callable[[aio.Context], Awaitable[t.Any]],
) -> t.Any:
    return await call_next(ctx)


def greet(name: str, greeting: str = 'hello') -> str:
    """Greet someone."""
    return f'{greeting} {name}'


async def greet_async(name: str, greeting: str = 'hello') -> str:
    return f'{greeting} {name}'


def test_wraps_metadata() -> None:
    wrapped = decorate(greet, passthrough, backend=make_fake_backend())
    assert wrapped.__name__ == 'greet'
    assert wrapped.__doc__ == 'Greet someone.'
    assert wrapped.__wrapped__ is greet  # type: ignore[attr-defined]
    assert inspect.signature(wrapped) == inspect.signature(greet)
    assert wrapped('ann', greeting='hi') == 'hi ann'


async def test_async_stays_coroutine_function() -> None:
    wrapped = varistor.aio.decorate.decorate(
        greet_async,
        passthrough_async,
        backend=make_async_fake_backend(),
    )
    assert inspect.iscoroutinefunction(wrapped)
    assert await wrapped('ann') == 'hello ann'


def test_rejects_wrong_mode() -> None:
    with pytest.raises(TypeError):
        decorate(greet_async, passthrough, backend=make_fake_backend())
    with pytest.raises(TypeError):
        varistor.aio.decorate.decorate(greet, passthrough_async, backend=make_async_fake_backend())  # type: ignore[arg-type]


def test_context_per_call() -> None:
    seen: list[sync.Context] = []

    def record(ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        seen.append(ctx)
        return call_next(ctx)

    backend = make_fake_backend()
    wrapped = decorate(greet, record, backend=backend)
    wrapped('ann')
    wrapped('bob', 'hi')
    first, second = seen
    assert first is not second
    assert first.operation == f'{__name__}.greet'
    assert first.backend is backend
    assert second.call.arguments == {'name': 'bob', 'greeting': 'hi'}


def test_operation_override() -> None:
    seen: list[str] = []

    def record(ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        seen.append(ctx.operation)
        return call_next(ctx)

    decorate(greet, record, backend=make_fake_backend(), operation='greeting')('ann')
    assert seen == ['greeting']


def test_step_may_change_arguments() -> None:
    def inject(ctx: sync.Context, call_next: Callable[[sync.Context], t.Any]) -> t.Any:
        ctx.call.kwargs['greeting'] = 'hey'
        return call_next(ctx)

    assert decorate(greet, inject, backend=make_fake_backend())('ann') == 'hey ann'


def resilient(fn: Callable[P, R]) -> Callable[P, R]:
    return decorate(fn, passthrough, backend=make_fake_backend())


class Greeter:
    def __init__(self, greeting: str) -> None:
        self.greeting = greeting

    @resilient
    def greet(self, name: str) -> str:
        return f'{self.greeting} {name}'


def test_methods() -> None:
    assert Greeter('hi').greet('ann') == 'hi ann'


def test_permanent_is_unwrapped() -> None:
    error = ValueError('bad')

    def fail() -> str:
        raise Permanent(error)

    wrapped = decorate(fail, passthrough, backend=make_fake_backend())
    with pytest.raises(ValueError, match='bad') as info:
        wrapped()
    assert info.value is error
    assert info.value.__context__ is None


async def test_permanent_is_unwrapped_async() -> None:
    error = ValueError('bad')

    async def fail() -> str:
        raise Permanent(error)

    wrapped = varistor.aio.decorate.decorate(
        fail,
        passthrough_async,
        backend=make_async_fake_backend(),
    )
    with pytest.raises(ValueError, match='bad') as info:
        await wrapped()
    assert info.value is error
