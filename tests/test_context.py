import inspect

import pytest

from tests.factories import make_async_fake_backend, make_ctx, make_fake_backend
from varistor import aio, sync
from varistor._internal.context import Call


def greet(name: str, greeting: str = 'hello', *rest: int, loud: bool = False) -> str:
    return f'{greeting} {name}'


def test_arguments_include_defaults() -> None:
    call = Call(greet, ('ann',), {}, inspect.signature(greet))
    assert call.arguments == {'name': 'ann', 'greeting': 'hello', 'rest': (), 'loud': False}


def test_arguments_follow_changes() -> None:
    call = Call(greet, ('ann',), {})
    call.kwargs['loud'] = True
    call.args = ('bob', 'hi', 1, 2)
    assert call.arguments == {'name': 'bob', 'greeting': 'hi', 'rest': (1, 2), 'loud': True}


def test_arguments_report_bad_calls() -> None:
    call = Call(greet, (), {'unknown': 1})
    with pytest.raises(TypeError):
        _ = call.arguments


def test_repr() -> None:
    assert repr(Call(greet, ('ann',), {'loud': True})) == (
        "Call(greet, args=('ann',), kwargs={'loud': True})"
    )


def test_context_defaults_and_mutation() -> None:
    ctx = sync.Context(
        operation='app.greet',
        call=Call(greet, ('ann',), {}),
        backend=make_fake_backend(),
    )
    assert (ctx.attempt, ctx.events, ctx.items) == (1, None, {})

    ctx.attempt += 1
    ctx.items['token'] = 't'
    assert ctx.attempt == 2
    assert ctx.items == {'token': 't'}


def test_async_context_has_deadline() -> None:
    ctx = aio.Context(
        operation='app.greet',
        call=Call(greet, ('ann',), {}),
        backend=make_async_fake_backend(),
    )
    assert ctx.deadline is None
    assert not hasattr(make_ctx(), 'deadline')


def test_fork_gets_its_own_call_and_items() -> None:
    ctx = aio.Context(
        operation='app.greet',
        call=Call(greet, ('ann',), {'loud': True}),
        backend=make_async_fake_backend(),
        attempt=2,
        deadline=5,
    )
    ctx.items['token'] = 't'
    fork = ctx.fork()
    fork.items['branch'] = 1
    fork.call.kwargs['loud'] = False
    assert (fork.operation, fork.attempt, fork.deadline, fork.backend) == (
        'app.greet',
        2,
        5,
        ctx.backend,
    )
    assert ctx.items == {'token': 't'}
    assert ctx.call.kwargs == {'loud': True}
    assert fork.call.arguments == {'name': 'ann', 'greeting': 'hello', 'rest': (), 'loud': False}


def test_contexts_do_not_share_items() -> None:
    backend = make_fake_backend()
    first = sync.Context(operation='a', call=Call(greet, (), {}), backend=backend)
    second = sync.Context(operation='b', call=Call(greet, (), {}), backend=backend)
    first.items['x'] = 1
    assert second.items == {}
