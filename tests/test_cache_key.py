import dataclasses
import datetime as dt
import enum
import inspect
import typing as t
import uuid
from collections.abc import Callable

import pytest

from tests.factories import make_fake_backend
from varistor import sync
from varistor._internal.cache_key import CacheKey
from varistor._internal.context import Call


class Color(enum.Enum):
    RED = 1


class Shade(enum.Enum):
    RED = 1


@dataclasses.dataclass
class Point:
    x: int
    y: int
    label: str = dataclasses.field(default='', compare=False)


@dataclasses.dataclass
class Vector:
    x: int
    y: int


class Pair(t.NamedTuple):
    x: int
    y: int


class Opaque:
    pass


class User:
    def __init__(self, region: str) -> None:
        self.region = region


def ctx_for(fn: Callable[..., t.Any], *args: t.Any, **kwargs: t.Any) -> sync.Context:
    return sync.Context(operation='op', call=Call(fn, args, kwargs), backend=make_fake_backend())


def fetch(user_id: t.Any, page: t.Any = 1) -> t.Any:
    return user_id, page


def auto(*args: t.Any, serializer: t.Any = None, **kwargs: t.Any) -> str:
    return CacheKey[sync.Context](None, serializer)(ctx_for(fetch, *args, **kwargs))


def test_auto_key_names_the_operation() -> None:
    key = auto(42)
    assert key.startswith('cache:op:')
    assert len(key) == len('cache:op:') + 32


def test_auto_key_binds_arguments_by_name() -> None:
    assert auto(42) == auto(user_id=42) == auto(42, page=1) == auto(42, 1)
    assert auto(42) != auto(42, page=2)


@pytest.mark.parametrize(
    ('first', 'second'),
    [
        (1, True),
        (1, 1.0),
        (1, '1'),
        ('a', b'a'),
        ([1], (1,)),
        ([1, 2], [2, 1]),
        (Color.RED, Shade.RED),
        (dt.date(2026, 1, 1), dt.datetime(2026, 1, 1)),
        (None, 'None'),
        (Point(1, 2), Vector(1, 2)),
        (Point(1, 2), Point(2, 1)),
        (Pair(1, 2), (1, 2)),
        ({'a': 1}, [['a', 1]]),
    ],
)
def test_auto_key_tells_types_apart(first: t.Any, second: t.Any) -> None:
    assert auto(first) != auto(second)


def test_auto_key_does_not_depend_on_order_in_sets_and_dicts() -> None:
    assert auto({3, 1, 2}) == auto(frozenset({2, 3, 1}))
    assert auto({'b': 1, 'a': 2}) == auto({'a': 2, 'b': 1})


def test_auto_key_supported_values() -> None:
    value = [
        None,
        True,
        10**30,
        0.1,
        'text',
        b'\x00',
        Color.RED,
        uuid.UUID(int=1),
        dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        dt.date(2026, 1, 1),
        (1, {2}),
        {'nested': [1]},
    ]
    assert auto(value) == auto(list(value))


def test_auto_key_takes_dataclasses_and_named_tuples_by_fields() -> None:
    assert auto(Point(1, 2, label='a')) == auto(Point(1, 2, label='b'))  # compared fields only
    assert auto(Pair(1, 2)) == auto(Pair(x=1, y=2))
    with pytest.raises(TypeError, match='Opaque'):
        auto(Vector(1, Opaque()))  # type: ignore[arg-type]
    with pytest.raises(TypeError, match='type'):
        auto(Point)  # a dataclass itself is not a value


def test_key_serializer_takes_other_values() -> None:
    def serialize(value: t.Any) -> t.Any:
        return vars(value)

    first, second = Opaque(), Opaque()
    first.x = second.x = 1  # type: ignore[attr-defined]
    assert auto([first], serializer=serialize) == auto([second], serializer=serialize)
    assert auto([first], serializer=serialize) != auto({'x': 1}, serializer=serialize)
    assert auto(Point(1, 2), serializer=serialize) == auto(Point(1, 2))  # known types first


def test_key_serializer_must_change_the_type() -> None:
    with pytest.raises(TypeError, match="returned Opaque for Opaque in argument 'user_id'"):
        auto(Opaque(), serializer=lambda value: value)


def test_key_serializer_needs_the_automatic_key() -> None:
    with pytest.raises(ValueError, match='only to the automatic key'):
        CacheKey[sync.Context]('{user_id}', vars)


def test_auto_key_rejects_other_values() -> None:
    with pytest.raises(
        TypeError,
        match=r"Opaque in argument 'user_id'; pass key= or key_serializer=",
    ):
        auto([Opaque()])


def test_template_key() -> None:
    def get(user: User, user_id: int) -> t.Any:
        return user, user_id

    key = CacheKey[sync.Context]('user:{user_id}:{user.region}:v1')
    key.check(inspect.signature(get))
    assert key(ctx_for(get, User('eu'), 42)) == 'cache:op:user:42:eu:v1'


def test_template_checks_names_against_the_signature() -> None:
    key = CacheKey[sync.Context]('{user_id}:{missing}:{other[0]}')
    with pytest.raises(ValueError, match='uses missing, other'):
        key.check(inspect.signature(fetch))


@pytest.mark.parametrize('template', ['{}', '{0}', '{.x}'])
def test_template_needs_named_fields(template: str) -> None:
    with pytest.raises(ValueError, match='must name its fields'):
        CacheKey[sync.Context](template)


def test_template_rejects_values_without_str() -> None:
    key = CacheKey[sync.Context]('{user_id}')
    with pytest.raises(TypeError, match='Opaque has no readable str'):
        key(ctx_for(fetch, Opaque()))


def test_function_key_is_taken_as_is() -> None:
    key = CacheKey[sync.Context](lambda ctx: f'user:{ctx.call.arguments["user_id"]}')
    key.check(inspect.signature(fetch))  # nothing to check
    assert key(ctx_for(fetch, 42)) == 'cache:user:42'


def test_function_key_must_return_str() -> None:
    key = CacheKey[sync.Context](lambda _ctx: 42)  # type: ignore[arg-type,return-value]
    with pytest.raises(TypeError, match='must return str, got int'):
        key(ctx_for(fetch, 1))


def test_repr() -> None:
    assert repr(CacheKey(None)) == 'auto'
    assert repr(CacheKey('{user_id}')) == "'{user_id}'"
