"""Cache keys shared by both modes: automatic, template and function of the context."""

import dataclasses
import datetime as dt
import enum
import hashlib
import inspect
import json
import string
import typing as t
import uuid
from collections.abc import Callable, Mapping

from varistor._internal.context import BaseContext

__all__ = ['CacheKey', 'KeyLike', 'KeySerializer']

C = t.TypeVar('C', bound=BaseContext)

KeyLike = str | Callable[[C], str] | None

KeySerializer = Callable[[t.Any], t.Any]


class CacheKey(t.Generic[C]):
    """Storage key of a call without the storage prefix: `cache:{operation}:{key}`.

    A function key gives `cache:{key}`: the user owns it, the operation is not added.
    `serializer` takes the argument values of other types for the automatic key;
    `operation` replaces the operation of the call, so several functions share entries.
    """

    def __init__(
        self,
        key: KeyLike[C],
        serializer: KeySerializer | None = None,
        operation: str | None = None,
    ) -> None:
        if key is not None and serializer is not None:
            raise ValueError('key_serializer applies only to the automatic key, without key=')
        self.key = key
        self.serializer = serializer
        self.operation = operation
        self._fields: list[str] = []  # parameters a template takes its values from
        if isinstance(key, str):
            for _, field, _, _ in string.Formatter().parse(key):
                if field is None:
                    continue
                name = field.split('.', 1)[0].split('[', 1)[0]
                if not name or name.isdigit():
                    raise ValueError(f'cache key template {key!r} must name its fields')
                self._fields.append(name)

    def check(self, signature: inspect.Signature) -> None:
        """Raise `ValueError` for a template name that is not a parameter of the function."""
        unknown = [name for name in self._fields if name not in signature.parameters]
        if unknown:
            raise ValueError(
                f'cache key template {self.key!r} uses {", ".join(unknown)}, '
                f'which are not parameters of the function'
            )

    def __call__(self, ctx: C) -> str:
        operation = self.operation or ctx.operation
        if self.key is None:
            return f'cache:{operation}:{self._digest(ctx.call.arguments)}'
        if isinstance(self.key, str):
            return f'cache:{operation}:{_TEMPLATE.vformat(self.key, (), ctx.call.arguments)}'
        key = self.key(ctx)
        if not isinstance(key, str):
            raise TypeError(f'cache key function must return str, got {type(key).__qualname__}')
        return f'cache:{key}'

    def __repr__(self) -> str:
        return 'auto' if self.key is None else repr(self.key)

    def _digest(self, arguments: Mapping[str, t.Any]) -> str:
        """Hash of the canonical form of the arguments; `TypeError` for an unsupported value."""
        tagged = {name: self._canonical(value, name) for name, value in arguments.items()}
        text = json.dumps(tagged, sort_keys=True, separators=(',', ':'))
        return hashlib.blake2b(text.encode(), digest_size=16).hexdigest()

    def _canonical(self, value: t.Any, argument: str) -> t.Any:
        """JSON value with type tags: equal keys only for equal values of the same types."""
        cls_name = f'{type(value).__module__}.{type(value).__qualname__}'  # tag of named types
        match value:
            case None:
                return None
            case enum.Enum():
                return ['enum', cls_name, value.name]
            case bool():
                return ['bool', value]
            case int():
                return ['int', int(value)]
            case float():
                return ['float', repr(float(value))]
            case str():
                return ['str', str(value)]
            case bytes():
                return ['bytes', value.hex()]
            case uuid.UUID():
                return ['uuid', str(value)]
            case dt.datetime():
                return ['datetime', value.isoformat()]
            case dt.date():
                return ['date', value.isoformat()]
            # NamedTuple
            case tuple() if isinstance(names := getattr(value, '_fields', None), tuple):
                fields = [
                    [name, self._canonical(item, argument)]
                    for name, item in zip(names, value, strict=True)
                ]
                return ['namedtuple', cls_name, fields]
            case _ if dataclasses.is_dataclass(value) and not isinstance(value, type):
                fields = [
                    [field.name, self._canonical(getattr(value, field.name), argument)]
                    for field in dataclasses.fields(value)
                    if field.compare  # equal instances give equal keys
                ]
                return ['dataclass', cls_name, fields]
            case list() | tuple():
                kind = 'list' if isinstance(value, list) else 'tuple'
                return [kind, [self._canonical(item, argument) for item in value]]
            case set() | frozenset():
                items = [self._canonical(item, argument) for item in value]
                return ['set', sorted(items, key=json.dumps)]
            case dict():
                pairs = [
                    [self._canonical(k, argument), self._canonical(v, argument)]
                    for k, v in value.items()
                ]
                return ['dict', sorted(pairs, key=json.dumps)]
            case _:
                if self.serializer is None:
                    raise TypeError(
                        f'cannot build a cache key from {type(value).__qualname__} '
                        f'in argument {argument!r}; pass key= or key_serializer= to Cache'
                    )
                serialized = self.serializer(value)
                if type(serialized) is type(value):
                    raise TypeError(
                        f'key_serializer returned {type(value).__qualname__} '
                        f'for {type(value).__qualname__} in argument {argument!r}'
                    )
                # tagged with the class: equal serialized forms of different types differ
                return ['custom', cls_name, self._canonical(serialized, argument)]


class _Template(string.Formatter):
    def format_field(self, value: t.Any, format_spec: str) -> str:
        cls = type(value)
        own = {name for base in cls.__mro__[:-1] for name in vars(base)}
        if '__str__' not in own and '__repr__' not in own:  # str() falls back to object
            raise TypeError(
                f'{cls.__qualname__} has no readable str() for a cache key; '
                f'define __str__ or use a key function'
            )
        return str(super().format_field(value, format_spec))


# str.format with a check of each value; stateless, so one instance serves every key
_TEMPLATE = _Template()
