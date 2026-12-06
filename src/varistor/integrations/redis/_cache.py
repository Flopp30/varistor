"""Cache on Redis: options, keys and arguments of the scripts."""

import dataclasses

from varistor._internal.interfaces import Serializer
from varistor.integrations.redis import _lua as lua
from varistor.integrations.redis._lua import ScriptCall
from varistor.integrations.redis._serializers import PickleSerializer

__all__ = ['CacheOptions', 'cache_get_script', 'cache_set_script', 'generation_key', 'value_key']


@dataclasses.dataclass(frozen=True, slots=True)
class CacheOptions:
    """Options of the cache on Redis.

    Attributes:
        serializer: Encodes cache values; pickle by default.
    """

    serializer: Serializer = dataclasses.field(default_factory=PickleSerializer)


def generation_key(prefix: str) -> str:
    return f'{prefix}:cache-generation'


def value_key(prefix: str, key: str) -> str:
    return f'{prefix}:{key}'


def cache_get_script(prefix: str, key: str) -> ScriptCall:
    """`CACHE_GET` of the value `key`."""
    return ScriptCall(
        lua.CACHE_GET,
        [generation_key(prefix), value_key(prefix, key)],
        [],
    )


def cache_set_script(prefix: str, key: str, data: bytes, ttl: float | None) -> ScriptCall:
    """`CACHE_SET` of the value `key`; time to live in whole ms, at least one, '' for none."""
    ttl_ms = '' if ttl is None else max(1, round(ttl * 1000))
    return ScriptCall(
        lua.CACHE_SET,
        [generation_key(prefix), value_key(prefix, key)],
        [data, ttl_ms],
    )
