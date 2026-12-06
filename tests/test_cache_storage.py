import asyncio

import pytest

from varistor import aio, sync
from varistor._internal.sentinel import MISSING, Missing


def test_missing_marker() -> None:
    assert repr(MISSING) == 'MISSING'
    assert list(Missing) == [MISSING]
    assert sync.MISSING is aio.MISSING is MISSING


def test_get_set_delete() -> None:
    storage = sync.MemoryStorage()
    assert storage.cache_get('a', 0) is MISSING
    storage.cache_set('a', None, 0, ttl=None)
    assert storage.cache_get('a', 0) is None  # a cached None is not a miss
    storage.cache_delete('a')
    storage.cache_delete('a')  # absent: nothing happens
    assert storage.cache_get('a', 0) is MISSING


def test_clear() -> None:
    storage = sync.MemoryStorage()
    storage.cache_set('a', 1, 0, ttl=None)
    storage.cache_set('b', 2, 0, ttl=None)
    storage.cache_clear()
    assert (storage.cache_get('a', 0), storage.cache_get('b', 0)) == (MISSING, MISSING)


def test_ttl_expires_on_read() -> None:
    storage = sync.MemoryStorage()
    storage.cache_set('a', 1, 0, ttl=10)
    assert storage.cache_get('a', 9.9) == 1
    assert storage.cache_get('a', 10) is MISSING


def test_write_drops_expired_least_recently_used() -> None:
    storage = sync.MemoryStorage(maxsize=2)
    storage.cache_set('old', 1, 0, ttl=1)
    storage.cache_set('live', 2, 0, ttl=None)
    storage.cache_set('new', 3, 5, ttl=None)  # `old` expired: dropped instead of evicting `live`
    assert (storage.cache_get('live', 5), storage.cache_get('new', 5)) == (2, 3)


def test_lru_eviction() -> None:
    storage = sync.MemoryStorage(maxsize=2)
    storage.cache_set('a', 1, 0, ttl=None)
    storage.cache_set('b', 2, 0, ttl=None)
    storage.cache_get('a', 0)  # `b` is now the least recently used
    storage.cache_set('c', 3, 0, ttl=None)
    assert storage.cache_get('b', 0) is MISSING
    assert (storage.cache_get('a', 0), storage.cache_get('c', 0)) == (1, 3)


def test_rewrite_keeps_one_entry() -> None:
    storage = sync.MemoryStorage(maxsize=1)
    storage.cache_set('a', 1, 0, ttl=None)
    storage.cache_set('a', 2, 0, ttl=None)
    assert storage.cache_get('a', 0) == 2


def test_unbounded_only_explicitly() -> None:
    assert sync.MemoryStorage().maxsize == 1024
    storage = sync.MemoryStorage(maxsize=None)
    for i in range(2000):
        storage.cache_set(str(i), i, 0, ttl=None)
    assert storage.cache_get('0', 0) == 0


def test_validation() -> None:
    with pytest.raises(ValueError, match='maxsize'):
        sync.MemoryStorage(maxsize=0)


def test_async_memory_storage() -> None:
    storage = aio.MemoryStorage(maxsize=1)

    async def scenario() -> None:
        await storage.cache_set('a', 1, 0, ttl=None)
        assert await storage.cache_get('a', 0) == 1
        await storage.cache_set('b', 2, 0, ttl=None)
        assert await storage.cache_get('a', 0) is MISSING
        await storage.cache_delete('b')
        assert await storage.cache_get('b', 0) is MISSING
        await storage.cache_set('c', 3, 0, ttl=None)
        await storage.cache_clear()
        assert await storage.cache_get('c', 0) is MISSING

    asyncio.run(scenario())


def test_repr() -> None:
    assert repr(sync.MemoryStorage(maxsize=10)) == 'MemoryStorage(maxsize=10)'
    assert repr(aio.MemoryStorage(maxsize=None)) == 'MemoryStorage(maxsize=None)'
