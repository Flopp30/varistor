"""RedisStorage without a server: clients connect lazily, on the first command."""

import importlib
import sys
from unittest import mock

import pytest
import redis
import redis.asyncio
import redis.asyncio.sentinel

from varistor._internal.circuit import CircuitSettings, Permit
from varistor.errors import VaristorStorageUnavailableError
from varistor.integrations.redis import aio as redis_aio
from varistor.integrations.redis import sync as redis_sync
from varistor.strategies import trip

URL = 'redis://localhost:1/0'


def test_from_url_sets_the_timeout_and_owns_the_client() -> None:
    storage = redis_sync.RedisStorage.from_url(URL, prefix='billing', timeout=0.5)
    assert isinstance(storage.client, redis.Redis)
    kwargs = storage.client.connection_pool.connection_kwargs
    assert (kwargs['socket_timeout'], kwargs['socket_connect_timeout']) == (0.5, 0.5)
    assert storage.prefix == 'billing'
    with mock.patch.object(storage.client, 'close') as close, storage:
        pass
    close.assert_called_once_with()


def test_from_sentinel_owns_the_client() -> None:
    sentinel = redis.Sentinel([('localhost', 1)])
    storage = redis_sync.RedisStorage.from_sentinel(sentinel, 'main', timeout=0.5)
    assert isinstance(storage.client, redis.Redis)
    assert storage.client.connection_pool.connection_kwargs['socket_timeout'] == 0.5
    with mock.patch.object(storage.client, 'close') as close:
        storage.close()
    close.assert_called_once_with()


def test_default_timeout_and_options() -> None:
    storage = redis_sync.RedisStorage.from_url(URL, socket_timeout=1, client_name='app')
    assert isinstance(storage.client, redis.Redis)
    kwargs = storage.client.connection_pool.connection_kwargs
    assert kwargs['socket_timeout'] == 1  # options win over timeout
    assert kwargs['socket_connect_timeout'] == 0.2
    assert kwargs['client_name'] == 'app'
    assert redis_aio.RedisStorage.from_url(URL).timeout == 0.2
    unlimited = redis_sync.RedisStorage.from_url(URL, timeout=None)
    assert isinstance(unlimited.client, redis.Redis)
    assert unlimited.client.connection_pool.connection_kwargs['socket_timeout'] is None


def test_given_client_stays_open() -> None:
    client = redis.Redis.from_url(URL)
    with mock.patch.object(client, 'close') as close:
        with redis_sync.RedisStorage(client) as storage:
            assert storage.client is client
        close.assert_not_called()
    expected = (
        "RedisStorage(prefix='varistor', cache=CacheOptions(serializer=PickleSerializer()), "
        'circuit=CircuitOptions(sync_interval=1.0, retry_interval=1.0))'
    )
    assert repr(storage) == expected


async def test_async_from_url_owns_the_client() -> None:
    storage = redis_aio.RedisStorage.from_url(URL, prefix='billing', timeout=0.5)
    assert (storage.prefix, storage.timeout) == ('billing', 0.5)
    with mock.patch.object(storage.client, 'aclose') as aclose:
        async with storage:
            pass
    aclose.assert_awaited_once_with()


async def test_async_from_sentinel_owns_the_client() -> None:
    sentinel = redis.asyncio.sentinel.Sentinel([('localhost', 1)])
    storage = redis_aio.RedisStorage.from_sentinel(sentinel, 'main', timeout=0.5)
    with mock.patch.object(storage.client, 'aclose') as aclose:
        await storage.close()
    aclose.assert_awaited_once_with()
    await sentinel.aclose()


async def test_async_given_client_stays_open() -> None:
    client = redis.asyncio.Redis.from_url(URL)
    with mock.patch.object(client, 'aclose') as aclose:
        async with redis_aio.RedisStorage(client) as storage:
            assert storage.client is client
        aclose.assert_not_called()
    expected = (
        "RedisStorage(prefix='varistor', cache=CacheOptions(serializer=PickleSerializer()), "
        'circuit=CircuitOptions(sync_interval=1.0, retry_interval=1.0), timeout=0.2)'
    )
    assert repr(storage) == expected
    await client.aclose()


@pytest.mark.parametrize(
    'module',
    ['varistor.integrations.redis.sync', 'varistor.integrations.redis.aio'],
)
def test_without_redis_py_the_import_says_what_to_install(module: str) -> None:
    missing = {name: None for name in sys.modules if name.split('.')[0] == 'redis'}
    with mock.patch.dict(sys.modules, missing):
        del sys.modules[module]
        with pytest.raises(ImportError, match=r"pip install 'varistor\[redis\]'"):
            importlib.import_module(module)


@pytest.mark.parametrize('interval', [0, -1])
def test_sync_interval_must_be_positive(interval: float) -> None:
    with pytest.raises(ValueError, match='sync_interval must be positive or None'):
        redis_sync.CircuitOptions(sync_interval=interval)


@pytest.mark.parametrize('interval', [0, -1])
def test_retry_interval_must_be_positive(interval: float) -> None:
    with pytest.raises(ValueError, match='retry_interval must be positive'):
        redis_sync.CircuitOptions(retry_interval=interval)


SETTINGS = CircuitSettings(trip=trip.consecutive(1), recovery_time=1, half_open_calls=1)
FIVE_SECONDS = redis_sync.CircuitOptions(retry_interval=5)


def test_circuit_fails_at_once_after_a_failure() -> None:
    storage = redis_sync.RedisStorage.from_url(URL, timeout=0.05, circuit=FIVE_SECONDS)
    with pytest.raises(redis.ConnectionError):
        storage.circuit_acquire('a', SETTINGS, 0)
    with pytest.raises(VaristorStorageUnavailableError, match=r'retry after 1\.000s'):
        storage.circuit_acquire('a', SETTINGS, 4)  # Redis is not asked
    with pytest.raises(redis.ConnectionError):  # asked again
        storage.circuit_record('a', SETTINGS, 5, Permit(allowed=True, probe=True), 'success', 0)


async def test_async_circuit_fails_at_once_after_a_failure() -> None:
    storage = redis_aio.RedisStorage.from_url(URL, circuit=FIVE_SECONDS)
    with pytest.raises(redis.ConnectionError):
        await storage.circuit_acquire('a', SETTINGS, 0)
    with pytest.raises(VaristorStorageUnavailableError):
        await storage.circuit_acquire('a', SETTINGS, 4)
    await storage.close()
