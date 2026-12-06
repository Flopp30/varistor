import asyncio
import functools
import typing as t
from collections.abc import Callable

import pytest

from tests.factories import make_async_fake_backend, make_fake_backend
from varistor import aio, sync
from varistor.events import CacheHit, CacheMiss, CacheStorageFailed, Event, Events
from varistor.strategies import backoff
from varistor.testing import FakeClock

Cached = Callable[..., Callable[..., t.Any]]


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture(params=['sync', 'async'])
def cached(request: pytest.FixtureRequest, clock: FakeClock) -> Cached:
    """`cached(fn, events=None, **config)`: `fn` behind `Cache(**config)` on `clock`.

    Each test that takes this fixture runs twice: through `varistor.sync.Cache`, and
    through `varistor.aio.Cache` with `fn` wrapped into an `async def` and `storage=`
    (a sync storage) behind the async protocol.
    """

    def cached_sync(
        fn: Callable[..., t.Any],
        events: Events | None = None,
        **config: t.Any,
    ) -> Callable[..., t.Any]:
        pipeline = sync.Pipeline(
            cache=sync.Cache(**config),
            backend=make_fake_backend(clock),
            events=events,
        )
        return pipeline(fn)

    def cached_async(
        fn: Callable[..., t.Any],
        events: Events | None = None,
        **config: t.Any,
    ) -> Callable[..., t.Any]:
        if 'storage' in config:
            config['storage'] = AsyncStorage(config['storage'])

        @functools.wraps(fn)
        async def fn_async(*args: t.Any, **kwargs: t.Any) -> t.Any:
            return fn(*args, **kwargs)

        pipeline = aio.Pipeline(
            cache=aio.Cache(**config),
            backend=make_async_fake_backend(clock),
            events=events,
        )
        wrapped = pipeline(fn_async)
        return lambda *args, **kwargs: asyncio.run(wrapped(*args, **kwargs))

    return cached_sync if request.param == 'sync' else cached_async


class Counter:
    """Test function `get(user_id)` that counts its calls and plays `steps` if given."""

    def __init__(self, *steps: t.Any) -> None:
        self.steps = steps
        self.calls = 0

    def get(self, user_id: int) -> t.Any:
        self.calls += 1
        if self.steps:
            step = self.steps[self.calls - 1]
            if isinstance(step, BaseException):
                raise step
            return step
        return f'user {user_id}'


class Broken:
    """Sync storage whose methods listed in `fails` raise."""

    def __init__(self, *fails: str) -> None:
        self.fails = fails
        self.memory = sync.MemoryStorage()

    def cache_get(self, key: str, now: float) -> t.Any:
        if 'get' in self.fails:
            raise ConnectionError('get')
        return self.memory.cache_get(key, now)

    def cache_set(self, key: str, value: t.Any, now: float, ttl: float | None) -> None:
        if 'set' in self.fails:
            raise ConnectionError('set')
        self.memory.cache_set(key, value, now, ttl)

    def cache_delete(self, key: str) -> None:
        self.memory.cache_delete(key)

    def cache_clear(self) -> None:
        if 'clear' in self.fails:
            raise ConnectionError('clear')
        self.memory.cache_clear()


class AsyncStorage:
    def __init__(self, storage: sync.CacheStorage) -> None:
        self.storage = storage

    async def cache_get(self, key: str, now: float) -> t.Any:
        return self.storage.cache_get(key, now)

    async def cache_set(self, key: str, value: t.Any, now: float, ttl: float | None) -> None:
        self.storage.cache_set(key, value, now, ttl)

    async def cache_delete(self, key: str) -> None:
        self.storage.cache_delete(key)

    async def cache_clear(self) -> None:
        self.storage.cache_clear()


def test_second_call_is_a_hit(cached: Cached) -> None:
    counter = Counter()
    get = cached(counter.get)
    assert get(1) == get(user_id=1) == 'user 1'
    assert counter.calls == 1
    assert get(2) == 'user 2'
    assert counter.calls == 2


def test_value_expires_after_ttl(cached: Cached, clock: FakeClock) -> None:
    counter = Counter()
    get = cached(counter.get, ttl=10)
    get(1)
    clock.advance(9.9)
    get(1)
    assert counter.calls == 1
    clock.advance(0.1)
    get(1)
    assert counter.calls == 2


def test_without_ttl_the_value_stays(cached: Cached, clock: FakeClock) -> None:
    counter = Counter()
    get = cached(counter.get, ttl=None)
    get(1)
    clock.advance(10**9)
    get(1)
    assert counter.calls == 1


def test_none_is_stored(cached: Cached) -> None:
    counter = Counter(None, 'never')
    get = cached(counter.get)
    assert get(1) is None
    assert get(1) is None
    assert counter.calls == 1


def test_exceptions_are_not_stored(cached: Cached) -> None:
    counter = Counter(ConnectionError(), 'ok')
    get = cached(counter.get)
    with pytest.raises(ConnectionError):
        get(1)
    assert get(1) == 'ok'


def test_cache_if(cached: Cached) -> None:
    counter = Counter([], [], ['a'], 'never')
    get = cached(counter.get, cache_if=bool)
    assert get(1) == []
    assert get(1) == []
    assert get(1) == ['a']
    assert get(1) == ['a']
    assert counter.calls == 3


def test_function_key_shares_entries_between_functions(cached: Cached) -> None:
    storage = sync.MemoryStorage()
    first, second = Counter('first'), Counter('second')

    def by_user(ctx: t.Any) -> str:
        return f'user:{ctx.call.arguments["user_id"]}'

    get_first = cached(first.get, key=by_user, storage=storage)
    get_second = cached(second.get, key=by_user, storage=storage)
    assert get_first(1) == get_second(1) == 'first'
    assert second.calls == 0


def test_operation_shares_entries_between_functions(cached: Cached) -> None:
    storage = sync.MemoryStorage()
    first, second = Counter('first'), Counter('second')
    get_first = cached(first.get, operation='users', storage=storage)
    get_second = cached(second.get, operation='users', storage=storage)
    assert get_first(1) == get_second(1) == 'first'
    assert second.calls == 0


def test_template_is_checked_when_decorating(cached: Cached) -> None:
    with pytest.raises(ValueError, match='uses missing'):
        cached(Counter().get, key='{missing}')


def test_failed_read_is_a_miss(cached: Cached) -> None:
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    counter = Counter()
    get = cached(counter.get, events=events, storage=Broken('get'))
    assert get(1) == get(1) == 'user 1'
    assert counter.calls == 2
    failed, miss = received[:2]
    assert isinstance(failed, CacheStorageFailed)
    assert (failed.action, str(failed.outcome.exception)) == ('get', 'get')
    assert isinstance(miss, CacheMiss)


def test_failed_write_is_skipped(cached: Cached) -> None:
    log: list[str] = []

    def on_storage_error(event: CacheStorageFailed) -> None:
        log.append(event.action)

    counter = Counter()
    get = cached(counter.get, storage=Broken('set'), on_storage_error=on_storage_error)
    assert get(1) == get(1) == 'user 1'
    assert counter.calls == 2
    assert log == ['set', 'set']


def test_events(cached: Cached) -> None:
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    log: list[str] = []

    def on_hit(event: CacheHit) -> None:
        log.append(f'hit {event.key}')

    def on_miss(event: CacheMiss) -> None:
        log.append(f'miss {event.key}')

    get = cached(
        Counter().get,
        events=events,
        key=lambda ctx: str(ctx.call.args[0]),
        on_hit=on_hit,
        on_miss=on_miss,
    )
    get(1)
    get(1)
    assert log == ['miss cache:1', 'hit cache:1']
    assert [(type(e), e.policy) for e in received] == [(CacheMiss, 'cache'), (CacheHit, 'cache')]


def test_fallback_value_is_not_stored_and_retries_are_inside() -> None:
    counter = Counter(ConnectionError(), ConnectionError(), 'ok')
    pipeline = sync.Pipeline(
        fallback=sync.Fallback(value='stub'),
        cache=sync.Cache(),
        retry=sync.Retry(attempts=2, backoff=backoff.constant(0)),
        backend=make_fake_backend(),
    )
    get = pipeline(counter.get)
    assert get(1) == 'stub'
    assert get(1) == 'ok'
    assert get(1) == 'ok'
    assert counter.calls == 3


def test_invalidate_builds_the_key_as_the_call() -> None:
    counter = Counter()
    cache = sync.Cache()
    get = cache(counter.get)
    get(1)
    get(2)
    cache.invalidate(get, 1)
    cache.invalidate(counter.get, user_id=3)  # nothing stored: nothing happens
    get(1)
    get(2)
    assert counter.calls == 3


def test_invalidate_with_template_operation_and_pipeline() -> None:
    counter = Counter()
    cache = sync.Cache(key='user:{user_id}', operation='users')
    get = sync.Pipeline(cache=cache, backend=make_fake_backend())(counter.get)
    get(1)
    cache.invalidate(get, user_id=1)
    get(1)
    assert counter.calls == 2


def test_clear_removes_every_cache_of_the_storage() -> None:
    storage = sync.MemoryStorage()
    first, second = Counter(), Counter()
    users = sync.Cache(storage=storage, operation='users')
    orders = sync.Cache(storage=storage, operation='orders')
    get_user, get_order = users(first.get), orders(second.get)
    get_user(1)
    get_order(1)
    users.clear()
    get_user(1)
    get_order(1)
    assert (first.calls, second.calls) == (2, 2)


def test_invalidate_and_clear_raise_when_the_storage_fails() -> None:
    cache = sync.Cache(storage=Broken('get', 'set', 'clear'))
    with pytest.raises(ConnectionError, match='clear'):
        cache.clear()
    cache.invalidate(Counter().get, 1)  # `delete` of the test storage works


async def test_async_invalidate_and_clear() -> None:
    counter = Counter()
    cache = aio.Cache()

    @cache
    async def get(user_id: int) -> t.Any:
        return counter.get(user_id)

    await get(1)
    await get(2)
    await cache.invalidate(get, 1)
    await get(1)
    await get(2)
    assert counter.calls == 3
    await cache.clear()
    await get(2)
    assert counter.calls == 4


def test_sync_decorator() -> None:
    counter = Counter()
    get = sync.Cache()(counter.get)
    assert get(1) == get(1) == 'user 1'
    assert counter.calls == 1
    with pytest.raises(ValueError, match='uses missing'):
        sync.Cache(key='{missing}')(counter.get)
    with pytest.raises(TypeError, match=r'use varistor\.aio'):
        sync.Cache()(asyncio.sleep)


async def test_async_decorator() -> None:
    counter = Counter()

    @aio.Cache()
    async def get(user_id: int) -> t.Any:
        return counter.get(user_id)

    assert await get(1) == await get(1) == 'user 1'
    assert counter.calls == 1
    with pytest.raises(TypeError, match=r'use varistor\.sync'):
        aio.Cache()(counter.get)


def test_mode_mismatch() -> None:
    with pytest.raises(TypeError, match=r'needs varistor\.sync\.Cache'):
        sync.Pipeline(cache=aio.Cache())  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=r'needs varistor\.aio\.Cache'):
        aio.Pipeline(cache=sync.Cache())  # type: ignore[arg-type]
    with pytest.raises(TypeError, match='needs a sync cache storage'):
        sync.Pipeline(cache=sync.Cache(storage=aio.MemoryStorage()))  # type: ignore[arg-type]
    with pytest.raises(TypeError, match='needs an async cache storage'):
        aio.Pipeline(cache=aio.Cache(storage=sync.MemoryStorage()))  # type: ignore[arg-type]


def test_validation() -> None:
    with pytest.raises(ValueError, match='ttl'):
        sync.Cache(0)
    with pytest.raises(ValueError, match='only to the automatic key'):
        sync.Cache(key='{user_id}', key_serializer=vars)


def test_repr() -> None:
    cache = sync.Cache(30, key='{user_id}', storage=sync.MemoryStorage(maxsize=10))
    assert repr(cache) == "Cache(30, key='{user_id}', storage=MemoryStorage(maxsize=10))"
    assert repr(aio.Cache()) == 'Cache(60, key=auto, storage=MemoryStorage(maxsize=1024))'
