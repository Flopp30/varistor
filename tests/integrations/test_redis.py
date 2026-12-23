"""RedisStorage on a real Redis: set `VARISTOR_REDIS_URL`, e.g. `redis://localhost:6379/15`.

Each test works under its own prefix, so a shared database is safe. Limits and circuits run
on Redis time: pauses are checked with a margin, recovery is waited for with short intervals.
"""

import ast
import asyncio
import math
import os
import time
import typing as t
import uuid
from collections.abc import AsyncIterator, Iterator
from unittest import mock

import prometheus_client
import pytest
import redis

from tests.factories import make_async_fake_backend, make_fake_backend
from varistor import aio, sync
from varistor._internal.circuit import CircuitSettings, Result, Transition
from varistor._internal.sentinel import MISSING
from varistor.errors import VaristorCircuitOpenError, VaristorRateLimitedError
from varistor.events import CacheStorageFailed, CircuitClosed, CircuitEvent, CircuitOpened, Events
from varistor.integrations.prometheus import aio as prometheus_aio
from varistor.integrations.prometheus import sync as prometheus_sync
from varistor.integrations.redis import aio as redis_aio
from varistor.integrations.redis import sync as redis_sync
from varistor.strategies import Rate, rate, trip
from varistor.testing import FakeClock

URL = os.environ.get('VARISTOR_REDIS_URL', '')

pytestmark = [
    pytest.mark.redis,
    pytest.mark.skipif(not URL, reason='VARISTOR_REDIS_URL is not set'),
]

TWO_PER_MINUTE = rate.token_bucket(2, per=60)

TWO_IN_A_ROW = CircuitSettings(trip=trip.consecutive(2), recovery_time=60, half_open_calls=1)
FAST_RECOVERY = CircuitSettings(trip=trip.consecutive(1), recovery_time=0.05, half_open_calls=2)
SHORT_PROBES = CircuitSettings(
    trip=trip.consecutive(1),
    recovery_time=0.05,
    half_open_calls=1,
    probe_timeout=0.1,
)
EVERY_CALL = redis_sync.CircuitOptions(sync_interval=None)  # read Redis on each acquire
OPENED = Transition(state='open', reason='tripped')


@pytest.fixture
def storage() -> Iterator[redis_sync.RedisStorage]:
    with redis_sync.RedisStorage.from_url(URL, prefix=uuid.uuid4().hex) as storage:
        yield storage


@pytest.fixture
async def async_storage() -> AsyncIterator[redis_aio.RedisStorage]:
    async with redis_aio.RedisStorage.from_url(URL, prefix=uuid.uuid4().hex) as storage:
        yield storage


# CacheStorage


class Literal:
    """Serializer of Python literals, readable in Redis."""

    def dumps(self, value: t.Any) -> bytes:
        return repr(value).encode()

    def loads(self, data: bytes) -> t.Any:
        return ast.literal_eval(data.decode())


def test_get_set_delete(storage: redis_sync.RedisStorage) -> None:
    assert storage.cache_get('cache:a', 0) is MISSING
    storage.cache_set('cache:a', {'user': (1, None)}, 0, ttl=None)
    assert storage.cache_get('cache:a', 0) == {'user': (1, None)}
    storage.cache_set('cache:none', None, 0, ttl=None)
    assert storage.cache_get('cache:none', 0) is None  # a stored None is not a miss
    storage.cache_delete('cache:a')
    storage.cache_delete('cache:a')
    assert storage.cache_get('cache:a', 0) is MISSING


def test_ttl_is_kept_by_redis(storage: redis_sync.RedisStorage) -> None:
    storage.cache_set('cache:a', 1, 0, ttl=60)
    storage.cache_set('cache:b', 1, 0, ttl=None)
    storage.cache_set('cache:c', 1, 0, ttl=0.0001)  # rounds up to one millisecond
    key = f'{storage.prefix}:cache:'
    assert 0 < storage.client.pttl(key + 'a') <= 60_000
    assert storage.client.pttl(key + 'b') == -1
    assert storage.client.pttl(key + 'c') in (-2, 0, 1)


def test_clear_makes_old_values_unreachable(
    storage: redis_sync.RedisStorage,
) -> None:
    storage.cache_set('cache:a', 1, 0, ttl=None)
    storage.cache_clear()
    assert storage.cache_get('cache:a', 0) is MISSING
    assert not storage.client.exists(f'{storage.prefix}:cache:a')  # dropped on read
    storage.cache_set('cache:a', 2, 0, ttl=None)
    assert storage.cache_get('cache:a', 0) == 2


def test_clear_does_not_touch_other_prefixes(
    storage: redis_sync.RedisStorage,
) -> None:
    with redis_sync.RedisStorage.from_url(URL, prefix=uuid.uuid4().hex) as other:
        other.cache_set('cache:a', 1, 0, ttl=None)
        storage.cache_clear()
        assert other.cache_get('cache:a', 0) == 1


def test_serializer() -> None:
    with redis_sync.RedisStorage.from_url(
        URL,
        prefix=uuid.uuid4().hex,
        cache=redis_sync.CacheOptions(serializer=Literal()),
    ) as storage:
        storage.cache_set('cache:a', [1, 'b'], 0, ttl=None)
        assert storage.client.get(f'{storage.prefix}:cache:a') == b"0:[1, 'b']"
        assert storage.cache_get('cache:a', 0) == [1, 'b']


def test_cache_policy(storage: redis_sync.RedisStorage) -> None:
    calls: list[int] = []
    cache = sync.Cache(storage=storage)

    @cache
    def get(user_id: int) -> str:
        calls.append(user_id)
        return f'user {user_id}'

    assert get(1) == get(1) == 'user 1'
    cache.invalidate(get, 1)
    assert get(1) == 'user 1'
    cache.clear()
    assert get(1) == 'user 1'
    assert calls == [1, 1, 1]


def test_unreachable_redis_is_a_miss() -> None:
    failed: list[CacheStorageFailed] = []
    storage = redis_sync.RedisStorage.from_url('redis://localhost:1/0', timeout=0.05)
    cache = sync.Cache(storage=storage, on_storage_error=failed.append)
    assert cache(lambda: 'ok')() == 'ok'
    assert [e.action for e in failed] == ['get', 'set']


def test_unreachable_redis_limits_locally() -> None:
    storage = redis_sync.RedisStorage.from_url('redis://localhost:1/0', timeout=0.05)

    @sync.RateLimiter(rate.token_bucket(1, per=60), storage=storage)
    def work() -> str:
        return 'ok'

    assert work() == 'ok'
    with pytest.raises(VaristorRateLimitedError):
        work()  # the limit of this process


async def test_async_cache_storage(
    async_storage: redis_aio.RedisStorage,
) -> None:
    assert await async_storage.cache_get('cache:a', 0) is MISSING
    await async_storage.cache_set('cache:a', (1, 2), 0, ttl=60)
    assert await async_storage.cache_get('cache:a', 0) == (1, 2)
    await async_storage.cache_clear()
    assert await async_storage.cache_get('cache:a', 0) is MISSING
    await async_storage.cache_set('cache:a', 3, 0, ttl=None)
    await async_storage.cache_delete('cache:a')
    assert await async_storage.cache_get('cache:a', 0) is MISSING


async def test_async_cache_policy(
    async_storage: redis_aio.RedisStorage,
) -> None:
    calls: list[int] = []

    @aio.Cache(storage=async_storage)
    async def get(user_id: int) -> str:
        calls.append(user_id)
        return f'user {user_id}'

    assert await get(1) == await get(1) == 'user 1'
    assert calls == [1]


async def test_async_timeout_is_a_miss(
    async_storage: redis_aio.RedisStorage,
) -> None:
    failed: list[CacheStorageFailed] = []
    storage = redis_aio.RedisStorage(async_storage.client, timeout=0)

    @aio.Cache(storage=storage, on_storage_error=failed.append)
    async def get() -> str:
        return 'ok'

    assert await get() == 'ok'
    assert [type(e.outcome.exception) for e in failed] == [TimeoutError, TimeoutError]


# RateLimiterStorage


def test_token_bucket(storage: redis_sync.RedisStorage) -> None:
    assert storage.rate_acquire('a', TWO_PER_MINUTE, 0, max_wait=0) == 0
    assert storage.rate_acquire('a', TWO_PER_MINUTE, 0, max_wait=0) == 0
    assert 29 < storage.rate_acquire('a', TWO_PER_MINUTE, 0, max_wait=0) <= 30  # not taken
    assert 29 < storage.rate_acquire('a', TWO_PER_MINUTE, 0, max_wait=60) <= 30  # reserved
    assert 59 < storage.rate_acquire('a', TWO_PER_MINUTE, 0, max_wait=0) <= 60
    assert storage.rate_acquire('b', TWO_PER_MINUTE, 0, max_wait=0) == 0  # keys are separate
    assert 0 < storage.client.pttl(f'{{{storage.prefix}:rl:a}}') <= 90_001  # until full again


def test_sliding_window(storage: redis_sync.RedisStorage) -> None:
    window = rate.sliding_window(2, per=60)
    assert storage.rate_acquire('a', window, 0, max_wait=0) == 0
    assert storage.rate_acquire('a', window, 0, max_wait=0) == 0
    assert 59 < storage.rate_acquire('a', window, 0, max_wait=0) <= 60  # not taken
    assert 59 < storage.rate_acquire('a', window, 0, max_wait=math.inf) <= 60  # reserved
    assert 59 < storage.rate_acquire('a', window, 0, max_wait=0) <= 60
    assert storage.client.zcard(f'{{{storage.prefix}:rl:a}}') == 3
    assert 60_000 < storage.client.pttl(f'{{{storage.prefix}:rl:a}}') <= 120_001
    assert storage.client.pttl(f'{{{storage.prefix}:rl:a}}:id') > 60_000


def test_other_rates_are_rejected(storage: redis_sync.RedisStorage) -> None:
    with pytest.raises(TypeError, match=r'token_bucket and rate\.sliding_window'):
        storage.rate_acquire('a', Rate(), 0, max_wait=0)


def test_rate_limiter_policy(storage: redis_sync.RedisStorage) -> None:
    limiter = sync.RateLimiter(rate.token_bucket(1, per=60), storage=storage)
    pipeline = sync.Pipeline(rate_limiter=limiter)
    assert pipeline.call(lambda: 'ok') == 'ok'
    with pytest.raises(VaristorRateLimitedError) as info:
        pipeline.call(lambda: 'ok')
    assert 59 < info.value.retry_after <= 60


async def test_async_rate_limiter_storage(
    async_storage: redis_aio.RedisStorage,
) -> None:
    assert await async_storage.rate_acquire('a', TWO_PER_MINUTE, 0, max_wait=0) == 0
    assert await async_storage.rate_acquire('a', TWO_PER_MINUTE, 0, max_wait=0) == 0
    assert 29 < await async_storage.rate_acquire('a', TWO_PER_MINUTE, 0, max_wait=0) <= 30
    with pytest.raises(TypeError, match=r'token_bucket and rate\.sliding_window'):
        await async_storage.rate_acquire('a', Rate(), 0, max_wait=0)


async def test_async_rate_limiter_policy(
    async_storage: redis_aio.RedisStorage,
) -> None:
    limiter = aio.RateLimiter(rate.sliding_window(1, per=60), storage=async_storage)

    @aio.Pipeline(rate_limiter=limiter)
    async def work() -> str:
        return 'ok'

    assert await work() == 'ok'
    with pytest.raises(VaristorRateLimitedError):
        await work()


# CircuitBreakerStorage


def call(
    storage: redis_sync.RedisStorage,
    settings: CircuitSettings,
    result: Result,
    duration: float = 0,
) -> Transition | None:
    permit = storage.circuit_acquire('a', settings, 0)
    assert permit.allowed
    return storage.circuit_record('a', settings, 0, permit, result, duration)


def test_consecutive_failures_open_the_circuit(
    storage: redis_sync.RedisStorage,
) -> None:
    assert call(storage, TWO_IN_A_ROW, 'failure') is None
    assert call(storage, TWO_IN_A_ROW, 'success') is None  # starts the run over
    assert call(storage, TWO_IN_A_ROW, 'failure') is None
    assert call(storage, TWO_IN_A_ROW, 'ignored') is None
    assert call(storage, TWO_IN_A_ROW, 'failure') == OPENED
    permit = storage.circuit_acquire('a', TWO_IN_A_ROW, 0)
    assert not permit.allowed
    assert 59 < permit.retry_after <= 60
    assert storage.circuit_acquire('b', TWO_IN_A_ROW, 0).allowed  # circuits are separate


def test_outcome_of_an_older_generation_is_dropped(
    storage: redis_sync.RedisStorage,
) -> None:
    settings = FAST_RECOVERY
    permit = storage.circuit_acquire('a', settings, 0)
    assert storage.circuit_isolate('a') is not None
    assert storage.circuit_reset('a', FAST_RECOVERY) is not None
    assert storage.circuit_record('a', settings, 0, permit, 'failure', 0) is None
    assert storage.circuit_acquire('a', settings, 0).allowed


def test_probes_are_shared_by_processes(
    storage: redis_sync.RedisStorage,
) -> None:
    with redis_sync.RedisStorage.from_url(URL, prefix=storage.prefix) as other:
        assert call(storage, FAST_RECOVERY, 'failure') == OPENED
        time.sleep(0.06)
        first = storage.circuit_acquire('a', FAST_RECOVERY, 0)
        assert (first.allowed, first.probe) == (True, True)
        assert first.transition == Transition(state='half_open', reason='recovery_time_passed')
        second = other.circuit_acquire('a', FAST_RECOVERY, 0)
        assert (second.allowed, second.probe) == (True, True)
        # `other` never saw the circuit open: it learns of the move as a remote one
        assert second.transition == Transition(
            state='half_open',
            reason='recovery_time_passed',
            origin='remote',
        )
        assert not storage.circuit_acquire('a', FAST_RECOVERY, 0).allowed  # two probes at most
        # an ignored probe frees its place
        assert storage.circuit_record('a', FAST_RECOVERY, 0, first, 'ignored', 0) is None
        third = other.circuit_acquire('a', FAST_RECOVERY, 0)
        assert (third.allowed, third.probe) == (True, True)
        assert other.circuit_record('a', FAST_RECOVERY, 0, second, 'success', 0) is None
        closed = storage.circuit_record('a', FAST_RECOVERY, 0, third, 'success', 0)
        assert closed == Transition(state='closed', reason='probes_succeeded')


def test_failed_probe_opens_again(storage: redis_sync.RedisStorage) -> None:
    call(storage, FAST_RECOVERY, 'failure')
    time.sleep(0.06)
    opened = call(storage, FAST_RECOVERY, 'failure')
    assert opened == Transition(state='open', reason='probe_failed')
    assert not storage.circuit_acquire('a', FAST_RECOVERY, 0).allowed


def test_isolate_and_reset(storage: redis_sync.RedisStorage) -> None:
    assert storage.circuit_reset('a', FAST_RECOVERY) is None  # closed already
    assert storage.circuit_isolate('a') == Transition(state='open', reason='isolated')
    assert storage.circuit_isolate('a') is None
    permit = storage.circuit_acquire('a', FAST_RECOVERY, 0)
    assert (permit.allowed, permit.retry_after) == (False, 0.05)  # recovery does not apply
    assert storage.circuit_reset('a', FAST_RECOVERY) == Transition(state='closed', reason='reset')
    assert storage.circuit_acquire('a', FAST_RECOVERY, 0).allowed


def test_reset_of_a_closed_circuit_forgets_the_window(
    storage: redis_sync.RedisStorage,
) -> None:
    assert call(storage, TWO_IN_A_ROW, 'failure') is None
    assert storage.circuit_reset('a', FAST_RECOVERY) is None
    assert call(storage, TWO_IN_A_ROW, 'failure') is None


def test_failure_rate(storage: redis_sync.RedisStorage) -> None:
    settings = CircuitSettings(
        trip=trip.failure_rate(0.5, min_calls=4),
        recovery_time=60,
        half_open_calls=1,
    )
    assert call(storage, settings, 'success') is None
    assert call(storage, settings, 'success') is None
    assert call(storage, settings, 'failure') is None  # 3 calls: fewer than min_calls
    assert call(storage, settings, 'failure') == OPENED


def test_slow_calls(storage: redis_sync.RedisStorage) -> None:
    settings = CircuitSettings(
        trip=trip.slow_calls(1, rate=0.5, min_calls=2),
        recovery_time=60,
        half_open_calls=1,
    )
    assert call(storage, settings, 'success', duration=2) is None
    assert call(storage, settings, 'failure', duration=0) == OPENED  # one of two is slow


def test_combinations(storage: redis_sync.RedisStorage) -> None:
    either = CircuitSettings(
        trip=trip.consecutive(3) | trip.failure_rate(1, min_calls=2),
        recovery_time=60,
        half_open_calls=1,
    )
    assert call(storage, either, 'failure') is None
    assert call(storage, either, 'failure') == OPENED
    storage.circuit_reset('a', FAST_RECOVERY)
    both = CircuitSettings(
        trip=trip.consecutive(1) & trip.failure_rate(0.5, min_calls=3),
        recovery_time=60,
        half_open_calls=1,
    )
    assert call(storage, both, 'failure') is None
    assert call(storage, both, 'failure') is None
    assert call(storage, both, 'failure') == OPENED


def test_breakers_of_one_name_share_the_circuit(
    storage: redis_sync.RedisStorage,
) -> None:
    def fail() -> None:
        raise ConnectionError

    breaker = sync.CircuitBreaker('api', trip=trip.consecutive(1), storage=storage)
    with pytest.raises(ConnectionError):
        breaker(fail)()
    events = Events()
    seen: list[CircuitEvent] = []
    events.subscribe(CircuitEvent, seen.append)
    with redis_sync.RedisStorage.from_url(URL, prefix=storage.prefix, circuit=EVERY_CALL) as other:
        elsewhere = sync.CircuitBreaker(
            'api',
            trip=trip.consecutive(1),
            storage=other,
            events=events,
        )
        with pytest.raises(VaristorCircuitOpenError):
            elsewhere(fail)()
        breaker.reset()
        assert elsewhere.state == 'open'  # learns of the reset on its next call
        with pytest.raises(ConnectionError):
            elsewhere(fail)()  # opens it again, now by itself
    assert [(type(event), event.reason, event.origin) for event in seen] == [
        (CircuitOpened, 'tripped', 'remote'),
        (CircuitClosed, 'reset', 'remote'),
        (CircuitOpened, 'tripped', 'local'),
    ]


async def test_async_breaker(async_storage: redis_aio.RedisStorage) -> None:
    breaker = aio.CircuitBreaker(
        'api',
        trip=trip.consecutive(2),
        recovery_time=0.05,
        storage=async_storage,
    )
    healthy = False

    @breaker
    async def work() -> str:
        if not healthy:
            raise ConnectionError
        return 'ok'

    for _ in range(2):
        with pytest.raises(ConnectionError):
            await work()
    with pytest.raises(VaristorCircuitOpenError):
        await work()
    await asyncio.sleep(0.06)
    healthy = True
    assert await work() == 'ok'  # the probe closes the circuit
    assert breaker.state == 'closed'
    await breaker.isolate()
    await breaker.reset()
    assert await work() == 'ok'


def test_windows_are_counted_by_each_process(
    storage: redis_sync.RedisStorage,
) -> None:
    with redis_sync.RedisStorage.from_url(URL, prefix=storage.prefix) as other:
        assert call(storage, TWO_IN_A_ROW, 'failure') is None
        permit = other.circuit_acquire('a', TWO_IN_A_ROW, 0)
        assert other.circuit_record('a', TWO_IN_A_ROW, 0, permit, 'failure', 0) is None
        assert call(storage, TWO_IN_A_ROW, 'failure') == OPENED  # opens for both
        assert other.circuit_acquire('a', TWO_IN_A_ROW, 0.5).allowed  # kept for a second
        assert not other.circuit_acquire('a', TWO_IN_A_ROW, 1).allowed


def test_window_of_an_opened_circuit_does_not_open_it_again(
    storage: redis_sync.RedisStorage,
) -> None:
    settings = CircuitSettings(trip=trip.consecutive(1), recovery_time=60, half_open_calls=1)
    with redis_sync.RedisStorage.from_url(URL, prefix=storage.prefix) as other:
        late = other.circuit_acquire('a', settings, 0)
        assert call(storage, settings, 'failure') == OPENED
        assert other.circuit_record('a', settings, 0, late, 'failure', 0) is None


def test_keys_expire_unless_isolated(
    storage: redis_sync.RedisStorage,
) -> None:
    key = f'{storage.prefix}:cb:a'
    assert call(storage, SHORT_PROBES, 'failure') == OPENED
    assert 150 < storage.client.pttl(key) <= 200  # renewed by calls: twice probe_timeout
    time.sleep(0.06)
    assert storage.circuit_acquire('a', SHORT_PROBES, 0).probe
    assert 150 < storage.client.pttl(key) <= 200  # half-open: the same
    time.sleep(0.21)
    assert not storage.client.exists(key)  # expired: closed
    assert storage.circuit_acquire('a', SHORT_PROBES, 0).allowed
    storage.circuit_isolate('a')
    storage.circuit_acquire('a', SHORT_PROBES, 0)
    assert storage.client.pttl(key) == -1  # isolated: until reset
    assert storage.circuit_reset('a', SHORT_PROBES) == Transition(state='closed', reason='reset')
    assert 150 < storage.client.pttl(key) <= 200  # closed, keeps its generation


def test_key_outlives_the_longest_window(
    storage: redis_sync.RedisStorage,
) -> None:
    settings = CircuitSettings(
        trip=trip.consecutive(5) | trip.failure_rate(1, window=60, min_calls=1),
        recovery_time=1,
        half_open_calls=1,
        probe_timeout=1,
    )
    assert call(storage, settings, 'failure') == OPENED
    assert 59_000 < storage.client.pttl(f'{storage.prefix}:cb:a') <= 60_000


def test_closed_and_open_circuits_are_kept(
    storage: redis_sync.RedisStorage,
) -> None:
    with redis_sync.RedisStorage.from_url(URL, prefix=storage.prefix) as other:
        assert storage.circuit_acquire('a', TWO_IN_A_ROW, 0).allowed
        other.circuit_isolate('a')
        assert storage.circuit_acquire('a', TWO_IN_A_ROW, 0.9).allowed  # kept
        rejected = storage.circuit_acquire('a', TWO_IN_A_ROW, 1)  # read again
        assert (rejected.allowed, rejected.retry_after) == (False, 60)
        other.circuit_reset('a', TWO_IN_A_ROW)
        kept = storage.circuit_acquire('a', TWO_IN_A_ROW, 1.5)
        assert (kept.allowed, kept.retry_after) == (False, 59.5)  # counted down locally
        assert storage.circuit_acquire('a', TWO_IN_A_ROW, 2).allowed


def test_own_changes_are_read_at_once(
    storage: redis_sync.RedisStorage,
) -> None:
    settings = CircuitSettings(trip=trip.consecutive(1), recovery_time=0.05, half_open_calls=1)
    assert call(storage, settings, 'failure') == OPENED
    assert not storage.circuit_acquire('a', settings, 0).allowed
    time.sleep(0.06)
    probe = storage.circuit_acquire('a', settings, 0.06)  # the open circuit is due
    assert probe.probe
    assert not storage.circuit_acquire('a', settings, 0.06).allowed  # probes are not kept
    assert storage.circuit_record('a', settings, 0.06, probe, 'success', 0) is not None
    assert storage.circuit_acquire('a', settings, 0.06).allowed


def test_an_expired_circuit_closes_for_others(storage: redis_sync.RedisStorage) -> None:
    settings = CircuitSettings(trip=trip.consecutive(1), recovery_time=0.01, half_open_calls=1)
    with redis_sync.RedisStorage.from_url(URL, prefix=storage.prefix, circuit=EVERY_CALL) as other:
        assert call(storage, settings, 'failure') == OPENED
        assert other.circuit_acquire('a', TWO_IN_A_ROW, 0).transition == Transition(
            state='open',
            reason='tripped',
            origin='remote',
        )
        storage.client.delete(f'{storage.prefix}:cb:a')  # as if its time to live ran out
        assert other.circuit_acquire('a', TWO_IN_A_ROW, 0).transition == Transition(
            state='closed',
            reason='expired',
            origin='remote',
        )


def test_probe_longer_than_recovery_time_keeps_the_circuit_half_open(
    storage: redis_sync.RedisStorage,
) -> None:
    breaker = sync.CircuitBreaker(
        'api',
        trip=trip.consecutive(1),
        recovery_time=0.05,
        storage=storage,
    )
    calls: list[str] = []

    @breaker
    def fail() -> None:
        calls.append('fail')
        raise ConnectionError

    @breaker
    def slow_probe() -> None:
        time.sleep(0.15)
        with pytest.raises(VaristorCircuitOpenError):
            fail()  # the probe still runs: no other call may pass
        raise ConnectionError

    with pytest.raises(ConnectionError):
        fail()
    time.sleep(0.06)
    with pytest.raises(ConnectionError):
        slow_probe()
    assert breaker.state == 'open'  # the failure of the probe counts
    with pytest.raises(VaristorCircuitOpenError):
        fail()
    assert calls == ['fail']


async def test_async_probe_longer_than_recovery_time_keeps_the_circuit_half_open(
    async_storage: redis_aio.RedisStorage,
) -> None:
    breaker = aio.CircuitBreaker(
        'api',
        trip=trip.consecutive(1),
        recovery_time=0.05,
        storage=async_storage,
    )
    calls: list[str] = []

    @breaker
    async def fail() -> None:
        calls.append('fail')
        raise ConnectionError

    @breaker
    async def slow_probe() -> None:
        await asyncio.sleep(0.15)
        raise ConnectionError

    with pytest.raises(ConnectionError):
        await fail()
    await asyncio.sleep(0.06)
    probe = asyncio.create_task(slow_probe())
    await asyncio.sleep(0.1)
    with pytest.raises(VaristorCircuitOpenError):
        await fail()  # the probe still runs: no other call may pass
    with pytest.raises(ConnectionError):
        await probe
    assert breaker.state == 'open'  # the failure of the probe counts
    with pytest.raises(VaristorCircuitOpenError):
        await fail()
    assert calls == ['fail']


def test_lost_probe_gives_way_to_another(storage: redis_sync.RedisStorage) -> None:
    with redis_sync.RedisStorage.from_url(URL, prefix=storage.prefix) as other:
        assert call(storage, SHORT_PROBES, 'failure') == OPENED
        time.sleep(0.06)
        lost = storage.circuit_acquire('a', SHORT_PROBES, 0)  # its process dies
        assert lost.probe
        time.sleep(0.06)
        assert not other.circuit_acquire('a', SHORT_PROBES, 0).allowed
        time.sleep(0.05)
        probe = other.circuit_acquire('a', SHORT_PROBES, 0)
        assert (probe.allowed, probe.probe, probe.state) == (True, True, 'half_open')
        # the lost probe holds no place any more: it has none to free
        assert storage.circuit_record('a', SHORT_PROBES, 0, lost, 'ignored', 0.11) is None
        assert not other.circuit_acquire('a', SHORT_PROBES, 0).allowed
        # an outcome that comes late still counts
        opened = storage.circuit_record('a', SHORT_PROBES, 0, lost, 'failure', 0.11)
        assert opened == Transition(state='open', reason='probe_failed')


def test_state_is_reported_after_an_outage(storage: redis_sync.RedisStorage) -> None:
    registry = prometheus_client.CollectorRegistry()
    events = Events()
    seen: list[CircuitEvent] = []
    events.subscribe(CircuitEvent, seen.append)
    prometheus_sync.instrument(events, prometheus_sync.PrometheusMetrics(registry=registry))
    clock = FakeClock()
    breaker = sync.CircuitBreaker('api', trip=trip.consecutive(1), storage=storage)
    pipeline = sync.Pipeline(
        circuit_breaker=breaker,
        events=events,
        backend=make_fake_backend(clock),
    )

    def fail() -> None:
        raise ConnectionError

    def work() -> str:
        return 'ok'

    def gauge() -> float | None:
        return registry.get_sample_value('varistor_circuit_state', {'policy': 'api'})

    assert pipeline.call(work) == 'ok'
    clock.advance(1)  # sync_interval: read Redis again
    with mock.patch.object(storage.client, 'evalsha', side_effect=redis.ConnectionError):
        with pytest.raises(ConnectionError):
            pipeline.call(fail)
        assert gauge() == 2
    clock.advance(1)  # retry_interval
    assert pipeline.call(work) == 'ok'
    assert gauge() == 0
    assert [(type(event), event.reason, event.origin) for event in seen] == [
        (CircuitOpened, 'tripped', 'local'),
        (CircuitClosed, 'storage_recovered', 'remote'),
    ]


async def test_async_state_is_reported_after_an_outage(
    async_storage: redis_aio.RedisStorage,
) -> None:
    registry = prometheus_client.CollectorRegistry()
    events = Events()
    prometheus_aio.instrument(events, prometheus_aio.PrometheusMetrics(registry=registry))
    clock = FakeClock()
    breaker = aio.CircuitBreaker('api', trip=trip.consecutive(1), storage=async_storage)
    pipeline = aio.Pipeline(
        circuit_breaker=breaker,
        events=events,
        backend=make_async_fake_backend(clock),
    )

    async def fail() -> None:
        raise ConnectionError

    async def work() -> str:
        return 'ok'

    def gauge() -> float | None:
        return registry.get_sample_value('varistor_circuit_state', {'policy': 'api'})

    assert await pipeline.call(work) == 'ok'
    clock.advance(1)
    with mock.patch.object(async_storage.client, 'evalsha', side_effect=redis.ConnectionError):
        with pytest.raises(ConnectionError):
            await pipeline.call(fail)
        assert gauge() == 2
    clock.advance(1)
    assert await pipeline.call(work) == 'ok'
    assert gauge() == 0


def test_circuit_open_before_and_after_an_outage_is_reported_once(
    storage: redis_sync.RedisStorage,
) -> None:
    events = Events()
    seen: list[CircuitEvent] = []
    events.subscribe(CircuitEvent, seen.append)
    clock = FakeClock()
    breaker = sync.CircuitBreaker('api', trip=trip.consecutive(1), storage=storage, events=events)
    pipeline = sync.Pipeline(circuit_breaker=breaker, backend=make_fake_backend(clock))

    def fail() -> None:
        raise ConnectionError

    def work() -> str:
        return 'ok'

    with (
        mock.patch.object(storage.client, 'evalsha', side_effect=redis.ConnectionError),
        pytest.raises(ConnectionError),
    ):
        pipeline.call(fail)
    with redis_sync.RedisStorage.from_url(URL, prefix=storage.prefix) as other:
        assert other.circuit_isolate('api') is not None
    clock.advance(1)
    with pytest.raises(VaristorCircuitOpenError):
        pipeline.call(work)
    assert [(type(event), event.reason) for event in seen] == [(CircuitOpened, 'tripped')]
