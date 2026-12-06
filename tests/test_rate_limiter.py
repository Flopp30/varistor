import asyncio

import pytest

from tests.factories import make_async_fake_backend, make_ctx, make_fake_backend
from varistor import aio, sync
from varistor.errors import VaristorRateLimitedError
from varistor.events import (
    CallRejected,
    Event,
    Events,
    RateLimiterStorageFailed,
    RateLimiterStorageRecovered,
    RateLimitWaited,
)
from varistor.strategies import Rate, backoff, rate
from varistor.testing import FakeClock

ONE_PER_SECOND = rate.token_bucket(1, per=1)


def ok() -> str:
    return 'ok'


def test_rejects_with_retry_after() -> None:
    pipeline = sync.Pipeline(
        rate_limiter=sync.RateLimiter(ONE_PER_SECOND),
        backend=make_fake_backend(),
    )
    assert pipeline.call(ok) == 'ok'
    with pytest.raises(VaristorRateLimitedError) as info:
        pipeline.call(ok)
    assert info.value.retry_after == 1


def test_permit_refills_with_time() -> None:
    clock = FakeClock()
    pipeline = sync.Pipeline(
        rate_limiter=sync.RateLimiter(ONE_PER_SECOND),
        backend=make_fake_backend(clock),
    )
    pipeline.call(ok)
    clock.advance(1)
    assert pipeline.call(ok) == 'ok'


def test_waits_up_to_max_wait() -> None:
    clock = FakeClock()
    limiter = sync.RateLimiter(ONE_PER_SECOND, max_wait=1)
    pipeline = sync.Pipeline(rate_limiter=limiter, backend=make_fake_backend(clock))
    pipeline.call(ok)
    assert pipeline.call(ok) == 'ok'
    assert clock.now() == 1


def test_key_splits_the_limit() -> None:
    def by_tenant(ctx: sync.Context | aio.Context) -> str:
        return str(ctx.call.arguments['tenant'])

    @sync.Pipeline(
        rate_limiter=sync.RateLimiter(ONE_PER_SECOND, key=by_tenant),
        backend=make_fake_backend(),
    )
    def work(tenant: str) -> str:
        return tenant

    assert work('a') == 'a'
    assert work('b') == 'b'
    with pytest.raises(VaristorRateLimitedError):
        work('a')


def test_storage_key() -> None:
    limiter = sync.RateLimiter(ONE_PER_SECOND, key=lambda ctx: 'acme', name='api')
    assert limiter.storage_key(make_ctx()) == 'api:acme'
    assert sync.RateLimiter(ONE_PER_SECOND).storage_key(make_ctx()) == 'rate_limiter'


def test_wait_event() -> None:
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    log: list[str] = []
    limiter = sync.RateLimiter(ONE_PER_SECOND, max_wait=1, on_wait=lambda e: log.append('on_wait'))
    pipeline = sync.Pipeline(rate_limiter=limiter, events=events, backend=make_fake_backend())
    pipeline.call(ok)  # takes the token at once: no event
    pipeline.call(ok)  # waits 1 s
    assert log == ['on_wait']
    [event] = received
    assert isinstance(event, RateLimitWaited)
    assert (event.policy, event.key, event.delay) == ('rate_limiter', 'rate_limiter', 1)


def test_reject_event() -> None:
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    log: list[str] = []
    limiter = sync.RateLimiter(ONE_PER_SECOND, on_reject=lambda e: log.append('on_reject'))
    pipeline = sync.Pipeline(rate_limiter=limiter, events=events, backend=make_fake_backend())
    pipeline.call(ok)
    with pytest.raises(VaristorRateLimitedError):
        pipeline.call(ok)
    assert log == ['on_reject']
    [event] = received
    assert isinstance(event, CallRejected)
    assert (event.policy, event.reason) == ('rate_limiter', 'rate_limited')


def test_retry_waits_for_retry_after() -> None:
    clock = FakeClock()
    limiter = sync.RateLimiter(rate.token_bucket(1, per=5))
    pipeline = sync.Pipeline(
        retry=sync.Retry(backoff=backoff.constant(0)),
        rate_limiter=limiter,
        backend=make_fake_backend(clock),
    )
    pipeline.call(ok)
    assert pipeline.call(ok) == 'ok'
    assert clock.now() == 5


def test_decorator() -> None:
    @sync.RateLimiter(rate.token_bucket(1, per=60))
    def work() -> str:
        return 'ok'

    @aio.RateLimiter(rate.token_bucket(1, per=60))
    async def work_async() -> str:
        return 'ok'

    assert work() == 'ok'
    with pytest.raises(VaristorRateLimitedError):
        work()
    assert asyncio.run(work_async()) == 'ok'
    with pytest.raises(VaristorRateLimitedError):
        asyncio.run(work_async())


async def test_async_waits_up_to_max_wait() -> None:
    clock = FakeClock()
    limiter = aio.RateLimiter(ONE_PER_SECOND, max_wait=1)
    pipeline = aio.Pipeline(rate_limiter=limiter, backend=make_async_fake_backend(clock))

    async def work() -> str:
        return 'ok'

    await pipeline.call(work)
    assert await pipeline.call(work) == 'ok'
    assert clock.now() == 1


async def test_async_does_not_wait_past_the_deadline() -> None:
    clock = FakeClock()
    pipeline = aio.Pipeline(
        total_attempts_timeout=aio.Timeout(0.5),
        rate_limiter=aio.RateLimiter(ONE_PER_SECOND, max_wait=10),
        backend=make_async_fake_backend(clock),
    )

    async def work() -> str:
        return 'ok'

    await pipeline.call(work)
    with pytest.raises(VaristorRateLimitedError) as info:
        await pipeline.call(work)
    assert info.value.retry_after == 1
    assert clock.now() == 0


class AsyncStorage:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Rate, float, float]] = []

    async def rate_acquire(self, key: str, limit: Rate, now: float, max_wait: float) -> float:
        self.calls.append((key, limit, now, max_wait))
        return 0


async def test_async_storage() -> None:
    storage = AsyncStorage()
    pipeline = aio.Pipeline(
        rate_limiter=aio.RateLimiter(ONE_PER_SECOND, max_wait=2, storage=storage),
        backend=make_async_fake_backend(),
    )

    async def work() -> str:
        return 'ok'

    assert await pipeline.call(work) == 'ok'
    assert storage.calls == [('rate_limiter', ONE_PER_SECOND, 0, 2)]


def test_mode_mismatch() -> None:
    with pytest.raises(TypeError, match=r'varistor\.sync needs varistor\.sync\.RateLimiter'):
        sync.Pipeline(rate_limiter=aio.RateLimiter(ONE_PER_SECOND))  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=r'varistor\.aio needs varistor\.aio\.RateLimiter'):
        aio.Pipeline(rate_limiter=sync.RateLimiter(ONE_PER_SECOND))  # type: ignore[arg-type]

    async def work_async() -> None:
        pass

    with pytest.raises(TypeError, match=r'use varistor\.aio'):
        sync.RateLimiter(ONE_PER_SECOND)(work_async)
    with pytest.raises(TypeError, match=r'use varistor\.sync'):
        aio.RateLimiter(ONE_PER_SECOND)(lambda: None)


def test_validation() -> None:
    with pytest.raises(ValueError, match='max_wait'):
        sync.RateLimiter(ONE_PER_SECOND, max_wait=-1)
    with pytest.raises(ValueError, match='max_wait'):
        aio.RateLimiter(ONE_PER_SECOND, max_wait=-1)
    with pytest.raises(ValueError, match='when_storage_down'):
        sync.RateLimiter(ONE_PER_SECOND, when_storage_down='ignore')  # type: ignore[arg-type]


def test_repr() -> None:
    limiter = aio.RateLimiter(rate.sliding_window(5, per=60), max_wait=0.5)
    assert repr(limiter) == 'RateLimiter(rate.sliding_window(5, per=60), max_wait=0.5)'


class FlakyStorage:
    """Storage that fails while `down`, and lets every call through otherwise."""

    def __init__(self) -> None:
        self.down = True

    def rate_acquire(self, key: str, limit: Rate, now: float, max_wait: float) -> float:
        if self.down:
            raise ConnectionError('storage is down')
        return 0


def test_local_limit_while_the_storage_is_down() -> None:
    storage = FlakyStorage()
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    failed: list[RateLimiterStorageFailed] = []
    limiter = sync.RateLimiter(ONE_PER_SECOND, storage=storage, on_storage_error=failed.append)
    pipeline = sync.Pipeline(rate_limiter=limiter, events=events, backend=make_fake_backend())
    assert pipeline.call(ok) == 'ok'
    with pytest.raises(VaristorRateLimitedError):
        pipeline.call(ok)  # the limit of this process is used up
    storage.down = False
    assert pipeline.call(ok) == 'ok'  # the storage lets it through
    assert [type(e) for e in received] == [
        RateLimiterStorageFailed,
        CallRejected,
        RateLimiterStorageRecovered,
    ]
    assert len(failed) == 1  # once per outage
    assert isinstance(failed[0].outcome.exception, ConnectionError)


def test_allow_while_the_storage_is_down() -> None:
    limiter = sync.RateLimiter(ONE_PER_SECOND, when_storage_down='allow', storage=FlakyStorage())
    pipeline = sync.Pipeline(rate_limiter=limiter, backend=make_fake_backend())
    assert [pipeline.call(ok) for _ in range(3)] == ['ok'] * 3


def test_reject_while_the_storage_is_down() -> None:
    limiter = sync.RateLimiter(ONE_PER_SECOND, when_storage_down='reject', storage=FlakyStorage())
    pipeline = sync.Pipeline(rate_limiter=limiter, backend=make_fake_backend())
    with pytest.raises(VaristorRateLimitedError) as info:
        pipeline.call(ok)
    assert info.value.retry_after == 0


class AsyncFlakyStorage:
    """Async face of `FlakyStorage`."""

    def __init__(self) -> None:
        self.storage = FlakyStorage()

    async def rate_acquire(self, key: str, limit: Rate, now: float, max_wait: float) -> float:
        return self.storage.rate_acquire(key, limit, now, max_wait)


async def test_async_local_limit_while_the_storage_is_down() -> None:
    storage = AsyncFlakyStorage()
    limiter = aio.RateLimiter(ONE_PER_SECOND, storage=storage)
    pipeline = aio.Pipeline(rate_limiter=limiter, backend=make_async_fake_backend())

    async def work() -> str:
        return 'ok'

    assert await pipeline.call(work) == 'ok'
    with pytest.raises(VaristorRateLimitedError):
        await pipeline.call(work)
    storage.storage.down = False
    assert await pipeline.call(work) == 'ok'
