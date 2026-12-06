import asyncio
import inspect
import typing as t
from collections.abc import Awaitable, Callable

import pytest

import varistor.aio.decorate
import varistor.aio.retry
from tests.factories import Script, make_async_fake_backend, make_fake_backend
from varistor import aio, sync
from varistor._internal.retry import DEFAULT_BACKOFF
from varistor.errors import (
    Permanent,
    VaristorBulkheadFullError,
    VaristorCircuitOpenError,
    VaristorRateLimitedError,
    VaristorTimeoutError,
)
from varistor.events import Event, Events, RetryAttempted, RetryExhausted
from varistor.outcome import Outcome
from varistor.strategies import backoff, on, on_result, stop
from varistor.sync.decorate import decorate
from varistor.sync.retry import RetryExecutor
from varistor.testing import FakeClock

NO_PAUSE = backoff.constant(0)
ONE_SECOND = backoff.constant(1)

RunRetry = Callable[..., t.Any]


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture(params=['sync', 'async'])
def run_retry(request: pytest.FixtureRequest, clock: FakeClock) -> RunRetry:
    """`run_retry(policy, fn, events=None)`: call `fn` once through `policy` on `clock`.

    Each test that takes this fixture runs twice: through `RetryExecutor`, and through
    `varistor.aio.retry.RetryExecutor` with `fn` wrapped into an `async def`.
    """

    def run_sync(policy: sync.Retry, fn: Script, events: Events | None = None) -> t.Any:
        backend = make_fake_backend(clock)
        return decorate(fn, RetryExecutor(policy), backend=backend, events=events, operation='op')()

    def run_async(policy: sync.Retry, fn: Script, events: Events | None = None) -> t.Any:
        async def fn_async() -> t.Any:
            return fn()

        backend = make_async_fake_backend(clock)
        wrapped = varistor.aio.decorate.decorate(
            fn_async,
            varistor.aio.retry.RetryExecutor(policy),
            backend=backend,
            events=events,
            operation='op',
        )
        return asyncio.run(wrapped())

    return run_sync if request.param == 'sync' else run_async


def test_success_is_not_retried(run_retry: RunRetry, clock: FakeClock) -> None:
    fn = Script('ok')
    assert run_retry(sync.Retry(), fn) == 'ok'
    assert fn.calls == 1


def test_retries_until_success(run_retry: RunRetry, clock: FakeClock) -> None:
    fn = Script(ConnectionError(), ConnectionError(), 'ok')
    assert run_retry(sync.Retry(backoff=ONE_SECOND), fn) == 'ok'
    assert fn.calls == 3
    assert clock.now() == 2


def test_exhausted_raises_last_exception(run_retry: RunRetry, clock: FakeClock) -> None:
    last = ConnectionError('third')
    fn = Script(ConnectionError('first'), ConnectionError('second'), last)
    with pytest.raises(ConnectionError) as info:
        run_retry(sync.Retry(backoff=NO_PAUSE), fn)
    assert info.value is last
    assert fn.calls == 3


def test_attempts(run_retry: RunRetry) -> None:
    fn = Script(*[ValueError()] * 5)
    with pytest.raises(ValueError):  # noqa: PT011
        run_retry(sync.Retry(attempts=5, backoff=NO_PAUSE), fn)
    assert fn.calls == 5


def test_unmatched_exception_is_not_retried(run_retry: RunRetry) -> None:
    fn = Script(ValueError(), 'ok')
    with pytest.raises(ValueError):  # noqa: PT011
        run_retry(sync.Retry(on=KeyError, backoff=NO_PAUSE), fn)
    assert fn.calls == 1


@pytest.mark.parametrize(
    ('exc', 'calls'),
    [
        (VaristorCircuitOpenError(1), 1),
        (VaristorBulkheadFullError(), 1),
        (VaristorTimeoutError(), 3),
        (VaristorRateLimitedError(0), 3),
        (ValueError(), 3),
    ],
)
def test_default_on(run_retry: RunRetry, exc: Exception, calls: int) -> None:
    fn = Script(*[exc] * 3)
    with pytest.raises(type(exc)):
        run_retry(sync.Retry(backoff=NO_PAUSE), fn)
    assert fn.calls == calls


def test_permanent_is_never_retried(run_retry: RunRetry) -> None:
    inner = ConnectionError()
    fn = Script(Permanent(inner), 'ok')
    with pytest.raises(ConnectionError) as info:
        run_retry(sync.Retry(on=on(Exception), backoff=NO_PAUSE), fn)
    assert info.value is inner
    assert fn.calls == 1


def test_retry_on_result_returns_last_result(run_retry: RunRetry) -> None:
    fn = Script(None, None, None)
    assert run_retry(sync.Retry(on=on_result(lambda r: r is None), backoff=NO_PAUSE), fn) is None
    assert fn.calls == 3


def test_retry_after_lengthens_pause(run_retry: RunRetry, clock: FakeClock) -> None:
    fn = Script(VaristorRateLimitedError(retry_after=5), 'ok')
    assert run_retry(sync.Retry(backoff=ONE_SECOND), fn) == 'ok'
    assert clock.now() == 5


def test_stop_elapsed(run_retry: RunRetry) -> None:
    fn = Script(*[ValueError()] * 10)
    with pytest.raises(ValueError):  # noqa: PT011
        run_retry(sync.Retry(stop=stop.elapsed(2.5), backoff=ONE_SECOND), fn)
    assert fn.calls == 4


def test_events(run_retry: RunRetry) -> None:
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    fn = Script(ValueError(), ValueError(), ValueError())
    with pytest.raises(ValueError):  # noqa: PT011
        run_retry(sync.Retry(backoff=ONE_SECOND), fn, events=events)
    assert [type(e) for e in received] == [RetryAttempted, RetryAttempted, RetryExhausted]
    first, second, exhausted = received
    assert isinstance(first, RetryAttempted)
    assert (first.attempt, first.delay, first.time) == (1, 1, 0)
    assert isinstance(second, RetryAttempted)
    assert (second.attempt, second.time) == (2, 1)
    assert isinstance(exhausted, RetryExhausted)
    assert exhausted.attempts == 3
    assert isinstance(exhausted.outcome.exception, ValueError)
    assert first.policy == 'retry'
    assert first.operation == 'op'


def test_callbacks_come_before_policy_events(run_retry: RunRetry) -> None:
    log: list[str] = []
    events = Events()
    events.subscribe(Event, lambda e: log.append(f'events {type(e).__name__}'))
    policy = sync.Retry(
        attempts=2,
        backoff=NO_PAUSE,
        name='payments',
        events=events,
        on_retry=lambda e: log.append('on_retry'),
        on_giveup=lambda e: log.append('on_giveup'),
    )
    pipeline_events = Events()
    pipeline_events.subscribe(Event, lambda e: log.append('pipeline'))
    with pytest.raises(ValueError):  # noqa: PT011
        run_retry(policy, Script(ValueError(), ValueError()), events=pipeline_events)
    assert log == [
        'on_retry',
        'events RetryAttempted',
        'on_giveup',
        'events RetryExhausted',
    ]


def test_no_event_without_retry(run_retry: RunRetry) -> None:
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    with pytest.raises(KeyError):
        run_retry(sync.Retry(on=ValueError), Script(KeyError()), events=events)
    assert received == []


async def test_deadline_stops_retrying() -> None:
    clock = FakeClock()
    fn = Script(ValueError(), ValueError(), 'ok')
    retry = varistor.aio.retry.RetryExecutor(sync.Retry(backoff=ONE_SECOND))

    async def with_deadline(
        ctx: aio.Context,
        call_next: Callable[[aio.Context], Awaitable[t.Any]],
    ) -> t.Any:
        ctx.deadline = ctx.backend.now() + 1.5
        return await retry(ctx, call_next)

    async def call() -> t.Any:
        return fn()

    wrapped = varistor.aio.decorate.decorate(
        call,
        with_deadline,
        backend=make_async_fake_backend(clock),
    )
    with pytest.raises(ValueError):  # noqa: PT011
        await wrapped()
    assert fn.calls == 2
    assert clock.now() == 1


def test_attempts_and_stop_are_exclusive() -> None:
    with pytest.raises(ValueError, match='either attempts=3 or stop='):
        sync.Retry(attempts=3, stop=stop.attempts(3))  # type: ignore[call-overload]


def test_delay() -> None:
    retry = sync.Retry(attempts=3, backoff=ONE_SECOND)
    failed = Outcome[t.Any](exception=ValueError())
    assert retry.delay(failed, 1, 0) == 1
    assert retry.delay(failed, 3, 0) is None
    assert retry.delay(failed, 1, 0, remaining=1) is None
    assert retry.delay(failed, 1, 0, remaining=1.1) == 1


def test_default_backoff() -> None:
    assert 0.1 <= DEFAULT_BACKOFF(1) < 0.2
    assert 0.2 <= DEFAULT_BACKOFF(2) < 0.3
    assert 5 <= DEFAULT_BACKOFF(100) < 5.1


def test_decorator_sync() -> None:
    fn = Script(ValueError(), 'ok')

    @sync.Retry(backoff=NO_PAUSE)
    def call(x: int) -> str:
        """Doc."""
        return f'{fn()}{x}'

    assert call(1) == 'ok1'
    assert fn.calls == 2
    assert call.__doc__ == 'Doc.'


def test_decorator_async() -> None:
    fn = Script(ValueError(), 'ok')

    @aio.Retry(backoff=NO_PAUSE)
    async def call(x: int) -> str:
        return f'{fn()}{x}'

    assert inspect.iscoroutinefunction(call)
    assert asyncio.run(call(1)) == 'ok1'
    assert fn.calls == 2


def test_repr() -> None:
    assert repr(sync.Retry(attempts=2, on=ValueError)) == (
        "Retry(name='retry', stop=stop.attempts(2), on=on(ValueError))"
    )
