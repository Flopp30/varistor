import asyncio
import typing as t
from collections.abc import Callable

import pytest

import varistor.aio.decorate
import varistor.aio.fallback
from tests.factories import Script, make_async_fake_backend, make_fake_backend
from varistor import aio, sync
from varistor.errors import Permanent, VaristorCircuitOpenError
from varistor.events import Event, Events, FallbackUsed
from varistor.outcome import Outcome
from varistor.strategies import backoff, on_result
from varistor.sync.decorate import decorate
from varistor.sync.fallback import FallbackExecutor

RunFallback = Callable[..., t.Any]


@pytest.fixture(params=['sync', 'async'])
def run_fallback(request: pytest.FixtureRequest) -> RunFallback:
    """`run_fallback(fn, events=None, **config)`: call `fn` once through `Fallback(**config)`.

    Each test that takes this fixture runs twice: through `varistor.sync.Fallback`, and
    through `varistor.aio.Fallback` with `fn` wrapped into an `async def`.
    """

    def run_sync(fn: Script, events: Events | None = None, **config: t.Any) -> t.Any:
        executor = FallbackExecutor(sync.Fallback(**config))
        backend = make_fake_backend()
        return decorate(fn, executor, backend=backend, events=events, operation='op')()

    def run_async(fn: Script, events: Events | None = None, **config: t.Any) -> t.Any:
        async def fn_async() -> t.Any:
            return fn()

        wrapped = varistor.aio.decorate.decorate(
            fn_async,
            varistor.aio.fallback.FallbackExecutor(aio.Fallback(**config)),
            backend=make_async_fake_backend(),
            events=events,
            operation='op',
        )
        return asyncio.run(wrapped())

    return run_sync if request.param == 'sync' else run_async


def test_success_passes_through(run_fallback: RunFallback) -> None:
    assert run_fallback(Script('ok'), value='stub') == 'ok'


def test_value_replaces_any_exception_by_default(run_fallback: RunFallback) -> None:
    assert run_fallback(Script(ConnectionError()), value='stub') == 'stub'


def test_none_is_a_value(run_fallback: RunFallback) -> None:
    assert run_fallback(Script(ConnectionError()), value=None) is None


def test_unmatched_exception_passes_through(run_fallback: RunFallback) -> None:
    with pytest.raises(ConnectionError):
        run_fallback(Script(ConnectionError()), value='stub', on=VaristorCircuitOpenError)


def test_permanent_is_replaced_too(run_fallback: RunFallback) -> None:
    assert run_fallback(Script(Permanent(ConnectionError())), value='stub') == 'stub'


def test_unmatched_permanent_leaves_unwrapped(run_fallback: RunFallback) -> None:
    inner = ConnectionError()
    with pytest.raises(ConnectionError) as info:
        run_fallback(Script(Permanent(inner)), value='stub', on=KeyError)
    assert info.value is inner


def test_on_result(run_fallback: RunFallback) -> None:
    assert run_fallback(Script(None), value='stub', on=on_result(lambda r: r is None)) == 'stub'


def test_event(run_fallback: RunFallback) -> None:
    received: list[Event] = []
    events = Events()
    events.subscribe(Event, received.append)
    log: list[str] = []

    def on_fallback(_event: FallbackUsed) -> None:
        log.append('on_fallback')

    run_fallback(Script(ConnectionError()), events=events, value='stub', on_fallback=on_fallback)
    assert log == ['on_fallback']
    [event] = received
    assert isinstance(event, FallbackUsed)
    assert isinstance(event.outcome.exception, ConnectionError)
    assert (event.policy, event.operation) == ('fallback', 'op')


def test_sync_factory() -> None:
    seen: list[t.Any] = []

    def from_cache(ctx: sync.Context, outcome: Outcome[t.Any]) -> str:
        seen.append((ctx.call.args, type(outcome.exception)))
        return 'cached'

    @sync.Fallback(factory=from_cache)
    def fetch(_url: str) -> str:
        raise ConnectionError

    assert fetch('a') == 'cached'
    assert seen == [(('a',), ConnectionError)]


async def test_async_factory() -> None:
    async def from_cache(ctx: aio.Context, _outcome: Outcome[t.Any]) -> str:
        return f'cached {ctx.call.args[0]}'

    @aio.Fallback(factory=from_cache)
    async def fetch(_url: str) -> str:
        raise ConnectionError

    assert await fetch('a') == 'cached a'


def test_failed_factory_keeps_the_original_as_cause() -> None:
    original = ConnectionError()

    def broken(_ctx: sync.Context, _outcome: Outcome[t.Any]) -> str:
        raise KeyError('cache')

    @sync.Fallback(factory=broken)
    def fetch() -> str:
        raise original

    with pytest.raises(KeyError) as info:
        fetch()
    assert info.value.__cause__ is original


async def test_failed_async_factory_keeps_the_original_as_cause() -> None:
    original = ConnectionError()

    async def broken(_ctx: aio.Context, _outcome: Outcome[t.Any]) -> str:
        raise KeyError('cache')

    @aio.Fallback(factory=broken)
    async def fetch() -> str:
        raise original

    with pytest.raises(KeyError) as info:
        await fetch()
    assert info.value.__cause__ is original


def test_factory_kind_must_match_the_mode() -> None:
    async def async_factory(_ctx: aio.Context, _outcome: Outcome[t.Any]) -> str:
        return 'stub'

    def sync_factory(_ctx: sync.Context, _outcome: Outcome[t.Any]) -> str:
        return 'stub'

    with pytest.raises(TypeError, match='sync code needs a def'):
        sync.Pipeline(fallback=sync.Fallback(factory=async_factory))  # type: ignore[arg-type]
    with pytest.raises(TypeError, match='async code needs one'):
        aio.Pipeline(fallback=aio.Fallback(factory=sync_factory))  # type: ignore[arg-type]


def test_value_and_factory_are_exclusive() -> None:
    def factory(_ctx: sync.Context, _outcome: Outcome[t.Any]) -> str:
        return 'stub'

    with pytest.raises(ValueError, match='exactly one'):
        sync.Fallback(value=1, factory=factory)  # type: ignore[call-overload]
    with pytest.raises(ValueError, match='exactly one'):
        sync.Fallback()  # type: ignore[call-overload]


def test_pipeline_falls_back_after_retries() -> None:
    script = Script(ConnectionError(), ConnectionError(), ConnectionError())
    pipeline = sync.Pipeline(
        retry=sync.Retry(backoff=backoff.constant(0)),
        fallback=sync.Fallback(value='stub'),
        backend=make_fake_backend(),
    )
    assert pipeline.call(lambda: script()) == 'stub'
    assert script.calls == 3


def test_repr() -> None:
    assert repr(sync.Fallback(value=None, on=KeyError)) == 'Fallback(value=None, on=on(KeyError))'
