"""Sentry integration against the real sentry-sdk, with envelopes kept in memory."""

import importlib
import sys
import typing as t
from collections.abc import Iterator
from unittest import mock

import pytest
import sentry_sdk
from sentry_sdk.transport import Transport

from varistor import aio, sync
from varistor.events import Events
from varistor.integrations.sentry import _common
from varistor.integrations.sentry import aio as sentry_aio
from varistor.integrations.sentry import sync as sentry_sync
from varistor.strategies import backoff, on_result


class Envelopes(Transport):
    def __init__(self) -> None:
        super().__init__()
        self.items: list[t.Any] = []

    def capture_envelope(self, envelope: t.Any) -> None:
        self.items.extend(envelope.items)

    def spans(self) -> list[tuple[str, dict[str, t.Any]]]:
        """`(op, data)` of the sent spans: span items on 3.x, transaction spans on 2.x."""
        found = []
        for item in self.items:
            payload = item.payload.json
            if item.type == 'span':
                for span in payload['items']:
                    attrs = {key: value['value'] for key, value in span['attributes'].items()}
                    found.append((attrs.pop('sentry.op', ''), attrs))
            elif item.type == 'transaction':
                found += [(span.get('op', ''), span.get('data', {})) for span in payload['spans']]
        return [(op, data) for op, data in found if op.startswith('varistor.')]

    def breadcrumbs(self) -> list[dict[str, t.Any]]:
        events = [item.payload.json for item in self.items if item.type == 'event']
        return [crumb for event in events for crumb in event['breadcrumbs']['values']]


@pytest.fixture
def envelopes() -> Iterator[Envelopes]:
    transport = Envelopes()
    sentry_sdk.init(dsn='https://key@sentry.invalid/1', transport=transport, traces_sample_rate=1)
    with sentry_sdk.isolation_scope() as scope, sentry_sdk.new_scope() as current:
        scope.clear_breadcrumbs()  # older 2.x keep them in the current scope too
        current.clear_breadcrumbs()
        yield transport
    sentry_sdk.init()


def request() -> t.ContextManager[t.Any]:
    """Root span of a request; sentry-sdk 2.x sends child spans only inside a transaction."""
    start_transaction = getattr(sentry_sdk, 'start_transaction', None)
    if start_transaction is None:
        return sentry_sdk.start_span(name='request')
    root: t.ContextManager[t.Any] = start_transaction(name='request')
    return root


def flush() -> None:
    sentry_sdk.capture_message('done')
    sentry_sdk.flush()


NO_PAUSE = backoff.constant(0)


def test_spans_and_breadcrumbs(envelopes: Envelopes) -> None:
    events = Events()
    calls = []

    @sync.Pipeline(
        retry=sync.Retry(attempts=2, backoff=NO_PAUSE),
        middleware=[sentry_sync.instrument(events)],
        events=events,
    )
    def fetch() -> int:
        calls.append(1)
        if len(calls) == 1:
            raise ConnectionError('refused')
        return 200

    with request():
        assert fetch() == 200
    flush()

    attempts = [
        data['varistor.attempt'] for op, data in envelopes.spans() if op == _common.ATTEMPT_OP
    ]
    assert sorted(attempts) == [1, 2]
    assert sum(op == _common.OPERATION_OP for op, _ in envelopes.spans()) == 1
    [crumb] = envelopes.breadcrumbs()
    assert crumb['category'] == 'varistor.retry'
    assert crumb['message'] == 'RetryAttempted'
    assert crumb['data']['exception'] == "ConnectionError('refused')"
    assert crumb['data']['attempt'] == 1


async def test_async_spans(envelopes: Envelopes) -> None:
    @aio.Pipeline(middleware=[sentry_aio.SentryMiddleware()])
    async def fetch() -> int:
        return 200

    with request():
        assert await fetch() == 200
    flush()

    assert sorted(op for op, _ in envelopes.spans()) == [_common.ATTEMPT_OP, _common.OPERATION_OP]


async def test_async_instrument_subscribes_breadcrumbs(envelopes: Envelopes) -> None:
    events = Events()
    fallback = aio.Fallback(value=0)

    @aio.Pipeline(fallback=fallback, middleware=[sentry_aio.instrument(events)], events=events)
    async def fetch() -> int:
        raise ConnectionError('refused')

    assert await fetch() == 0
    flush()

    [crumb] = envelopes.breadcrumbs()
    assert (crumb['category'], crumb['message']) == ('varistor.fallback', 'FallbackUsed')


def test_breadcrumb_of_a_result(envelopes: Envelopes) -> None:
    events = Events()
    retry = sync.Retry(attempts=2, on=on_result(lambda code: code == 503), backoff=NO_PAUSE)

    @sync.Pipeline(retry=retry, middleware=[sentry_sync.instrument(events)], events=events)
    def fetch() -> int:
        return 503

    assert fetch() == 503
    flush()

    assert [crumb['data'].get('result') for crumb in envelopes.breadcrumbs()] == ['int', 'int']


@pytest.mark.parametrize(
    ('version', 'call', 'data'),
    [
        ('3.0.0', mock.call(name='f', attributes={'sentry.op': 'op', 'n': 1}), []),
        ('2.40.0', mock.call(op='op', name='f'), [mock.call('n', 1)]),
    ],
)
def test_span_on_each_major_version(version: str, call: t.Any, data: list[t.Any]) -> None:
    """Both branches run here; CI also runs this file against real sentry-sdk 2.x."""
    start_span = mock.MagicMock()
    with (
        mock.patch('sentry_sdk.VERSION', version),
        mock.patch('sentry_sdk.start_span', start_span),
    ):
        span: t.Any = _common.start_span('f', 'op', {'n': 1})
    assert start_span.call_args == call
    assert span is start_span.return_value
    assert start_span.return_value.set_data.call_args_list == data


@pytest.mark.parametrize(
    'module',
    ['varistor.integrations.sentry.sync', 'varistor.integrations.sentry.aio'],
)
def test_without_sentry_sdk_the_import_says_what_to_install(module: str) -> None:
    missing = {name: None for name in sys.modules if name.split('.')[0] == 'sentry_sdk'}
    with mock.patch.dict(sys.modules, missing):
        del sys.modules[module]
        with pytest.raises(ImportError, match=r"pip install 'varistor\[sentry\]'"):
            importlib.import_module(module)
