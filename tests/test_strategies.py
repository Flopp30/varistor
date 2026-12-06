import typing as t

import pytest

from varistor.errors import Permanent
from varistor.outcome import Outcome, capture, capture_async
from varistor.strategies import Classifier, on, on_result, trip
from varistor.strategies.classifier import ClassifierLike, as_classifier

OK = Outcome(result=200)
EMPTY = Outcome[t.Any](result=None)
CONNECTION = Outcome[t.Any](exception=ConnectionError())
TIMEOUT = Outcome[t.Any](exception=TimeoutError())
VALUE = Outcome[t.Any](exception=ValueError())
PERMANENT = Outcome[t.Any](exception=ConnectionError(), permanent=True)

transient = on(ConnectionError, TimeoutError)
bad_status = on_result(lambda r: r is not None and r >= 500)


class StatusError(Exception):
    def __init__(self, status: int) -> None:
        super().__init__(status)
        self.status = status


def test_when_looks_at_the_exception() -> None:
    retryable = on(StatusError, when=lambda e: e.status >= 500)
    unavailable = Outcome[t.Any](exception=StatusError(503))
    not_found = Outcome[t.Any](exception=StatusError(404))

    assert retryable(unavailable)
    assert not retryable(not_found)
    assert not retryable(CONNECTION)  # another type: `when` is not called
    assert (transient | retryable)(CONNECTION)


def test_when_runs_after_exclude() -> None:
    seen: list[Exception] = []

    def record(e: OSError) -> bool:
        seen.append(e)
        return True

    classifier = on(OSError, exclude=TimeoutError, when=record)

    assert classifier(CONNECTION)
    assert not classifier(TIMEOUT)
    assert seen == [CONNECTION.exception]


@pytest.mark.parametrize(
    ('classifier', 'matches'),
    [
        (on(ConnectionError), [CONNECTION, PERMANENT]),
        (on(OSError), [CONNECTION, TIMEOUT, PERMANENT]),  # subclasses match
        (transient, [CONNECTION, TIMEOUT, PERMANENT]),
        (on_result(lambda r: r is None), [EMPTY]),  # an exception is never a result
        (transient | on_result(lambda r: r is None), [EMPTY, CONNECTION, TIMEOUT, PERMANENT]),
        (on(Exception, exclude=ValueError), [CONNECTION, TIMEOUT, PERMANENT]),
        (on(OSError, exclude=(ConnectionError, TimeoutError)), []),
        (on(Exception, exclude=OSError) | transient, [CONNECTION, TIMEOUT, VALUE, PERMANENT]),
        (on(OSError) & on(ConnectionError), [CONNECTION, PERMANENT]),
        (on(ConnectionError) & on(OSError), [CONNECTION, PERMANENT]),
        (on(ValueError) & on(OSError), []),
    ],
)
def test_classifier_table(classifier: Classifier, matches: list[Outcome[t.Any]]) -> None:
    outcomes = [OK, EMPTY, CONNECTION, TIMEOUT, VALUE, PERMANENT]
    assert [o for o in outcomes if classifier(o)] == matches


def test_result_classifier() -> None:
    assert bad_status(Outcome(result=503))
    assert not bad_status(Outcome(result=200))


def test_repr() -> None:
    assert repr(transient & on(OSError, exclude=PermissionError)) == (
        '(on(ConnectionError, TimeoutError) & on(OSError, exclude=PermissionError))'
    )
    assert repr(on(Exception, exclude=(KeyError, ValueError))) == (
        'on(Exception, exclude=(KeyError, ValueError))'
    )

    def is_server(e: StatusError) -> bool:
        return e.status >= 500

    assert repr(on(StatusError, when=is_server)) == f'on(StatusError, when={is_server!r})'
    assert repr(on(ValueError) | on(KeyError)) == '(on(ValueError) | on(KeyError))'
    assert repr(on_result(bool)).startswith('on_result(')


@pytest.mark.parametrize('bad', [(), (KeyboardInterrupt,), (int,), ('ValueError',)])
def test_on_rejects_non_exceptions(bad: tuple[t.Any, ...]) -> None:
    with pytest.raises(TypeError):
        on(*bad)


@pytest.mark.parametrize(
    ('bad', 'shown'),
    [(KeyboardInterrupt, 'got KeyboardInterrupt'), ('ValueError', "got 'ValueError'")],
)
def test_on_error_names_the_bad_type(bad: t.Any, shown: str) -> None:
    with pytest.raises(TypeError, match=shown):
        on(bad)


@pytest.mark.parametrize('bad', [KeyboardInterrupt, (ValueError, int)])
def test_on_rejects_non_exception_exclude(bad: t.Any) -> None:
    with pytest.raises(TypeError):
        on(Exception, exclude=bad)


@pytest.mark.parametrize(
    'value',
    [ConnectionError, (ConnectionError, TimeoutError), on(ConnectionError)],
)
def test_as_classifier(value: ClassifierLike) -> None:
    classifier = as_classifier(value)
    assert classifier(CONNECTION)
    assert not classifier(VALUE)


def test_as_classifier_keeps_classifier() -> None:
    assert as_classifier(transient) is transient


def test_custom_classifier() -> None:
    class Always(Classifier):
        def __call__(self, outcome: Outcome[t.Any]) -> bool:
            return True

    assert (Always() & on(ValueError))(VALUE)
    assert (Always() | on(ValueError))(OK)


def test_unwrap_result() -> None:
    assert OK.unwrap() == 200
    assert EMPTY.unwrap() is None


def test_unwrap_exception() -> None:
    error = ValueError('boom')
    with pytest.raises(ValueError, match='boom') as info:
        Outcome[t.Any](exception=error).unwrap()
    assert info.value is error


def test_unwrap_permanent_rewraps() -> None:
    error = ValueError('boom')
    with pytest.raises(Permanent) as info:
        Outcome[t.Any](exception=error, permanent=True).unwrap()
    assert info.value.exc is error


def _raise(exc: Exception) -> t.NoReturn:
    raise exc


def test_capture() -> None:
    assert capture(lambda: 1) == Outcome(result=1)
    error = ValueError()
    assert capture(lambda: _raise(error)) == Outcome(exception=error)
    assert capture(lambda: _raise(Permanent(error))) == Outcome(exception=error, permanent=True)


def test_capture_does_not_catch_base_exceptions() -> None:
    with pytest.raises(KeyboardInterrupt):
        capture(lambda: _raise(KeyboardInterrupt()))  # type: ignore[arg-type]


async def test_capture_async() -> None:
    error = ValueError()

    async def ok() -> int:
        return 1

    async def fail() -> int:
        raise error

    async def permanent() -> int:
        raise Permanent(error)

    assert await capture_async(ok) == Outcome(result=1)
    assert await capture_async(fail) == Outcome(exception=error)
    assert await capture_async(permanent) == Outcome(exception=error, permanent=True)


def test_longest_window_of_a_trip() -> None:
    assert trip.consecutive(3).longest_window() == 0
    windows = trip.consecutive(3) | trip.slow_calls(1, rate=0.5, window=30)
    assert (windows & trip.failure_rate(0.5, window=90)).longest_window() == 90
