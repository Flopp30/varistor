import pickle

import pytest

from varistor.errors import (
    Permanent,
    VaristorBulkheadFullError,
    VaristorCircuitOpenError,
    VaristorError,
    VaristorRateLimitedError,
    VaristorTimeoutError,
)


@pytest.mark.parametrize(
    'error',
    [
        VaristorCircuitOpenError(1.5),
        VaristorBulkheadFullError(),
        VaristorRateLimitedError(0.25),
        VaristorTimeoutError(),
    ],
)
def test_failures_are_varistor_errors(error: VaristorError) -> None:
    assert isinstance(error, VaristorError)


def test_timeout_error_is_builtin_timeout_error() -> None:
    with pytest.raises(TimeoutError):
        raise VaristorTimeoutError


def test_permanent_is_not_varistor_error() -> None:
    signal = Permanent(ValueError('bad input'))
    assert isinstance(signal, Exception)
    assert not isinstance(signal, VaristorError)


def test_permanent_keeps_exception() -> None:
    cause = ValueError('bad input')
    signal = Permanent(cause)
    assert signal.exc is cause
    assert str(signal) == 'bad input'


@pytest.mark.parametrize(
    ('error', 'message'),
    [
        (VaristorCircuitOpenError(1.5), 'circuit is open, retry after 1.500s'),
        (VaristorRateLimitedError(0.25), 'rate limit exceeded, retry after 0.250s'),
    ],
)
def test_retry_after(
    error: VaristorCircuitOpenError | VaristorRateLimitedError,
    message: str,
) -> None:
    assert str(error) == message
    restored = pickle.loads(pickle.dumps(error))
    assert type(restored) is type(error)
    assert restored.retry_after == error.retry_after


def test_permanent_pickles() -> None:
    restored = pickle.loads(pickle.dumps(Permanent(ValueError('bad input'))))
    assert isinstance(restored.exc, ValueError)
    assert str(restored.exc) == 'bad input'
