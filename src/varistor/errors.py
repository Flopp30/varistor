__all__ = [
    'Permanent',
    'VaristorBulkheadFullError',
    'VaristorCircuitOpenError',
    'VaristorError',
    'VaristorRateLimitedError',
    'VaristorStorageUnavailableError',
    'VaristorTimeoutError',
]


class VaristorError(Exception):
    """Base class for failures raised by varistor policies."""


class VaristorCircuitOpenError(VaristorError):
    """The circuit breaker is open: the call was rejected without invoking the function."""

    def __init__(self, retry_after: float) -> None:
        super().__init__(retry_after)
        self.retry_after = retry_after

    def __str__(self) -> str:
        return f'circuit is open, retry after {self.retry_after:.3f}s'


class VaristorStorageUnavailableError(VaristorError):
    """The storage failed recently and is not tried again for `retry_after` seconds."""

    def __init__(self, retry_after: float) -> None:
        super().__init__(retry_after)
        self.retry_after = retry_after

    def __str__(self) -> str:
        return f'storage is unavailable, retry after {self.retry_after:.3f}s'


class VaristorBulkheadFullError(VaristorError):
    """The bulkhead is full: no free slot was available."""


class VaristorRateLimitedError(VaristorError):
    """The rate limit is exhausted: the call was rejected."""

    def __init__(self, retry_after: float) -> None:
        super().__init__(retry_after)
        self.retry_after = retry_after

    def __str__(self) -> str:
        return f'rate limit exceeded, retry after {self.retry_after:.3f}s'


class VaristorTimeoutError(VaristorError, TimeoutError):
    """The timeout expired."""


class Permanent(Exception):
    """Signal "do not retry": `raise Permanent(exc)` from user code.

    Not a `VaristorError` subclass: it is raised by the user, not by a policy.
    """

    def __init__(self, exc: Exception) -> None:
        super().__init__(exc)
        self.exc = exc
