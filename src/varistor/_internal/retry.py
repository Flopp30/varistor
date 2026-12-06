"""Retry: repeat failed attempts with pauses between them."""

import typing as t

from varistor._internal.context import BaseContext
from varistor._internal.notify import notify
from varistor.errors import VaristorBulkheadFullError, VaristorCircuitOpenError
from varistor.events import Events, Listener, RetryAttempted, RetryExhausted
from varistor.outcome import Outcome
from varistor.strategies.backoff import Backoff, exponential, jitter
from varistor.strategies.classifier import ClassifierLike, as_classifier
from varistor.strategies.classifier import on as on_exception  # `on` is the name of a parameter
from varistor.strategies.stop import Stop
from varistor.strategies.stop import attempts as stop_attempts

__all__ = ['BaseRetry', 'BaseRetryExecutor']

DEFAULT_ON = on_exception(Exception, exclude=(VaristorCircuitOpenError, VaristorBulkheadFullError))
DEFAULT_BACKOFF = exponential(0.1).cap(5) + jitter(0.1)


class BaseRetry:
    """Configuration and decisions of Retry, shared by both modes."""

    @t.overload
    def __init__(
        self,
        *,
        attempts: int = 3,
        on: ClassifierLike | None = None,
        backoff: Backoff | None = None,
        name: str = 'retry',
        events: Events | None = None,
        on_retry: Listener[RetryAttempted] | None = None,
        on_giveup: Listener[RetryExhausted] | None = None,
    ) -> None: ...

    @t.overload
    def __init__(
        self,
        *,
        stop: Stop,
        on: ClassifierLike | None = None,
        backoff: Backoff | None = None,
        name: str = 'retry',
        events: Events | None = None,
        on_retry: Listener[RetryAttempted] | None = None,
        on_giveup: Listener[RetryExhausted] | None = None,
    ) -> None: ...

    def __init__(
        self,
        *,
        attempts: int | None = None,
        stop: Stop | None = None,
        on: ClassifierLike | None = None,
        backoff: Backoff | None = None,
        name: str = 'retry',
        events: Events | None = None,
        on_retry: Listener[RetryAttempted] | None = None,
        on_giveup: Listener[RetryExhausted] | None = None,
    ) -> None:
        if attempts is not None and stop is not None:
            raise ValueError(
                'pass either attempts=3 or stop=stop.attempts(3) | stop.elapsed(10), not both'
            )
        self.stop = stop if stop is not None else stop_attempts(3 if attempts is None else attempts)
        self.on = DEFAULT_ON if on is None else as_classifier(on)
        self.backoff = DEFAULT_BACKOFF if backoff is None else backoff
        self.name = name
        self.events = events
        self.on_retry = on_retry
        self.on_giveup = on_giveup

    def handles(self, outcome: Outcome[t.Any]) -> bool:
        """Return whether `outcome` is a failure to retry; `Permanent` never is."""
        return not outcome.permanent and self.on(outcome)

    def delay(
        self,
        outcome: Outcome[t.Any],
        attempt: int,
        elapsed: float,
        remaining: float | None = None,
    ) -> float | None:
        """Pause before the next attempt, or `None` when retrying is over.

        Args:
            outcome: Outcome of the failed attempt.
            attempt: Number of attempts made so far.
            elapsed: Seconds since the first attempt started.
            remaining: Seconds left until the deadline, if there is one.
        """
        if self.stop(attempt, elapsed):
            return None
        pause = self.backoff(attempt)
        retry_after = getattr(outcome.exception, 'retry_after', None)
        if isinstance(retry_after, int | float):
            pause = max(pause, retry_after)
        if remaining is not None and pause >= remaining:
            return None
        return pause

    def __repr__(self) -> str:
        return f'Retry(name={self.name!r}, stop={self.stop!r}, on={self.on!r})'


class BaseRetryExecutor:
    def __init__(self, policy: BaseRetry) -> None:
        self._policy = policy

    def _attempted(
        self,
        ctx: BaseContext,
        delay: float,
        outcome: Outcome[t.Any],
    ) -> None:
        notify(
            ctx,
            RetryAttempted,
            policy=self._policy.name,
            events=self._policy.events,
            callback=self._policy.on_retry,
            attempt=ctx.attempt,
            delay=delay,
            outcome=outcome,
        )

    def _exhausted(self, ctx: BaseContext, outcome: Outcome[t.Any]) -> None:
        notify(
            ctx,
            RetryExhausted,
            policy=self._policy.name,
            events=self._policy.events,
            callback=self._policy.on_giveup,
            attempts=ctx.attempt,
            outcome=outcome,
        )
