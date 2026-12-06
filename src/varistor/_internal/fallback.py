"""Fallback: replace a failed outcome with a value or the result of a factory."""

import typing as t

from varistor._internal.context import BaseContext
from varistor._internal.notify import notify
from varistor._internal.sentinel import NOT_SET, NotSet
from varistor.events import Events, FallbackUsed, Listener
from varistor.outcome import Outcome
from varistor.strategies.classifier import ClassifierLike, as_classifier

__all__ = ['BaseFallback', 'BaseFallbackExecutor']

A = t.TypeVar('A')  # factory type of the mode


class BaseFallback(t.Generic[A]):
    """Configuration of Fallback, shared by both modes."""

    @t.overload
    def __init__(
        self,
        *,
        value: t.Any,
        on: ClassifierLike = Exception,
        name: str = 'fallback',
        events: Events | None = None,
        on_fallback: Listener[FallbackUsed] | None = None,
    ) -> None: ...

    @t.overload
    def __init__(
        self,
        *,
        factory: A,
        on: ClassifierLike = Exception,
        name: str = 'fallback',
        events: Events | None = None,
        on_fallback: Listener[FallbackUsed] | None = None,
    ) -> None: ...

    def __init__(
        self,
        *,
        value: t.Any | NotSet = NOT_SET,
        factory: A | None = None,
        on: ClassifierLike = Exception,
        name: str = 'fallback',
        events: Events | None = None,
        on_fallback: Listener[FallbackUsed] | None = None,
    ) -> None:
        if (value is NOT_SET) == (factory is None):
            raise ValueError('pass either value=... or factory=..., exactly one of them')
        self.value = value
        self.factory = factory
        self.on = as_classifier(on)
        self.name = name
        self.events = events
        self.on_fallback = on_fallback

    def __repr__(self) -> str:
        replacement = f'factory={self.factory!r}' if self.factory else f'value={self.value!r}'
        return f'Fallback({replacement}, on={self.on!r})'


P = t.TypeVar('P', bound=BaseFallback[t.Any])


class BaseFallbackExecutor(t.Generic[P]):
    def __init__(self, policy: P) -> None:
        self._policy = policy

    def _used(self, ctx: BaseContext, outcome: Outcome[t.Any]) -> None:
        notify(
            ctx,
            FallbackUsed,
            policy=self._policy.name,
            events=self._policy.events,
            callback=self._policy.on_fallback,
            outcome=outcome,
        )
