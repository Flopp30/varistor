"""Which outcomes a policy handles: `on(ConnectionError) | on_result(is_none)`."""

import typing as t
from collections.abc import Callable

from varistor.outcome import Outcome
from varistor.strategies._composite import CallableComposite, Combinable

__all__ = ['Classifier', 'ClassifierLike', 'as_classifier', 'on', 'on_result']

E = t.TypeVar('E', bound=Exception)


class Classifier(Combinable['Classifier']):
    """Decides whether an outcome is the one a policy handles. Combine with `|` and `&`."""

    def __call__(self, outcome: Outcome[t.Any]) -> bool:
        """Return whether the policy handles `outcome`."""
        raise NotImplementedError

    def _composite(self, op: str, parts: tuple[t.Any, ...]) -> 'Classifier':
        return _ClassifierComposite(op, parts)


class _ClassifierComposite(CallableComposite, Classifier):
    pass


class _OnException(Classifier):
    def __init__(
        self,
        types: tuple[type[Exception], ...],
        exclude: tuple[type[Exception], ...],
        when: Callable[[t.Any], bool] | None,
    ) -> None:
        self._types = types
        self._exclude = exclude
        self._when = when

    def __call__(self, outcome: Outcome[t.Any]) -> bool:
        exc = outcome.exception
        if not isinstance(exc, self._types) or isinstance(exc, self._exclude):
            return False
        return self._when is None or self._when(exc)

    def __repr__(self) -> str:
        args = [tp.__qualname__ for tp in self._types]
        if self._exclude:
            excluded = ', '.join(tp.__qualname__ for tp in self._exclude)
            args.append(
                f'exclude={excluded}' if len(self._exclude) == 1 else f'exclude=({excluded})'
            )
        if self._when is not None:
            args.append(f'when={self._when!r}')
        return f'on({", ".join(args)})'


class _OnResult(Classifier):
    def __init__(self, predicate: Callable[[t.Any], bool]) -> None:
        self._predicate = predicate

    def __call__(self, outcome: Outcome[t.Any]) -> bool:
        return outcome.exception is None and self._predicate(outcome.result)

    def __repr__(self) -> str:
        return f'on_result({self._predicate!r})'


def on(
    *types: type[E],
    exclude: type[Exception] | tuple[type[Exception], ...] = (),
    when: Callable[[E], bool] | None = None,
) -> Classifier:
    """Match outcomes that failed with an exception of one of `types` (subclasses included).

    Exceptions of the `exclude` types (and their subclasses) do not match. `when` is called
    with an exception that passed both checks; the outcome matches if it returns true, e.g.
    `on(HTTPStatusError, when=lambda e: e.response.status_code >= 500)`.
    """
    if not types:
        raise TypeError('on() needs at least one exception type')
    excluded = exclude if isinstance(exclude, tuple) else (exclude,)
    candidates: tuple[t.Any, ...] = (*types, *excluded)  # checked at runtime, not by type
    for tp in candidates:
        if not (isinstance(tp, type) and issubclass(tp, Exception)):
            got = tp.__qualname__ if isinstance(tp, type) else repr(tp)
            raise TypeError(f'on() expects Exception subclasses, got {got}')
    return _OnException(types, excluded, when)


def on_result(predicate: Callable[[t.Any], bool]) -> Classifier:
    """Match outcomes that returned a value for which `predicate` is true."""
    return _OnResult(predicate)


ClassifierLike: t.TypeAlias = type[Exception] | tuple[type[Exception], ...] | Classifier


def as_classifier(value: ClassifierLike) -> Classifier:
    """Normalize an `on=` argument: an exception type, a tuple of them, or a classifier."""
    if isinstance(value, Classifier):
        return value
    if isinstance(value, tuple):
        return on(*value)
    return on(value)
