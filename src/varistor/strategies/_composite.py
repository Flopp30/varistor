"""Combining strategies with `|` and `&`."""

import typing as t

S = t.TypeVar('S')


class Combinable(t.Generic[S]):
    """Strategy that combines with `|` (any part holds) and `&` (every part holds).

    `S` is the public strategy type: `Classifier | Classifier` is a `Classifier`.
    """

    def _composite(self, op: str, parts: tuple[t.Any, ...]) -> S:
        """Build the composite of this strategy type."""
        raise NotImplementedError

    def __or__(self, other: S) -> S:
        return self._composite('|', (*flatten(self, '|'), *flatten(other, '|')))

    def __and__(self, other: S) -> S:
        return self._composite('&', (*flatten(self, '&'), *flatten(other, '&')))


class Composite:
    def __init__(self, op: str, parts: tuple[t.Any, ...]) -> None:
        self.op = op
        self.parts = parts

    def __repr__(self) -> str:
        return '(' + f' {self.op} '.join(map(repr, self.parts)) + ')'


class CallableComposite(Composite):
    """Composite of strategies that are predicates: calls every part with the same arguments."""

    def __call__(self, *args: t.Any) -> bool:
        results = (part(*args) for part in self.parts)
        return any(results) if self.op == '|' else all(results)


def flatten(strategy: t.Any, op: str) -> tuple[t.Any, ...]:
    """Flatten `(a | b) | c` into `(a, b, c)`."""
    if isinstance(strategy, Composite) and strategy.op == op:
        return strategy.parts
    return (strategy,)
