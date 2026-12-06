"""Chain assembly: slot executors and middleware points folded into one step."""

import typing as t
from collections.abc import Callable, Sequence

C = t.TypeVar('C')
M = t.TypeVar('M')

Handler = Callable[[C, Callable[[C], t.Any]], t.Any]


def assemble(
    slots: Sequence[tuple[str, Handler[C] | None]],
    middleware: Sequence[M],
    base: type[M],
) -> Handler[C]:
    """One step `(ctx, call_next)` from slots in canonical order, outermost first.

    Empty slots (`None`) add nothing, not even their middleware point; they only keep
    the position of `attempt`, which goes right inside `retry`.
    """
    layers: list[Handler[C]] = overridden(middleware, base, 'operation')
    for name, executor in slots:
        if executor is not None:
            layers += overridden(middleware, base, name)
            layers.append(executor)
        if name == 'retry':
            layers += overridden(middleware, base, 'attempt')
    layers += overridden(middleware, base, 'call')

    def step(ctx: C, call_next: Callable[[C], t.Any]) -> t.Any:
        for layer in reversed(layers):
            call_next = _bind(layer, call_next)
        return call_next(ctx)

    return step


def _bind(layer: Handler[C], call_next: Callable[[C], t.Any]) -> Callable[[C], t.Any]:
    return lambda ctx: layer(ctx, call_next)


def overridden(middleware: Sequence[M], base: type[M], name: str) -> list[t.Any]:
    """Bound methods `name` that differ from `base`, in declaration order."""
    default = getattr(base, name)
    return [getattr(mw, name) for mw in middleware if getattr(type(mw), name) is not default]
