"""Policy events of one call: build only when someone listens, then deliver."""

import typing as t

from varistor._internal.context import BaseContext
from varistor.events import Event, Events, Listener, publish

E = t.TypeVar('E', bound=Event)


def notify(
    ctx: BaseContext,
    event_type: type[E],
    *,
    policy: str,
    events: Events | None,
    callback: Listener[E] | None,
    **fields: t.Any,
) -> None:
    """Emit `event_type(**fields)` of `policy` to `callback`, then to `events` or `ctx.events`.

    The event is not built when there is neither a callback nor a subscriber.
    """
    target = events if events is not None else ctx.events
    wanted = target is not None and target.wants(event_type, policy=policy)
    if callback is None and not wanted:
        return
    event = event_type(policy=policy, operation=ctx.operation, time=ctx.backend.now(), **fields)
    publish(event, callback=callback, events=target)
