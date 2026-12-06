import dataclasses
import typing as t

from varistor.events import Event, Events, Listener


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class Opened(Event):
    reason: str


events = Events()


@events.on(Opened)
def on_opened(event: Opened) -> None:
    t.assert_type(event.reason, str)


t.assert_type(on_opened, Listener[Opened])


def on_any(event: Event) -> None:
    pass


events.subscribe(Opened, on_any)  # a listener of a base class accepts subclass events


def on_reason(event: Opened) -> None:
    pass


events.subscribe(Event, on_reason)  # type: ignore[arg-type]
