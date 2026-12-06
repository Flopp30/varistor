import dataclasses
import logging

import pytest

from varistor.events import Event, Events, publish


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class PolicyEvent(Event):
    pass


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class Opened(PolicyEvent):
    reason: str


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class Other(Event):
    pass


def opened(policy: str = 'payments') -> Opened:
    return Opened(policy=policy, operation='app.pay', time=1.0, reason='failures')


def test_event_is_frozen() -> None:
    event = opened()
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(event, 'policy', 'other')  # noqa: B010 — an assignment is what is tested


def test_subscribe_by_type_and_base_class() -> None:
    events = Events()
    received: list[str] = []
    events.subscribe(Opened, lambda e: received.append(f'opened:{e.reason}'))
    events.subscribe(PolicyEvent, lambda e: received.append('policy'))
    events.subscribe(Event, lambda e: received.append('any'))
    events.subscribe(Other, lambda e: received.append('other'))

    events.emit(opened())

    assert received == ['opened:failures', 'policy', 'any']


def test_on_decorator_returns_function() -> None:
    events = Events()
    received: list[Opened] = []

    @events.on(Opened)
    def listener(event: Opened) -> None:
        received.append(event)

    listener(opened())  # still callable directly
    events.emit(opened())
    assert len(received) == 2


def test_policy_filter() -> None:
    events = Events()
    received: list[str] = []
    events.subscribe(Event, lambda e: received.append(e.policy), policy='payments')

    events.emit(opened('payments'))
    events.emit(opened('search'))

    assert received == ['payments']


def test_subscribing_again_does_nothing() -> None:
    class Counter:
        def __init__(self) -> None:
            self.seen: list[str] = []

        def on_event(self, event: Event) -> None:
            self.seen.append(event.policy)

    events = Events()
    counter = Counter()
    events.subscribe(Event, counter.on_event)
    events.subscribe(Event, counter.on_event)  # a new bound method, equal to the first one
    events.subscribe(Event, counter.on_event, policy='payments')  # another subscription

    events.emit(opened('payments'))

    assert counter.seen == ['payments', 'payments']


def test_wants() -> None:
    events = Events()
    assert not events.wants(Opened)

    events.subscribe(PolicyEvent, lambda e: None, policy='payments')

    assert events.wants(Opened)
    assert events.wants(Opened, policy='payments')
    assert not events.wants(Opened, policy='search')
    assert not events.wants(Other)
    assert not events.wants(Event)  # a listener of a subclass does not want every event


def test_listener_errors_are_logged_and_suppressed(caplog: pytest.LogCaptureFixture) -> None:
    events = Events()
    received: list[Opened] = []

    def broken(event: Opened) -> None:
        raise RuntimeError('boom')

    events.subscribe(Opened, broken)
    events.subscribe(Opened, received.append)

    with caplog.at_level(logging.ERROR, logger='varistor'):
        events.emit(opened())

    assert len(received) == 1  # later listeners still run
    [record] = caplog.records
    assert record.name == 'varistor'
    assert 'Opened' in record.getMessage()
    assert record.exc_info is not None
    assert isinstance(record.exc_info[1], RuntimeError)


def test_base_exceptions_propagate() -> None:
    events = Events()

    def interrupt(event: Opened) -> None:
        raise KeyboardInterrupt

    events.subscribe(Opened, interrupt)
    with pytest.raises(KeyboardInterrupt):
        events.emit(opened())


def test_subscribe_during_emit_applies_to_next_event() -> None:
    events = Events()
    received: list[str] = []

    def first(event: Opened) -> None:
        received.append('first')
        events.subscribe(Opened, lambda e: received.append('late'))

    events.subscribe(Opened, first)
    events.emit(opened())
    assert received == ['first']


def test_publish_calls_callback_first() -> None:
    events = Events()
    received: list[str] = []
    events.subscribe(Event, lambda e: received.append('events'))

    publish(opened(), callback=lambda e: received.append('callback'), events=events)

    assert received == ['callback', 'events']


def test_publish_without_receivers() -> None:
    publish(opened(), callback=None, events=None)


def test_publish_suppresses_callback_errors(caplog: pytest.LogCaptureFixture) -> None:
    events = Events()
    received: list[Event] = []
    events.subscribe(Event, received.append)

    def broken(event: Event) -> None:
        raise RuntimeError('boom')

    with caplog.at_level(logging.ERROR, logger='varistor'):
        publish(opened(), callback=broken, events=events)

    assert len(received) == 1
    assert len(caplog.records) == 1
