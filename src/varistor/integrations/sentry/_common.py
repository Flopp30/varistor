"""Sentry integration shared by both modes: spans and breadcrumbs of policy decisions."""

import dataclasses
import typing as t

import sentry_sdk

from varistor.events import Event
from varistor.outcome import Outcome

__all__ = ['ATTEMPT_OP', 'OPERATION_OP', 'sentry_breadcrumbs', 'start_span']

OPERATION_OP = 'varistor.operation'
ATTEMPT_OP = 'varistor.attempt'

# Fields every event has; the breadcrumb shows them as category and message instead.
_COMMON = frozenset(('policy', 'operation', 'time'))


def start_span(name: str, op: str, attributes: dict[str, t.Any]) -> t.ContextManager[t.Any]:
    """Child span of the current one, on sentry-sdk 2.x and 3.x."""
    if int(sentry_sdk.VERSION.split('.')[0]) >= 3:
        return sentry_sdk.start_span(name=name, attributes={'sentry.op': op, **attributes})
    span = sentry_sdk.start_span(op=op, name=name)
    legacy: t.Any = span  # `set_data` exists on 2.x spans only
    for key, value in attributes.items():
        legacy.set_data(key, value)
    return span


def sentry_breadcrumbs(event: Event) -> None:
    """Event listener: add the event to Sentry breadcrumbs of the current scope."""
    data: dict[str, t.Any] = {'operation': event.operation}
    for field in dataclasses.fields(event):
        if field.name in _COMMON:
            continue
        value = getattr(event, field.name)
        if isinstance(value, Outcome):
            if value.exception is not None:
                data['exception'] = repr(value.exception)
            else:
                data['result'] = type(value.result).__name__
        else:
            data[field.name] = value
    sentry_sdk.add_breadcrumb(
        category=f'varistor.{event.policy}',
        message=type(event).__name__,
        data=data,
    )
