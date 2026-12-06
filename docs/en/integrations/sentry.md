# Sentry

!!! info "Modes"
    sync and async: `varistor.integrations.sentry.sync` and `varistor.integrations.sentry.aio`,
    with the same names.

```bash
pip install 'varistor[sentry]'   # sentry-sdk 2.15 or later, 3.x included
```

```python
from varistor import aio
from varistor.events import Events
from varistor.integrations.sentry import aio as sentry

events = Events()
pipeline = aio.Pipeline(retry=aio.Retry(), middleware=[sentry.instrument(events)], events=events)
```

`instrument(...)` subscribes the integration to an `Events` and returns a middleware. Pass the
same `Events` to the pipeline. One `Events` and one `instrument(...)` call can serve many
pipelines; calling it again with the same `Events` does not double the events.

| Part | Adds |
|---|---|
| `SentryMiddleware` | a span `varistor.operation` for the whole call, and a child span `varistor.attempt` for each attempt, with the attribute `varistor.attempt` |
| `sentry_breadcrumbs` | a breadcrumb per event: category `varistor.<policy>`, message — the event type, data — the operation and the fields of the event |

In a trace, the spans show how the time of a call splits into attempts and pauses; when the call
fails, the breadcrumbs of the error show the retries, the opened circuit or the fallback that led
to it. An exception in the breadcrumb data is its `repr`, a result is only its type name.

Both parts work without each other: `middleware=[sentry.SentryMiddleware()]` gives only spans,
`events.subscribe(Event, sentry.sentry_breadcrumbs)` gives only breadcrumbs.
