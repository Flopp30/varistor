# Sentry

!!! info "Режимы"
    sync и async: `varistor.integrations.sentry.sync` и `varistor.integrations.sentry.aio` с
    одинаковыми именами.

```bash
pip install 'varistor[sentry]'   # sentry-sdk 2.15 и новее, включая 3.x
```

```python
from varistor import aio
from varistor.events import Events
from varistor.integrations.sentry import aio as sentry

events = Events()
pipeline = aio.Pipeline(retry=aio.Retry(), middleware=[sentry.instrument(events)], events=events)
```

`instrument(...)` подписывает интеграцию на `Events` и возвращает middleware. Передайте тот же
`Events` в pipeline. Один `Events` и один вызов `instrument(...)` могут обслуживать много pipeline;
повторный вызов с тем же `Events` не удваивает события.

| Часть | Что добавляет |
|---|---|
| `SentryMiddleware` | span `varistor.operation` на весь вызов и дочерний span `varistor.attempt` на каждую попытку, с атрибутом `varistor.attempt` |
| `sentry_breadcrumbs` | breadcrumb на каждое событие: категория `varistor.<policy>`, сообщение — тип события, данные — операция и поля события |

В трейсе span'ы показывают, как время вызова делится на попытки и паузы; когда вызов падает,
breadcrumbs ошибки показывают повторы, открытый circuit или fallback, которые к ней привели.
В данные breadcrumb исключение попадает как `repr`, а результат — только как имя типа.

Части работают и по отдельности: `middleware=[sentry.SentryMiddleware()]` даёт только span'ы,
`events.subscribe(Event, sentry.sentry_breadcrumbs)` — только breadcrumbs.
