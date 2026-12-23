# Prometheus

!!! info "Режимы"
    sync и async: `varistor.integrations.prometheus.sync` и
    `varistor.integrations.prometheus.aio` с одинаковыми именами.

```bash
pip install 'varistor[prometheus]'   # prometheus-client 0.18 и новее
```

```python
from varistor import aio
from varistor.events import Events
from varistor.integrations.prometheus import aio as prometheus

events = Events()
metrics = prometheus.PrometheusMetrics(prefix='billing')
pipeline = aio.Pipeline(
    retry=aio.Retry(),
    middleware=[prometheus.instrument(events, metrics)],
    events=events,
)
```

`instrument(...)` подписывает интеграцию на `Events` и возвращает middleware. Передайте тот же
`Events` в pipeline. Один `Events` и один вызов `instrument(...)` могут обслуживать много pipeline;
повторный вызов с тем же `Events` не удваивает события.

`PrometheusMetrics(registry=None, prefix='varistor')` регистрирует метрики в `registry`, при
`None` — в реестре по умолчанию. Создайте его один раз на реестр и используйте во всех pipeline:
повторная регистрация той же метрики — ошибка в `prometheus_client`. Несколько `PrometheusMetrics`
могут жить в одном реестре, если у них разные префиксы.

| Метрика | Тип | Метки |
|---|---|---|
| `{prefix}_operation_duration_seconds` | histogram | `operation`, `outcome` (`success`, `error`) |
| `{prefix}_attempt_duration_seconds` | histogram | `operation`, `outcome` |
| `{prefix}_events_total` | counter | `policy`, `operation`, `event` (тип события) |
| `{prefix}_circuit_state` | gauge | `policy`; `0` — closed, `1` — half-open, `2` — open |

## Корзины гистограмм

По умолчанию у гистограмм стандартные корзины `prometheus_client`, и они кончаются на 10 секундах:
все более долгие вызовы попадают в `+Inf`. Для медленных вызовов передайте свои границы в
секундах по возрастанию; `+Inf` добавится сама. `operation_buckets` — для вызова целиком, с
повторами и паузами, `attempt_buckets` — для отдельных попыток:

```python
llm_metrics = prometheus.PrometheusMetrics(
    prefix='llm',
    operation_buckets=(5, 15, 30, 60, 120, 300, 600),
    attempt_buckets=(1, 5, 15, 30, 60, 120, 300),
)
```

У каждого `PrometheusMetrics` свои корзины, поэтому домены с разной длительностью вызовов могут
использовать разные префиксы и корзины в одном реестре.

## Режим multiprocess

`prometheus_client` импортируется только при создании `PrometheusMetrics`, а не при импорте
модуля: режим multiprocess он выбирает по `PROMETHEUS_MULTIPROC_DIR` в момент импорта, а
приложение может задать переменную позже. В режиме multiprocess `circuit_state` хранит самое
свежее значение среди всех процессов.

С [общим circuit](redis.md#circuit-breaker) каждый процесс обновляет
`circuit_state`, как только узнаёт о переходе из Redis, поэтому gauge показывает состояние
circuit, а не одного процесса. Если circuit открылся в памяти, пока Redis был недоступен, значение
исправляется на первом вызове после восстановления Redis.

## Примеры запросов

```promql
# доля вызовов, упавших после всех повторов
sum by (operation) (rate(billing_operation_duration_seconds_count{outcome="error"}[5m]))
  / sum by (operation) (rate(billing_operation_duration_seconds_count[5m]))

# повторов в секунду
sum by (operation) (rate(billing_events_total{event="RetryAttempted"}[5m]))

# открытые circuit
max by (policy) (billing_circuit_state) == 2
```
