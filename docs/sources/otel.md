# OTel — logs, spans and metrics

Six tables that are log-, span- or metric-shaped. Rather than faking them as
database rows, they are exported over **OTLP/gRPC** to an OpenTelemetry
Collector, which fans them out to Loki, Tempo and Prometheus.

This is the only destination where the data does not persist as rows the
generator can read back. There is no `SELECT` here — you query Loki with
LogQL, Tempo with TraceQL and Prometheus with PromQL. The completeness tests
treat OTel as write-only (`UNREADABLE_DESTINATIONS`) and skip it.

| Signal | Tables | Collector route | Backend |
|---|---|---|---|
| Logs | `errors`, `security_events`, `app_logs`¹ | `otlphttp/loki` | Loki |
| Spans | `api_requests`¹, `deployments` | `otlp/tempo` | Tempo |
| Metrics | `machine_telemetry`¹ | `prometheusremotewrite` | Prometheus |

¹ `loadtest` profile only — produced by `generate_chunked()`, so `demo` and
`standard` runs send only `errors`, `deployments` and `security_events`.

## Configuration

```bash
export RCD_OTLP_ENDPOINT="http://localhost:54317"   # default http://localhost:4317
export RCD_OTLP_INSECURE=1                          # default: true for http://
export RCD_OTEL_MAX_ROWS=250000                     # 0 disables the cap
```

Inside the compose network the endpoint is `http://otel-collector:4317`.
The collector also listens on `4318` for OTLP/HTTP, and exposes its own
metrics on `:8888`.

Service name is `rcd-data` throughout (`DEFAULT_SERVICE_NAME`), and each
table's resource carries `rcd.table=<table>`, which the Loki config promotes
to an index label — one stream per table.

## How it is written

[`OTelSink`](../../rcd_data/sinks/otel_sink.py) implements the same
`write(table, df, partition_col, append)` contract as every other sink, so
the dispatcher needs no special case. Per call it:

1. Skips empty frames.
2. Looks up the writer for the table; warns and returns for an unknown one.
3. **Clamps future timestamps** to now (see below).
4. **Sorts ascending** by the table's time column, stable.
5. Applies `RCD_OTEL_MAX_ROWS` by keeping the **tail** — the most recent rows.
6. Exports in chunks of 2,000 records, with a 10-second per-export deadline.

### Append-only

Telemetry is append-only by nature: `append=False` does **not** mean "delete
first" here, because there is nothing to delete — the collector and its
backends own retention. `generate` and `stream` are therefore identical from
this sink's point of view, which makes it the one destination where a re-run
of `generate` does not reset anything.

### Failures degrade to warnings

A transport error or a `FAILURE` export result becomes a `log.warning` with
`rows=0` rather than an exception. A collector that is down cannot abort a
`generate` run that has already written the other 49 tables. The flip side:
**check the logs** — a silent `otel_export_failed` is the only sign that
telemetry went nowhere.

### Timestamps

The module applies three conventions consistently, and they are the reason it
builds OTLP records by hand instead of using the SDK's high-level APIs:

**Historical event time is preserved.** `generate` backfills up to four years
of history. The SDK's metric API would collapse every data point to "now", so
this module constructs `NumberDataPoint`, `ReadableSpan` and
`ReadableLogRecord` directly with explicit timestamps.

**Naive datetimes are treated as UTC.** The generators emit naive
`datetime`s and the containers run `TZ=UTC`. The clamp and the nanosecond
conversion share this single interpretation, so a row cannot be judged "past"
by one and exported as "future" by the other.

**Nothing is exported future-dated.** `stream` anchors each batch to a 60-day
window ending *today*, so a row's event time can land later in the day than
the wall clock. Loki rejects such entries beyond its `creation_grace_period`
and **fails the entire request** — one future row would drop the whole batch.
`_clamp_future()` pulls those rows back to now, shifting `started_at` and
`completed_at` together for `deployments` so a span cannot end before it
starts, and logs `otel_future_timestamps_clamped` when it fires.

**Rows ship oldest-first** because both Loki and Tempo reject entries that
fall too far behind the newest one already in a stream. This is also why each
table gets its own `rcd.table` stream: per-table ordering is achievable, global
ordering across tables is not.

## Timing summary

| Table | `generate` rows (demo) | Formula | Per stream tick |
|---|---|---|---|
| `errors` | 100 | `max(100, scale×100)` | 100 |
| `security_events` | 50 | `max(50, scale×50)` | 50 |
| `deployments` | 50 | `max(50, scale×20)` | 50 |
| `app_logs` | — | `days × 10 services × 500` | — |
| `api_requests` | — | `days × 5 services × 1000` | — |
| `machine_telemetry` | — | `days × 3 factories × 20 machines × 96` | — |

200 records per tick at `demo`. The three loadtest-only tables are an
entirely different order of magnitude:

| Table | `loadtest` rows | After the default 250k cap |
|---|---|---|
| `app_logs` | 7,305,000 | 250,000 (most recent) |
| `api_requests` | 7,305,000 | 250,000 (most recent) |
| `machine_telemetry` | 8,415,360 | 250,000 (most recent) |

Pushing millions of records through OTLP one at a time is far slower than
writing Parquet, hence the cap. It keeps the *most recent* rows and logs a
warning when it kicks in. Set `RCD_OTEL_MAX_ROWS=0` to export everything and
expect the run to take a long time.

---

# Logs

Common mapping for all three log tables: the body column becomes the log
body, the severity column maps to a `SeverityNumber`, `trace_id` and `span_id`
are carried into the record when present, and **every remaining column
becomes a log attribute**. Attributes are what you filter on in Loki after
selecting the stream.

## `errors`

Application exceptions. Already failures, so the severity floor is `WARN`
rather than `INFO`.

**Timing** — `timestamp` uniform across the window, any hour.

| Column | → OTLP | Notes |
|---|---|---|
| `message` | **body** | `Error in service: <ErrorType>` |
| `severity` | **severity** | `low→WARN`, `medium→ERROR`, `high→ERROR2`, `critical→FATAL`; unknown → `ERROR` |
| `timestamp` | **timestamp** + `observed_timestamp` | |
| `trace_id` | **trace_id** | UUID hex; sets the `SAMPLED` trace flag |
| `id` | attribute | |
| `service` | attribute | one of 10 service names |
| `error_type` | attribute | NullPointerException, TimeoutError, DatabaseConnectionError, ValidationError, AuthenticationError, PaymentGatewayError, InventoryError, RateLimitExceeded |
| `stack_trace` | attribute | `at <service>.method(file.py:42)` — single synthetic frame |
| `resolved` | attribute | 85% true |
| `environment` | attribute | `production` 70% \| `staging` 20% \| `development` 10% |

Severity weights: `medium` 40% \| `low` 30% \| `high` 20% \| `critical` 10%.
Note `error_type` and `message` are drawn independently, so the type named in
the body often differs from the `error_type` attribute.

## `security_events`

Security signals, graded from informational up to fatal — the opposite floor
from `errors`.

**Timing** — `timestamp` uniform across the window, any hour.

| Column | → OTLP | Notes |
|---|---|---|
| `description` | **body** | `Security event: <type>` |
| `severity` | **severity** | `low→INFO`, `medium→WARN`, `high→ERROR`, `critical→FATAL` |
| `timestamp` | **timestamp** | |
| `id` | attribute | |
| `event_type` | attribute | failed_login, suspicious_ip, rate_limit_exceeded, privilege_escalation_attempt, data_export_anomaly, api_key_rotation |
| `source_ip` | attribute | random IPv4 |
| `user_id` | attribute \| absent | 60% populated; → `employees.id` |
| `resolved` | attribute | 90% true |
| `service` | attribute | |

Severity weights: `low` 40% \| `medium` 35% \| `high` 20% \| `critical` 5%.
No `trace_id` column, so these records carry no trace correlation.

## `app_logs` — loadtest only

General application logs: **500 per service per day across 10 services**.

**Timing** — one row per service per day at a random time of day, so the
distribution is flat across the window with no business-hours shaping.

| Column | → OTLP | Notes |
|---|---|---|
| `message` | **body** | `<LEVEL>: request processed by <service>` |
| `level` | **severity** | `DEBUG→DEBUG`, `INFO→INFO`, `WARNING→WARN`, `ERROR→ERROR`, `CRITICAL→FATAL` |
| `timestamp` | **timestamp** | |
| `trace_id` | **trace_id** | |
| `span_id` | **span_id** | 8-char hex slice |
| `id` | attribute | |
| `date` | attribute | |
| `service` | attribute | |
| `user_id` | attribute \| absent | 70% populated |
| `duration_ms` | attribute | `exponential(50)` |

Level weights: `INFO` 60% \| `WARNING` 18% \| `DEBUG` 10% \| `ERROR` 10% \|
`CRITICAL` 2%.

The `trace_id`/`span_id` pair means these logs *can* correlate to
`api_requests` spans in Grafana — except both are freshly generated UUIDs per
row, so **they never actually match a real span**. The plumbing is right; the
IDs are not shared.

### Querying logs (LogQL)

```logql
{rcd_table="errors"}                                  # one stream per table
{rcd_table="errors"} | severity_text = "FATAL"         # severity "critical"
sum by (service) (count_over_time({rcd_table="app_logs"}[1h]))
{rcd_table="security_events"} |= "privilege_escalation_attempt"
```

Loki is configured for extreme backfill — `max_chunk_age: 8760h`,
`reject_old_samples: false`, `max_query_length: 0` — because `generate` writes
rows up to four years old. `chunk_idle_period: 1m` forces fast flushes so the
*store* holds them, not just the ingester; without it only the most recent
~30 days are queryable even though nothing was dropped. Long ranges also need
`split_queries_by_interval: 24h` and 5-minute query and HTTP timeouts.

The source `severity` column is not an attribute. Filter on `severity_text`,
which holds the mapped level (`WARN`, `ERROR`, `ERROR2`, `FATAL`, ...).

---

# Spans

## `api_requests` — loadtest only

HTTP server spans: **1,000 requests per service per day across the top 5
services**. Mapped to OpenTelemetry HTTP semantic conventions.

**Timing** — span start is the row's `timestamp`; span end is
`timestamp + duration_ms`. Random time of day, flat across the window.

| Column | → OTLP | Notes |
|---|---|---|
| — | **span name** | `<method> <path>`, e.g. `GET /api/v1/orders` |
| — | **span kind** | `SERVER` |
| `timestamp` | **start_time** | |
| `duration_ms` | **end_time** | `start + duration_ms`; `exponential(80)` |
| `method` | `http.request.method` | GET 60% \| POST 25% \| PUT 8% \| DELETE 4% \| PATCH 3% |
| `path` | `url.path` | 10 paths incl. `/api/v1/orders`, `/api/v2/search`, `/health`, `/metrics` |
| `status_code` | `http.response.status_code` | 200 70% \| 201 10% \| 404 3% \| 4xx/5xx remainder |
| `duration_ms` | `http.server.request.duration_ms` | also kept as an attribute |
| `id` | **trace_id** and **span_id** | both derived from the row id |
| `service` | attribute | |
| `user_id` | attribute \| absent | 60% populated |
| `ip_address` | attribute | random IPv4 |
| `request_size_bytes` | attribute | 64–65,535 |
| `response_size_bytes` | attribute | 128–1,048,575 |

**Span status** is `ERROR` with description `HTTP <code>` when
`status_code >= 500` (about 2.5% of rows), else `OK`. Note 4xx responses are
`OK` — correct per the semantic conventions for server spans.

Every span is a **root span**: `parent=None`, and `trace_id` and `span_id`
both derive from the same row `id`. So there are no multi-span traces and no
parent/child relationships to explore — one trace per request, one span per
trace.

## `deployments`

CI/CD deploys as long-running internal spans — minutes rather than
milliseconds, which makes them visually distinct in Tempo.

**Timing** — `started_at` is uniform in the window minus one hour;
`completed_at` is 2–30 minutes later and always set. This is the one table
whose clamp shifts **both** timestamps together, so a clamped deploy stays
ordered.

| Column | → OTLP | Notes |
|---|---|---|
| — | **span name** | `deploy <service>` |
| — | **span kind** | `INTERNAL` |
| `started_at` | **start_time** | |
| `completed_at` | **end_time** | `started_at` + 2–30 min |
| `service` | `deployment.service` | |
| `status` | `deployment.status` | `success` 88% \| `failed` 8% \| `rolled_back` 4% |
| `id` | **trace_id** and **span_id** | |
| `version` | attribute | `vN.N.N` |
| `environment` | attribute | production 70% \| staging 20% \| development 10% |
| `deployed_by` | attribute | → `employees.id` |
| `commit_sha` | attribute | 7-char hex |
| `pr_number` | attribute | 1000–9998 |

**Span status** is `OK` only when `status == "success"`; both `failed` and
`rolled_back` produce `ERROR` with description `deployment <status>`.

### Querying spans (TraceQL)

```traceql
{ resource.rcd.table = "deployments" }
{ name =~ "deploy .*" && status = error }
{ resource.rcd.table = "api_requests" && span.http.response.status_code >= 500 }
{ span.url.path = "/api/v1/orders" && duration > 500ms }
```

Searching backdated spans depends on three settings in
[docker/tempo.yaml](../../docker/tempo.yaml), all of which have to be widened
from their defaults or the queries above silently return nothing:

| Setting | Default | Here | Why |
|---|---|---|---|
| `storage.trace.wal.ingestion_time_range_slack` | `2m` | `87600h` | **The important one.** Tempo replaces a span's timestamp with the *ingest* time when it falls outside `now ± slack`. The block's bounds then say "today" while its spans say 2025, and no search window can match both: a 2025 window skips the block, a today window loads it and filters every trace out. |
| `query_frontend.search.max_duration` | `168h` | `0` (no cap) | A search window spanning the generated history is longer than a week, and the default rejects it with HTTP 400. |
| `storage.trace.blocklist_poll` | `5m` | `1m` | A flushed block is invisible to the querier until the next poll. |

Keeping them also depends on `compactor.compaction.block_retention`, set to
`87600h` (10 years). Retention counts from the span's own time, so a shorter
value deletes backfilled blocks soon after they are written.

Two consequences worth internalising, because both look like data loss:

**Lookup by trace ID always works, search lags.** `GET /api/traces/<id>`
ignores time ranges entirely, so a trace can be retrievable by ID while
search finds nothing — which is exactly how the slack misconfiguration hides
itself. When a search comes back empty, check `total_blocks` in Tempo's log:
`0` means no block matched the window, not that no trace matched the query.

**A span is not searchable the moment it is sent.** It has to land in the head
block, be cut (`ingester.max_block_duration`, 5m), be flushed, and then be
picked up by a blocklist poll. Expect up to a couple of minutes before a
freshly written span appears in search, and `POST /flush` to hurry the cut
along. Spans written while `ingestion_time_range_slack` was still at its
default keep their ingest-stamped block bounds and stay unsearchable
permanently — clear the volume and re-generate if you need that history back.

---

# Metrics

## `machine_telemetry` — loadtest only

Factory IoT readings: **every 5 minutes across a 96-reading shift, for 20
machines in each of 3 factories, every day**. The highest-cardinality table in
the project.

**Timing** — readings start at **08:00** and step 5 minutes for 96 points,
covering an 8-hour shift. Unlike every other table here, this one has genuine
regular-interval structure — it is the right table for rate(), delta and
downsampling work.

Each row becomes **four separate gauge data points**, one per sensor column:

| Source column | Metric name | Unit | Distribution |
|---|---|---|---|
| `temperature_c` | `machine.temperature` | `Cel` | `normal(75, 5)`, clipped 20–120 |
| `vibration_hz` | `machine.vibration` | `Hz` | `normal(50, 3)` |
| `power_kw` | `machine.power` | `kW` | `uniform(10, 150)` |
| `production_rate` | `machine.production_rate` | `{unit}/min` | `normal(100, 10)` |

Prometheus adds the unit to each name: `machine_temperature_celsius`,
`machine_vibration_hertz`, `machine_power_kW` and
`machine_production_rate_per_min`.

Three columns, plus `alert_triggered`, become **labels** on every data point, rather than attributes:

| Label | Values |
|---|---|
| `machine_id` | `MCH-SÃO-001` … `MCH-MON-020` (60 machines) |
| `factory` | São Paulo, Manaus, Monterrey |
| `status` | `alert` when `temperature_c > 100` or 2% random, else `normal` |

Remaining columns (`id`, `timestamp`, `date`) are not
exported — `timestamp` becomes the data point's time, and the rest are
dropped. All four gauges share one timestamp per source row.

Prometheus is started with `--web.enable-remote-write-receiver` and
`out_of_order_time_window: 10y`, because these points arrive years out of
order relative to wall clock. Points older than the window are rejected by
Prometheus and dropped by the collector, while the generator still logs them as
written: check `otelcol_exporter_send_failed_metric_points`.

### Querying metrics (PromQL)

```promql
machine_temperature_celsius{factory="Manaus"}
avg by (factory) (machine_temperature_celsius)
max_over_time(machine_temperature_celsius[1h]) > 100
count by (machine_id) (machine_temperature_celsius{status="alert"})
```

Note `temperature_c` is clipped at 120 and the `alert` threshold is 100, so
alert states are genuinely reachable — roughly 2% from the random trigger plus
the tail above 100.

---

## Verifying the pipeline

The collector exports its own metrics, which is the fastest way to tell
whether telemetry actually landed:

```promql
increase(otelcol_exporter_sent_log_records[1h])
increase(otelcol_exporter_send_failed_log_records[1h])    # want 0
increase(otelcol_exporter_sent_spans[1h])
increase(otelcol_exporter_sent_metric_points[1h])
```

Note these counters have **no `_total` suffix**. A non-zero
`send_failed_log_records` is cumulative and never resets, so check `increase()`
over a window rather than the raw counter — a historical failure stays visible
forever.

```bash
docker compose logs otel-collector | tail -30     # export errors appear here
```

Grafana at `localhost:53000` is provisioned with all three datasources, so
Loki, Tempo and Prometheus are queryable without setup.

## Bringing the stack up

```bash
docker compose up -d otel-collector loki tempo prometheus grafana
```

Config files:

| File | Purpose |
|---|---|
| [docker/otel-collector-config.yaml](../../docker/otel-collector-config.yaml) | receivers + the three exporters |
| [docker/loki-config.yaml](../../docker/loki-config.yaml) | backfill window, `rcd.table` → index label |
| [docker/tempo.yaml](../../docker/tempo.yaml) | trace storage |
| [docker/prometheus.yml](../../docker/prometheus.yml) | remote-write + out-of-order window |
| [docker/grafana-datasources.yaml](../../docker/grafana-datasources.yaml) | all three datasources |
| [docker/otel-collector-ci.yaml](../../docker/otel-collector-ci.yaml) | CI variant — OTLP in, `debug` exporter only |

Note `lokiexporter` is deprecated; logs go out via `otlphttp` to Loki's
native `/otlp` endpoint instead.
