"""OpenTelemetry (OTLP) output sink for RCD Corp data generator.

Log-, span- and metric-shaped tables are exported over OTLP/gRPC to an
OpenTelemetry Collector instead of being faked as database rows:

===================== ========= ====================================
Table                 Signal    Mapping
===================== ========= ====================================
``errors``            logs      ``message`` body, ``severity`` level
``security_events``   logs      ``description`` body
``app_logs``          logs      ``message`` body, ``level`` severity
``api_requests``      spans     SERVER span, HTTP semconv attributes
``deployments``       spans     INTERNAL span, started_at→completed_at
``machine_telemetry`` metrics   one gauge per numeric sensor column
===================== ========= ====================================

Unlike every other sink, telemetry is **append-only**: ``append=False`` does
not mean "delete first" here, because there is nothing to delete — the
collector owns retention. Both ``generate`` and ``stream`` therefore behave
identically from this sink's point of view.

OTLP data points carry explicit timestamps, so rows keep their original event
time rather than being stamped at ingestion. That matters for ``generate``,
which backfills up to four years of history: the SDK's high-level metric API
would collapse every point to "now", so this module builds OTLP records
directly and hands them to the exporters.

Timestamp conventions, which the whole module applies consistently:

* **Naive event times are treated as UTC.** The generators emit naive
  datetimes and the containers run with ``TZ=UTC``, so this is correct there
  and self-consistent anywhere else — the clamp below and the OTLP conversion
  share one interpretation, so a row can't be judged "past" by one and
  exported as "future" by the other.
* **Nothing is exported with a future timestamp.** ``stream`` anchors batches
  to a window ending today, so a row can fall later in the day than the wall
  clock; Loki rejects such entries (and fails the *entire* request), so they
  are pulled back to now instead.
* **Rows ship oldest-first**, because Loki and Tempo both reject an entry that
  falls too far behind the newest one already in its stream.

Configuration:
    ``RCD_OTLP_ENDPOINT``   collector address (default ``http://localhost:4317``)
    ``RCD_OTLP_INSECURE``   ``1``/``true`` to skip TLS (default: true for http://)
    ``RCD_OTEL_MAX_ROWS``   per-table row cap; 0 disables (default 250000)
"""
from __future__ import annotations

import math
import os
import uuid
from datetime import date, datetime
from typing import Any, Callable, Iterator, Sequence

import pandas as pd
import structlog

log = structlog.get_logger()

DEFAULT_ENDPOINT = "http://localhost:4317"
DEFAULT_SERVICE_NAME = "rcd-data"

#: Rows exported per OTLP message — keeps gRPC payloads well under the 4MB default.
EXPORT_CHUNK_SIZE = 2_000

#: Default per-table cap. `loadtest` emits millions of log rows and pushing all
#: of them through OTLP is far slower than writing Parquet, so the sink samples
#: the head of the table and warns. Set RCD_OTEL_MAX_ROWS=0 to export everything.
DEFAULT_MAX_ROWS = 250_000

#: Per-export gRPC deadline. Bounded so an unreachable collector degrades to a
#: warning in seconds instead of stalling a generate run.
DEFAULT_TIMEOUT_S = 10.0

#: Severity mappings, as (SeverityNumber member name, severity_text). Stored as
#: names rather than enum members so this module imports without pulling in the
#: OpenTelemetry SDK — `_build_log_records` resolves them via `SeverityNumber[…]`.
_DEFAULT_SEVERITY = ("INFO", "INFO")

_LEVEL_SEVERITY: dict[str, tuple[str, str]] = {
    "TRACE": ("TRACE", "TRACE"),
    "DEBUG": ("DEBUG", "DEBUG"),
    "INFO": ("INFO", "INFO"),
    "WARNING": ("WARN", "WARN"),
    "WARN": ("WARN", "WARN"),
    "ERROR": ("ERROR", "ERROR"),
    "CRITICAL": ("FATAL", "FATAL"),
    "FATAL": ("FATAL", "FATAL"),
}

#: `errors` rows are already failures, so even "low" is at least a warning.
_ERROR_SEVERITY: dict[str, tuple[str, str]] = {
    "low": ("WARN", "WARN"),
    "medium": ("ERROR", "ERROR"),
    "high": ("ERROR2", "ERROR2"),
    "critical": ("FATAL", "FATAL"),
}

#: `security_events` are mostly informational signals, graded up to fatal.
_SECURITY_SEVERITY: dict[str, tuple[str, str]] = {
    "low": ("INFO", "INFO"),
    "medium": ("WARN", "WARN"),
    "high": ("ERROR", "ERROR"),
    "critical": ("FATAL", "FATAL"),
}

#: machine_telemetry numeric columns → (metric name, unit, description).
_TELEMETRY_GAUGES: dict[str, tuple[str, str, str]] = {
    "temperature_c": ("machine.temperature", "Cel", "Machine temperature"),
    "vibration_hz": ("machine.vibration", "Hz", "Machine vibration frequency"),
    "power_kw": ("machine.power", "kW", "Machine power draw"),
    "production_rate": ("machine.production_rate", "{unit}/min", "Units produced per minute"),
}

#: Columns promoted to span/log identity rather than repeated as attributes.
_TELEMETRY_LABELS = ("machine_id", "factory", "status")

#: Tables whose timestamp columns must move together when clamping, so a span
#: can't end before it starts.
_SHIFT_TOGETHER: dict[str, tuple[str, ...]] = {
    "deployments": ("started_at", "completed_at"),
}

#: The event-time column per table, used to ship rows oldest-first.
_TIME_COLUMN: dict[str, str] = {
    "errors": "timestamp",
    "security_events": "timestamp",
    "app_logs": "timestamp",
    "api_requests": "timestamp",
    "deployments": "started_at",
    "machine_telemetry": "timestamp",
}


def _is_missing(value: Any) -> bool:
    """True for None / NaN / NaT / pandas-NA."""
    if value is None:
        return True
    try:
        if pd.isna(value):
            return True
    except (TypeError, ValueError):
        return False
    return False


def _coerce(value: Any) -> Any | None:
    """Coerce a DataFrame cell to an OTLP-safe attribute value, or None to skip."""
    if _is_missing(value):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
            return None
        return value
    if isinstance(value, (datetime, pd.Timestamp)):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    # numpy scalars expose .item(); fall back to str for everything else.
    item = getattr(value, "item", None)
    if callable(item):
        try:
            return _coerce(item())
        except (ValueError, TypeError):
            pass
    return str(value)


def _attributes(row: dict[str, Any], skip: Sequence[str] = ()) -> dict[str, Any]:
    """Build an OTLP attribute dict from a row, dropping empties and `skip`."""
    skipped = set(skip)
    attrs: dict[str, Any] = {}
    for key, raw in row.items():
        if key in skipped:
            continue
        coerced = _coerce(raw)
        if coerced is not None:
            attrs[key] = coerced
    return attrs


def _to_nanos(value: Any) -> int | None:
    """Convert a timestamp-ish cell to Unix epoch nanoseconds."""
    if _is_missing(value):
        return None
    try:
        ts = pd.Timestamp(value)
    except (ValueError, TypeError):
        return None
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    return int(ts.value)


def _trace_id(value: Any) -> int:
    """Derive a 128-bit trace id from a UUID-ish cell (random when absent)."""
    try:
        return uuid.UUID(str(value)).int & ((1 << 128) - 1)
    except (ValueError, TypeError, AttributeError):
        return uuid.uuid4().int & ((1 << 128) - 1)


def _span_id(value: Any) -> int:
    """Derive a non-zero 64-bit span id from a cell (random when absent)."""
    try:
        raw = int(uuid.UUID(str(value)).int)
    except (ValueError, TypeError, AttributeError):
        try:
            raw = int(str(value), 16)
        except (ValueError, TypeError):
            raw = uuid.uuid4().int
    span = raw & ((1 << 64) - 1)
    return span or 1


def _chunks(items: list[Any], size: int) -> Iterator[list[Any]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


class OTelSink:
    """Exports log/span/metric-shaped tables to an OTLP collector.

    Implements the same ``write(table_name, df, partition_col, append)``
    contract as every other sink so ``SinkDispatcher`` needs no special case.
    """

    def __init__(
        self,
        endpoint: str | None = None,
        insecure: bool | None = None,
        max_rows: int | None = None,
        service_name: str = DEFAULT_SERVICE_NAME,
        timeout: float | None = None,
    ) -> None:
        self.endpoint = endpoint or os.environ.get("RCD_OTLP_ENDPOINT", DEFAULT_ENDPOINT)
        if insecure is None:
            env_insecure = os.environ.get("RCD_OTLP_INSECURE")
            if env_insecure is not None:
                insecure = env_insecure.strip().lower() in ("1", "true", "yes")
            else:
                insecure = self.endpoint.startswith("http://")
        self.insecure = insecure
        if max_rows is None:
            max_rows = int(os.environ.get("RCD_OTEL_MAX_ROWS", DEFAULT_MAX_ROWS))
        self.max_rows = max_rows
        if timeout is None:
            timeout = float(os.environ.get("RCD_OTLP_TIMEOUT", DEFAULT_TIMEOUT_S))
        self.timeout = timeout
        self.service_name = service_name

        # Exporters and the shared resource/scope are built lazily so that
        # constructing the sink (which SinkDispatcher does eagerly) never
        # requires the collector to be reachable.
        self._log_exporter: Any = None
        self._span_exporter: Any = None
        self._metric_exporter: Any = None
        self._resources: dict[str, Any] = {}
        self._scope: Any = None

        self._writers: dict[str, Callable[[str, pd.DataFrame], int]] = {
            "errors": self._write_error_logs,
            "security_events": self._write_security_logs,
            "app_logs": self._write_app_logs,
            "api_requests": self._write_api_request_spans,
            "deployments": self._write_deployment_spans,
            "machine_telemetry": self._write_telemetry_metrics,
        }

    # ------------------------------------------------------------------ plumbing

    def resource_for(self, table: str) -> Any:
        """Resource for `table`, tagged so each table is its own Loki stream.

        Loki's per-stream ingestion window rejects an entry that is "too far
        behind" the newest entry already in that stream. Since the generator
        backfills a year of history per table, putting every table in one
        stream means the second table's oldest rows are months behind the
        first's newest and get dropped. Tagging the resource with `rcd.table`
        (promoted to a Loki label in docker/loki-config.yaml) gives each table
        an independent stream, and `write()` sorts rows ascending so each
        stream only ever moves forward.
        """
        from opentelemetry.sdk.resources import Resource

        cached = self._resources.get(table)
        if cached is None:
            cached = Resource.create(
                {
                    "service.name": self.service_name,
                    "service.namespace": "rcd-corp",
                    "rcd.table": table,
                }
            )
            self._resources[table] = cached
        return cached

    @property
    def scope(self) -> Any:
        if self._scope is None:
            from opentelemetry.sdk.util.instrumentation import InstrumentationScope

            self._scope = InstrumentationScope(name="rcd_data.sinks.otel_sink")
        return self._scope

    def _logs(self) -> Any:
        if self._log_exporter is None:
            from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter

            self._log_exporter = OTLPLogExporter(
                endpoint=self.endpoint, insecure=self.insecure, timeout=self.timeout
            )
        return self._log_exporter

    def _spans(self) -> Any:
        if self._span_exporter is None:
            from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
                OTLPSpanExporter,
            )

            self._span_exporter = OTLPSpanExporter(
                endpoint=self.endpoint, insecure=self.insecure, timeout=self.timeout
            )
        return self._span_exporter

    def _metrics(self) -> Any:
        if self._metric_exporter is None:
            from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import (
                OTLPMetricExporter,
            )

            self._metric_exporter = OTLPMetricExporter(
                endpoint=self.endpoint, insecure=self.insecure, timeout=self.timeout
            )
        return self._metric_exporter

    def _export(self, exporter: Any, payload: Any, table: str, signal: str) -> bool:
        """Export one batch, turning transport failures into a warning.

        A missing collector shouldn't abort a generate run that has already
        written 49 tables to the other stores, so this logs and carries on
        rather than raising.
        """
        try:
            result = exporter.export(payload)
        except Exception as exc:  # noqa: BLE001 - transport errors vary by backend
            log.warning(
                "otel_export_failed",
                table=table,
                signal=signal,
                endpoint=self.endpoint,
                error=str(exc),
                hint="is an OTLP collector listening at RCD_OTLP_ENDPOINT?",
            )
            return False
        # Exporters return an enum whose FAILURE member is truthy-named rather
        # than raising, so inspect the name instead of relying on falsiness.
        if result is not None and getattr(result, "name", "") == "FAILURE":
            # The exporter reports both "nobody listening" and "collector said
            # no" as FAILURE, so name both possibilities rather than guess.
            log.warning(
                "otel_export_failed",
                table=table,
                signal=signal,
                endpoint=self.endpoint,
                hint=(
                    "no OTLP collector reachable at RCD_OTLP_ENDPOINT, or it "
                    "rejected the batch — check the collector's logs"
                ),
            )
            return False
        return True

    # --------------------------------------------------------------------- entry

    def write(
        self,
        table_name: str,
        df: pd.DataFrame,
        partition_col: str | None = None,
        append: bool = False,
    ) -> None:
        """Export `df` as the OTLP signal that suits `table_name`.

        `partition_col` is ignored (the collector owns partitioning) and
        `append` is ignored because telemetry is inherently append-only.
        """
        if df is None or df.empty:
            log.warning("otel_skip_empty", table=table_name)
            return

        writer = self._writers.get(table_name)
        if writer is None:
            log.warning(
                "otel_skip_unmapped",
                table=table_name,
                reason="no OTLP signal mapping for this table",
            )
            return

        time_col = _TIME_COLUMN.get(table_name)
        if time_col and time_col in df.columns:
            # Telemetry is never from the future, but `stream` anchors its
            # batches to a window ending *today*, so a row can land later in
            # the day than the wall clock. Loki rejects entries beyond its
            # creation_grace_period (10m by default) and fails the whole
            # request, so clamp rather than lose the batch.
            df = self._clamp_future(table_name, df, time_col)

            # Sort oldest-first. Generated rows are in random time order, and
            # Loki/Tempo both reject an entry that falls too far behind the
            # newest one already in its stream — so ship them ascending and
            # each stream only ever moves forward.
            df = df.sort_values(time_col, kind="stable")

        if self.max_rows and len(df) > self.max_rows:
            log.warning(
                "otel_rows_capped",
                table=table_name,
                rows=len(df),
                exported=self.max_rows,
                hint="raise or disable with RCD_OTEL_MAX_ROWS",
            )
            # Keep the most recent window rather than the oldest, so a capped
            # export still lines up with what a real backend would retain.
            df = df.tail(self.max_rows)

        exported = writer(table_name, df)
        log.info(
            "otel_written",
            table=table_name,
            rows=exported,
            endpoint=self.endpoint,
        )

    @staticmethod
    def _clamp_future(table: str, df: pd.DataFrame, time_col: str) -> pd.DataFrame:
        """Pull any future-dated event times back to now.

        `deployments` carries a second timestamp (`completed_at`) that has to
        move with `started_at`, so the whole row is shifted by the same delta
        rather than each column being clamped independently.
        """
        now = pd.Timestamp.now(tz="UTC")
        times = pd.to_datetime(df[time_col], errors="coerce", utc=True)
        future = times.notna() & (times > now)
        if not future.any():
            return df

        df = df.copy()
        shift = times.where(future) - now
        for col in _SHIFT_TOGETHER.get(table, (time_col,)):
            if col not in df.columns:
                continue
            col_times = pd.to_datetime(df[col], errors="coerce", utc=True)
            shifted = (col_times - shift).where(future, col_times)
            # Replace the whole column instead of assigning into a slice:
            # pandas refuses to write tz-aware values into a tz-naive column,
            # and most of these columns are naive.
            if not isinstance(df[col].dtype, pd.DatetimeTZDtype):
                shifted = shifted.dt.tz_localize(None)
            df[col] = shifted

        log.warning(
            "otel_future_timestamps_clamped",
            table=table,
            rows=int(future.sum()),
            max_ahead=str(times[future].max() - now),
            reason="telemetry backends reject future-dated records",
        )
        return df

    # ---------------------------------------------------------------------- logs

    def _emit_logs(self, table: str, records: list[Any]) -> int:
        exporter = self._logs()
        sent = 0
        for chunk in _chunks(records, EXPORT_CHUNK_SIZE):
            if self._export(exporter, chunk, table, "logs"):
                sent += len(chunk)
        exporter.force_flush(timeout_millis=30_000)
        return sent

    def _build_log_records(
        self,
        table: str,
        df: pd.DataFrame,
        body_col: str,
        severity_col: str,
        severity_map: dict[str, tuple[str, str]],
        timestamp_col: str,
        default_severity: tuple[str, str] = _DEFAULT_SEVERITY,
    ) -> list[Any]:
        # As of opentelemetry-sdk 1.4x the emittable type is ReadableLogRecord,
        # which wraps the API-level LogRecord together with the resource and
        # scope. (It replaced the older sdk._logs.LogData.)
        from opentelemetry._logs import LogRecord, SeverityNumber
        from opentelemetry.sdk._logs import ReadableLogRecord
        from opentelemetry.trace import (
            NonRecordingSpan,
            SpanContext,
            TraceFlags,
            set_span_in_context,
        )

        skip = {body_col, severity_col, timestamp_col, "trace_id", "span_id"}
        sampled = TraceFlags(TraceFlags.SAMPLED)
        default = TraceFlags(TraceFlags.DEFAULT)

        records: list[Any] = []
        for row in df.to_dict(orient="records"):
            severity_key = str(row.get(severity_col, "")).strip()
            name, text = severity_map.get(
                severity_key, severity_map.get(severity_key.upper(), default_severity)
            )
            nanos = _to_nanos(row.get(timestamp_col))
            body = _coerce(row.get(body_col))

            has_trace = not _is_missing(row.get("trace_id"))
            # Trace ids travel in a context: opentelemetry 1.46 dropped the
            # trace_id/span_id/trace_flags arguments of LogRecord.
            span_context = SpanContext(
                trace_id=_trace_id(row["trace_id"]) if has_trace else 0,
                span_id=_span_id(row["span_id"]) if not _is_missing(row.get("span_id")) else 0,
                is_remote=False,
                trace_flags=sampled if has_trace else default,
            )
            record = LogRecord(
                timestamp=nanos,
                observed_timestamp=nanos,
                context=set_span_in_context(NonRecordingSpan(span_context)),
                severity_text=text,
                severity_number=SeverityNumber[name],
                body=body if body is not None else "",
                attributes=_attributes(row, skip=skip),
            )
            records.append(
                ReadableLogRecord(
                    log_record=record,
                    resource=self.resource_for(table),
                    instrumentation_scope=self.scope,
                )
            )
        return records

    def _write_app_logs(self, table: str, df: pd.DataFrame) -> int:
        return self._emit_logs(
            table,
            self._build_log_records(
                table,
                df,
                body_col="message",
                severity_col="level",
                severity_map=_LEVEL_SEVERITY,
                timestamp_col="timestamp",
            )
        )

    def _write_error_logs(self, table: str, df: pd.DataFrame) -> int:
        return self._emit_logs(
            table,
            self._build_log_records(
                table,
                df,
                body_col="message",
                severity_col="severity",
                severity_map=_ERROR_SEVERITY,
                timestamp_col="timestamp",
                default_severity=("ERROR", "ERROR"),
            )
        )

    def _write_security_logs(self, table: str, df: pd.DataFrame) -> int:
        return self._emit_logs(
            table,
            self._build_log_records(
                table,
                df,
                body_col="description",
                severity_col="severity",
                severity_map=_SECURITY_SEVERITY,
                timestamp_col="timestamp",
            )
        )

    # --------------------------------------------------------------------- spans

    def _emit_spans(self, table: str, spans: list[Any]) -> int:
        exporter = self._spans()
        sent = 0
        for chunk in _chunks(spans, EXPORT_CHUNK_SIZE):
            if self._export(exporter, chunk, table, "traces"):
                sent += len(chunk)
        exporter.force_flush(timeout_millis=30_000)
        return sent

    def _readable_span(
        self,
        table: str,
        name: str,
        kind: Any,
        start_nanos: int | None,
        end_nanos: int | None,
        attributes: dict[str, Any],
        status: Any,
        trace_id_source: Any = None,
        span_id_source: Any = None,
    ) -> Any:
        from opentelemetry.sdk.trace import ReadableSpan
        from opentelemetry.trace import SpanContext, TraceFlags

        context = SpanContext(
            trace_id=_trace_id(trace_id_source),
            span_id=_span_id(span_id_source),
            is_remote=False,
            trace_flags=TraceFlags(TraceFlags.SAMPLED),
        )
        return ReadableSpan(
            name=name,
            context=context,
            parent=None,
            resource=self.resource_for(table),
            attributes=attributes,
            events=(),
            links=(),
            kind=kind,
            instrumentation_scope=self.scope,
            status=status,
            start_time=start_nanos,
            end_time=end_nanos,
        )

    def _write_api_request_spans(self, table: str, df: pd.DataFrame) -> int:
        from opentelemetry.trace import SpanKind
        from opentelemetry.trace.status import Status, StatusCode

        skip = {"timestamp", "date", "duration_ms", "id", "method", "path", "status_code"}
        spans: list[Any] = []
        for row in df.to_dict(orient="records"):
            method = str(row.get("method", "GET"))
            path = str(row.get("path", "/"))
            status_code = row.get("status_code")
            duration_ms = row.get("duration_ms")

            start = _to_nanos(row.get("timestamp"))
            end = None
            if start is not None and not _is_missing(duration_ms):
                end = start + int(float(duration_ms) * 1_000_000)

            attrs = _attributes(row, skip=skip)
            attrs["http.request.method"] = method
            attrs["url.path"] = path
            if not _is_missing(status_code):
                attrs["http.response.status_code"] = int(status_code)
            if not _is_missing(duration_ms):
                attrs["http.server.request.duration_ms"] = float(duration_ms)

            is_error = not _is_missing(status_code) and int(status_code) >= 500
            status = Status(
                StatusCode.ERROR if is_error else StatusCode.OK,
                description=f"HTTP {int(status_code)}" if is_error else None,
            )

            spans.append(
                self._readable_span(
                    table,
                    name=f"{method} {path}",
                    kind=SpanKind.SERVER,
                    start_nanos=start,
                    end_nanos=end,
                    attributes=attrs,
                    status=status,
                    trace_id_source=row.get("id"),
                    span_id_source=row.get("id"),
                )
            )
        return self._emit_spans(table, spans)

    def _write_deployment_spans(self, table: str, df: pd.DataFrame) -> int:
        from opentelemetry.trace import SpanKind
        from opentelemetry.trace.status import Status, StatusCode

        skip = {"started_at", "completed_at", "id", "service", "status"}
        spans: list[Any] = []
        for row in df.to_dict(orient="records"):
            service = str(row.get("service", "unknown"))
            outcome = str(row.get("status", "")).strip()

            attrs = _attributes(row, skip=skip)
            attrs["deployment.service"] = service
            attrs["deployment.status"] = outcome or "unknown"

            status = Status(
                StatusCode.OK if outcome == "success" else StatusCode.ERROR,
                description=None if outcome == "success" else f"deployment {outcome}",
            )

            spans.append(
                self._readable_span(
                    table,
                    name=f"deploy {service}",
                    kind=SpanKind.INTERNAL,
                    start_nanos=_to_nanos(row.get("started_at")),
                    end_nanos=_to_nanos(row.get("completed_at")),
                    attributes=attrs,
                    status=status,
                    trace_id_source=row.get("id"),
                    span_id_source=row.get("id"),
                )
            )
        return self._emit_spans(table, spans)

    # ------------------------------------------------------------------- metrics

    def _write_telemetry_metrics(self, table: str, df: pd.DataFrame) -> int:
        from opentelemetry.sdk.metrics.export import (
            Gauge,
            Metric,
            MetricsData,
            NumberDataPoint,
            ResourceMetrics,
            ScopeMetrics,
        )

        present = [col for col in _TELEMETRY_GAUGES if col in df.columns]
        if not present:
            log.warning("otel_skip_no_gauges", table=table, columns=list(df.columns))
            return 0

        points: dict[str, list[Any]] = {col: [] for col in present}
        for row in df.to_dict(orient="records"):
            nanos = _to_nanos(row.get("timestamp"))
            labels = {
                key: _coerce(row.get(key))
                for key in _TELEMETRY_LABELS
                if not _is_missing(row.get(key))
            }
            if not _is_missing(row.get("alert_triggered")):
                labels["alert_triggered"] = bool(row["alert_triggered"])

            for col in present:
                value = row.get(col)
                if _is_missing(value):
                    continue
                points[col].append(
                    NumberDataPoint(
                        attributes=dict(labels),
                        start_time_unix_nano=nanos,
                        time_unix_nano=nanos,
                        value=float(value),
                        exemplars=[],
                    )
                )

        metrics = []
        for col in present:
            if not points[col]:
                continue
            name, unit, description = _TELEMETRY_GAUGES[col]
            metrics.append(
                Metric(
                    name=name,
                    description=description,
                    unit=unit,
                    data=Gauge(data_points=points[col]),
                )
            )

        if not metrics:
            return 0

        exporter = self._metrics()
        data = MetricsData(
            resource_metrics=[
                ResourceMetrics(
                    resource=self.resource_for(table),
                    scope_metrics=[
                        ScopeMetrics(
                            scope=self.scope,
                            metrics=metrics,
                            schema_url="",
                        )
                    ],
                    schema_url="",
                )
            ]
        )
        ok = self._export(exporter, data, table, "metrics")
        exporter.force_flush(timeout_millis=30_000)
        return sum(len(points[col]) for col in present) if ok else 0
