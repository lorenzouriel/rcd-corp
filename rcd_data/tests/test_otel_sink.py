"""Unit tests for the OTel sink's OTLP mapping.

These exercise record construction without a collector: each test swaps in a
capturing fake exporter, so they assert exactly what would go over the wire.
That matters because the sink hand-builds OTLP records (rather than using the
SDK's high-level API) specifically to preserve each row's historical event
time — the property most easily broken by a refactor.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from ..sinks.otel_sink import OTelSink, _attributes, _to_nanos


class _Capture:
    """Stands in for an OTLP exporter and records what it was handed."""

    def __init__(self) -> None:
        self.batches: list = []

    def export(self, batch):
        # The metric exporter is handed a MetricsData object, the log/span
        # exporters a sequence — keep whatever arrives.
        self.batches.append(batch)
        return None

    def force_flush(self, timeout_millis: int = 0):
        return True

    @property
    def records(self) -> list:
        flat: list = []
        for batch in self.batches:
            flat.extend(batch)
        return flat


def _sink(**kwargs) -> OTelSink:
    return OTelSink(endpoint="http://localhost:4317", **kwargs)


def _errors_df(timestamps: list[datetime], severities: list[str]) -> pd.DataFrame:
    n = len(timestamps)
    return pd.DataFrame(
        {
            "id": [f"id-{i}" for i in range(n)],
            "timestamp": timestamps,
            "service": ["api-gateway"] * n,
            "error_type": ["TimeoutError"] * n,
            "message": [f"msg {i}" for i in range(n)],
            "stack_trace": ["at x.py:1"] * n,
            "trace_id": [None] * n,
            "severity": severities,
            "resolved": [True] * n,
            "environment": ["production"] * n,
        }
    )


class TestHelpers:
    def test_to_nanos_round_trips_a_utc_timestamp(self):
        ts = datetime(2025, 3, 14, 2, 31, 58, tzinfo=timezone.utc)
        assert _to_nanos(ts) == int(ts.timestamp() * 1_000_000_000)

    def test_to_nanos_treats_naive_timestamps_as_utc(self):
        naive = datetime(2025, 3, 14, 2, 31, 58)
        aware = naive.replace(tzinfo=timezone.utc)
        assert _to_nanos(naive) == _to_nanos(aware)

    def test_to_nanos_returns_none_for_missing(self):
        assert _to_nanos(None) is None
        assert _to_nanos(pd.NaT) is None

    def test_attributes_drops_missing_and_skipped(self):
        row = {"keep": 1, "skip_me": 2, "nan": float("nan"), "none": None}
        assert _attributes(row, skip=["skip_me"]) == {"keep": 1}

    def test_attributes_coerces_timestamps_to_iso(self):
        row = {"when": pd.Timestamp("2025-01-02T03:04:05")}
        assert _attributes(row)["when"].startswith("2025-01-02T03:04:05")


class TestLogMapping:
    def test_rows_are_exported_oldest_first(self):
        """Loki rejects entries far behind a stream's head, so order matters."""
        shuffled = [
            datetime(2025, 12, 25, tzinfo=timezone.utc),
            datetime(2025, 1, 5, tzinfo=timezone.utc),
            datetime(2025, 7, 16, tzinfo=timezone.utc),
            datetime(2025, 3, 14, tzinfo=timezone.utc),
        ]
        sink = _sink()
        cap = _Capture()
        sink._log_exporter = cap

        sink.write("errors", _errors_df(shuffled, ["low"] * 4))

        emitted = [r.log_record.timestamp for r in cap.records]
        assert emitted == sorted(emitted), "log records must be emitted ascending"
        assert emitted == [_to_nanos(t) for t in sorted(shuffled)]

    def test_historical_timestamps_are_preserved_not_stamped_now(self):
        old = datetime(2025, 3, 14, 2, 31, 58, tzinfo=timezone.utc)
        sink = _sink()
        cap = _Capture()
        sink._log_exporter = cap

        sink.write("errors", _errors_df([old], ["medium"]))

        record = cap.records[0].log_record
        assert record.timestamp == _to_nanos(old)
        assert record.observed_timestamp == _to_nanos(old)

    @pytest.mark.parametrize(
        "severity,expected_text",
        [("low", "WARN"), ("medium", "ERROR"), ("high", "ERROR2"), ("critical", "FATAL")],
    )
    def test_error_severity_mapping(self, severity: str, expected_text: str):
        sink = _sink()
        cap = _Capture()
        sink._log_exporter = cap

        sink.write("errors", _errors_df([datetime(2025, 5, 1)], [severity]))

        assert cap.records[0].log_record.severity_text == expected_text

    def test_unknown_severity_falls_back_without_raising(self):
        sink = _sink()
        cap = _Capture()
        sink._log_exporter = cap

        sink.write("errors", _errors_df([datetime(2025, 5, 1)], ["bogus"]))

        assert cap.records[0].log_record.severity_text == "ERROR"

    def test_body_and_attributes_are_split_correctly(self):
        sink = _sink()
        cap = _Capture()
        sink._log_exporter = cap

        sink.write("errors", _errors_df([datetime(2025, 5, 1)], ["low"]))

        record = cap.records[0].log_record
        assert record.body == "msg 0"
        # The body/severity/timestamp columns must not be duplicated as attrs.
        assert "message" not in record.attributes
        assert "severity" not in record.attributes
        assert "timestamp" not in record.attributes
        # Everything else should survive as an attribute.
        assert record.attributes["service"] == "api-gateway"
        assert record.attributes["error_type"] == "TimeoutError"

    def test_each_table_gets_its_own_stream_identity(self):
        """rcd.table is what gives each table an independent Loki stream."""
        sink = _sink()
        errors_res = sink.resource_for("errors")
        security_res = sink.resource_for("security_events")

        assert errors_res.attributes["rcd.table"] == "errors"
        assert security_res.attributes["rcd.table"] == "security_events"
        assert errors_res is sink.resource_for("errors"), "resources should be cached"

    def test_security_events_use_the_description_column_as_body(self):
        sink = _sink()
        cap = _Capture()
        sink._log_exporter = cap
        df = pd.DataFrame(
            {
                "id": ["a"],
                "timestamp": [datetime(2025, 5, 1)],
                "event_type": ["failed_login"],
                "severity": ["high"],
                "source_ip": ["1.2.3.4"],
                "user_id": [None],
                "description": ["Security event: failed_login"],
                "resolved": [False],
                "service": ["auth-service"],
            }
        )

        sink.write("security_events", df)

        record = cap.records[0].log_record
        assert record.body == "Security event: failed_login"
        assert record.severity_text == "ERROR"
        # user_id was null and must not appear as an attribute.
        assert "user_id" not in record.attributes


class TestSpanMapping:
    def _api_requests_df(self) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "id": ["11111111-1111-1111-1111-111111111111"],
                "timestamp": [datetime(2025, 6, 1, 12, 0, 0, tzinfo=timezone.utc)],
                "date": [pd.Timestamp("2025-06-01").date()],
                "method": ["POST"],
                "path": ["/api/v1/orders"],
                "status_code": [503],
                "duration_ms": [250],
                "user_id": [None],
                "ip_address": ["10.0.0.1"],
                "service": ["order-service"],
                "request_size_bytes": [512],
                "response_size_bytes": [128],
            }
        )

    def test_api_request_becomes_a_server_span_with_http_semconv(self):
        from opentelemetry.trace import SpanKind
        from opentelemetry.trace.status import StatusCode

        sink = _sink()
        cap = _Capture()
        sink._span_exporter = cap

        sink.write("api_requests", self._api_requests_df())

        span = cap.records[0]
        assert span.name == "POST /api/v1/orders"
        assert span.kind is SpanKind.SERVER
        assert span.attributes["http.request.method"] == "POST"
        assert span.attributes["url.path"] == "/api/v1/orders"
        assert span.attributes["http.response.status_code"] == 503
        # 5xx must surface as an error span, not a silent success.
        assert span.status.status_code is StatusCode.ERROR

    def test_span_duration_comes_from_duration_ms(self):
        sink = _sink()
        cap = _Capture()
        sink._span_exporter = cap

        sink.write("api_requests", self._api_requests_df())

        span = cap.records[0]
        assert span.end_time - span.start_time == 250 * 1_000_000

    def test_deployment_span_spans_started_to_completed(self):
        from opentelemetry.trace.status import StatusCode

        start = datetime(2025, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
        end = datetime(2025, 6, 1, 12, 20, 0, tzinfo=timezone.utc)
        df = pd.DataFrame(
            {
                "id": ["22222222-2222-2222-2222-222222222222"],
                "service": ["payment-service"],
                "version": ["v1.2.3"],
                "environment": ["production"],
                "status": ["failed"],
                "deployed_by": ["emp-1"],
                "started_at": [start],
                "completed_at": [end],
                "commit_sha": ["abc1234"],
                "pr_number": [4321],
            }
        )

        sink = _sink()
        cap = _Capture()
        sink._span_exporter = cap
        sink.write("deployments", df)

        span = cap.records[0]
        assert span.name == "deploy payment-service"
        assert span.start_time == _to_nanos(start)
        assert span.end_time == _to_nanos(end)
        assert span.status.status_code is StatusCode.ERROR
        assert span.attributes["deployment.status"] == "failed"


class TestMetricMapping:
    def _telemetry_df(self) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "id": ["a", "b"],
                "machine_id": ["M-1", "M-2"],
                "factory": ["SP-01", "SP-01"],
                "timestamp": [
                    datetime(2025, 6, 1, 12, 0, 0, tzinfo=timezone.utc),
                    datetime(2025, 6, 1, 12, 1, 0, tzinfo=timezone.utc),
                ],
                "date": [pd.Timestamp("2025-06-01").date()] * 2,
                "temperature_c": [71.5, 68.0],
                "vibration_hz": [12.0, 11.0],
                "power_kw": [40.0, 38.5],
                "production_rate": [100.0, 98.0],
                "status": ["running", "running"],
                "alert_triggered": [False, True],
            }
        )

    def test_each_numeric_column_becomes_a_gauge(self):
        sink = _sink()
        cap = _Capture()
        sink._metric_exporter = cap

        sink.write("machine_telemetry", self._telemetry_df())

        data = cap.batches[0]
        metrics = data.resource_metrics[0].scope_metrics[0].metrics
        names = sorted(m.name for m in metrics)
        assert names == [
            "machine.power",
            "machine.production_rate",
            "machine.temperature",
            "machine.vibration",
        ]

    def test_gauge_points_keep_their_row_timestamp(self):
        sink = _sink()
        cap = _Capture()
        sink._metric_exporter = cap
        df = self._telemetry_df()

        sink.write("machine_telemetry", df)

        metrics = cap.batches[0].resource_metrics[0].scope_metrics[0].metrics
        temp = next(m for m in metrics if m.name == "machine.temperature")
        times = sorted(p.time_unix_nano for p in temp.data.data_points)
        assert times == sorted(_to_nanos(t) for t in df["timestamp"])

    def test_gauge_points_carry_machine_labels(self):
        sink = _sink()
        cap = _Capture()
        sink._metric_exporter = cap

        sink.write("machine_telemetry", self._telemetry_df())

        metrics = cap.batches[0].resource_metrics[0].scope_metrics[0].metrics
        temp = next(m for m in metrics if m.name == "machine.temperature")
        point = next(
            p for p in temp.data.data_points if p.attributes["machine_id"] == "M-1"
        )
        assert point.value == 71.5
        assert point.attributes["factory"] == "SP-01"
        assert point.attributes["status"] == "running"


class TestWriteContract:
    def test_empty_frame_is_a_no_op(self):
        sink = _sink()
        cap = _Capture()
        sink._log_exporter = cap
        sink.write("errors", pd.DataFrame())
        assert cap.batches == []

    def test_unmapped_table_is_skipped_not_raised(self):
        sink = _sink()
        cap = _Capture()
        sink._log_exporter = cap
        sink.write("customers", pd.DataFrame({"id": ["x"]}))
        assert cap.batches == []

    def test_max_rows_keeps_the_most_recent_window(self):
        timestamps = [datetime(2025, 1, i + 1, tzinfo=timezone.utc) for i in range(10)]
        sink = _sink(max_rows=3)
        cap = _Capture()
        sink._log_exporter = cap

        sink.write("errors", _errors_df(timestamps, ["low"] * 10))

        emitted = [r.log_record.timestamp for r in cap.records]
        assert len(emitted) == 3
        assert emitted == [_to_nanos(t) for t in timestamps[-3:]]

    def test_future_timestamps_are_clamped_to_now(self):
        """`stream` can emit event times later than the wall clock.

        Loki rejects anything beyond its creation_grace_period and fails the
        entire request, so a single future row would drop the whole batch.
        """
        future = datetime.now(timezone.utc) + timedelta(hours=5)
        past = datetime.now(timezone.utc) - timedelta(days=3)
        sink = _sink()
        cap = _Capture()
        sink._log_exporter = cap

        sink.write("errors", _errors_df([future, past], ["low", "low"]))

        now_ns = _to_nanos(datetime.now(timezone.utc))
        emitted = [r.log_record.timestamp for r in cap.records]
        assert len(emitted) == 2
        assert max(emitted) <= now_ns, "no record may be dated in the future"

    def test_clamping_leaves_past_timestamps_untouched(self):
        old = datetime(2025, 3, 14, 2, 31, 58, tzinfo=timezone.utc)
        sink = _sink()
        cap = _Capture()
        sink._log_exporter = cap

        sink.write("errors", _errors_df([old], ["low"]))

        assert cap.records[0].log_record.timestamp == _to_nanos(old)

    def test_clamping_a_deployment_keeps_the_span_ordered(self):
        """started_at and completed_at must shift together, or end < start."""
        start = datetime.now(timezone.utc) + timedelta(hours=4)
        end = start + timedelta(minutes=20)
        df = pd.DataFrame(
            {
                "id": ["33333333-3333-3333-3333-333333333333"],
                "service": ["order-service"],
                "version": ["v2.0.1"],
                "environment": ["production"],
                "status": ["success"],
                "deployed_by": ["emp-1"],
                "started_at": [start],
                "completed_at": [end],
                "commit_sha": ["def5678"],
                "pr_number": [1234],
            }
        )

        sink = _sink()
        cap = _Capture()
        sink._span_exporter = cap
        sink.write("deployments", df)

        span = cap.records[0]
        now_ns = _to_nanos(datetime.now(timezone.utc))
        assert span.start_time <= now_ns
        assert span.end_time > span.start_time, "span must not end before it starts"
        # The 20-minute duration should survive the shift.
        assert span.end_time - span.start_time == 20 * 60 * 1_000_000_000

    def test_export_failure_is_a_warning_not_an_exception(self):
        """A missing collector must not abort a run that wrote 49 other tables."""

        class _Failing:
            def export(self, batch):
                raise ConnectionError("no collector listening")

            def force_flush(self, timeout_millis=0):
                return True

        sink = _sink()
        sink._log_exporter = _Failing()

        sink.write("errors", _errors_df([datetime(2025, 5, 1)], ["low"]))

    def test_export_failure_result_is_reported_as_zero_rows(self):
        class _Rejecting:
            def export(self, batch):
                class R:
                    name = "FAILURE"

                return R()

            def force_flush(self, timeout_millis=0):
                return True

        sink = _sink()
        sink._log_exporter = _Rejecting()
        df = _errors_df([datetime(2025, 5, 1)], ["low"])

        # Exercised through the private writer so the row count is observable.
        assert sink._write_error_logs("errors", df) == 0

    def test_append_flag_does_not_change_behavior(self):
        """Telemetry is append-only; append=False must not mean 'delete first'."""
        df = _errors_df([datetime(2025, 5, 1)], ["low"])

        replace_cap, append_cap = _Capture(), _Capture()
        s1, s2 = _sink(), _sink()
        s1._log_exporter, s2._log_exporter = replace_cap, append_cap

        s1.write("errors", df, append=False)
        s2.write("errors", df, append=True)

        assert len(replace_cap.records) == len(append_cap.records) == 1
