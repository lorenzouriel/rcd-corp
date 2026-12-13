"""Tests for the per-table sink routing map.

These are pure unit tests — no generated data, no running stores — so they
run in CI on every change and catch routing drift before a generate ever
happens.
"""
from __future__ import annotations

import pandas as pd
import pytest

from ..generators.base import HIGH_VOLUME_TABLES, SINK_FLAGS, SinkDispatcher
from ..routing import (
    DATABASE_DESTINATIONS,
    FILE_DESTINATIONS,
    KNOWN_TABLES,
    LOADTEST_ONLY,
    STANDARD_TABLES,
    TABLE_ROUTES,
    Destination,
    describe_routes,
    destination_for,
    destinations_in_use,
    tables_for,
    validate_routes,
)


class TestRoutingMapIntegrity:
    def test_map_is_valid(self):
        validate_routes()

    def test_every_table_has_exactly_one_destination(self):
        for table in KNOWN_TABLES:
            dest = destination_for(table)
            assert dest is not None, f"'{table}' has no destination"
            owners = [d for d in Destination if table in tables_for(d)]
            assert owners == [dest], (
                f"'{table}' is claimed by {[d.value for d in owners]}; "
                "each table must have exactly one home"
            )

    def test_destination_table_sets_are_disjoint(self):
        seen: dict[str, str] = {}
        for dest in Destination:
            for table in tables_for(dest):
                assert table not in seen, (
                    f"'{table}' routed to both '{seen[table]}' and '{dest.value}'"
                )
                seen[table] = dest.value

    def test_union_of_destinations_covers_every_table(self):
        covered: set[str] = set()
        for dest in Destination:
            covered |= tables_for(dest)
        assert covered == set(KNOWN_TABLES)

    def test_every_destination_is_used(self):
        assert destinations_in_use() == frozenset(Destination)

    def test_loadtest_tables_are_known_and_excluded_from_standard(self):
        assert LOADTEST_ONLY <= KNOWN_TABLES
        assert not (LOADTEST_ONLY & STANDARD_TABLES)
        assert STANDARD_TABLES | LOADTEST_ONLY == KNOWN_TABLES

    def test_validate_routes_rejects_an_unrouted_table(self):
        """The drift guard itself must actually fail on drift."""
        with pytest.raises(ValueError, match="tables with no route"):
            validate_routes(known_tables=STANDARD_TABLES | {"a_brand_new_table"})

    def test_describe_routes_mentions_every_destination(self):
        rendered = describe_routes()
        for dest in Destination:
            assert dest.value in rendered


class TestRoutingContracts:
    def test_postgres_route_matches_the_api_contract(self):
        """The API reads from Postgres, so its tables must be routed there.

        If this fails, either routing moved a table the API serves out of
        Postgres (breaking `rcd-data serve`), or a new API model was added
        without routing its table. Both are bugs, not test staleness.
        """
        from ..api import models

        api_tables = {
            cls.__tablename__
            for cls in vars(models).values()
            if isinstance(cls, type) and getattr(cls, "__tablename__", None)
        }
        assert api_tables, "found no __tablename__s in rcd_data/api/models.py"
        assert tables_for(Destination.POSTGRES) == api_tables, (
            "Postgres routing and the API's tables have diverged.\n"
            f"  routed but not served: {sorted(tables_for(Destination.POSTGRES) - api_tables)}\n"
            f"  served but not routed: {sorted(api_tables - tables_for(Destination.POSTGRES))}"
        )

    def test_postgres_and_sqlserver_do_not_overlap(self):
        """The two relational stores are a split, not a mirror."""
        assert not (tables_for(Destination.POSTGRES) & tables_for(Destination.SQLSERVER))

    def test_high_volume_tables_route_somewhere_that_can_take_them(self):
        """Partitioned/chunked tables must land in Parquet or OTel, not a DB."""
        allowed = {Destination.PARQUET, Destination.OTEL}
        for table in HIGH_VOLUME_TABLES:
            dest = destination_for(table)
            assert dest in allowed, (
                f"high-volume '{table}' is routed to '{dest}'; "
                f"expected one of {sorted(d.value for d in allowed)}"
            )

    def test_telemetry_tables_are_routed_to_otel(self):
        otel = tables_for(Destination.OTEL)
        for table in ("errors", "security_events", "app_logs", "machine_telemetry"):
            assert table in otel, f"'{table}' should be OTel-routed"

    def test_destination_groupings_are_consistent(self):
        assert FILE_DESTINATIONS | DATABASE_DESTINATIONS | {Destination.OTEL} == set(
            Destination
        )
        assert not (FILE_DESTINATIONS & DATABASE_DESTINATIONS)

    def test_native_is_a_valid_sink_flag_and_jsonl_is_export_only(self):
        assert "native" in SINK_FLAGS
        # JSONL is deliberately not a routing destination — it stays an
        # export-only format, so nothing should claim it.
        assert not any(d.value == "jsonl" for d in Destination)
        assert "jsonl" in SINK_FLAGS


class TestLoadtestExport:
    def test_high_volume_tables_reach_only_parquet_and_otel(self):
        """`--sink otel` used to skip the loadtest telemetry tables."""
        written: list[str] = []

        class Recorder:
            def __init__(self, name: str):
                self.name = name

            def write(self, table, df, partition_col=None, append=False):
                written.append(self.name)

        sinks = [(n, Recorder(n)) for n in ("csv", "parquet", "postgres", "otel")]
        dispatcher = SinkDispatcher(sinks, "loadtest")
        dispatcher.write_all({"app_logs": pd.DataFrame({"id": ["a"]})})

        assert written == ["parquet", "otel"]


class TestRouteShape:
    """Guards on the shape of the split, so a careless edit is caught."""

    def test_table_counts_per_destination(self):
        expected = {
            Destination.POSTGRES: 16,
            Destination.SQLSERVER: 9,
            Destination.MONGODB: 13,
            Destination.CSV: 3,
            Destination.PARQUET: 6,
            Destination.XLSX: 2,
            Destination.OTEL: 6,
        }
        actual = {d: len(tables_for(d)) for d in Destination}
        assert actual == expected
        assert sum(expected.values()) == len(TABLE_ROUTES)

    def test_no_table_is_routed_to_a_file_format_it_cannot_represent(self):
        """XLSX caps a sheet at ~1M rows, so only small tables belong there."""
        high_volume_in_xlsx = tables_for(Destination.XLSX) & HIGH_VOLUME_TABLES
        assert not high_volume_in_xlsx, (
            f"{sorted(high_volume_in_xlsx)} are high-volume and would be "
            "truncated by Excel's 1,048,576-row sheet limit"
        )
