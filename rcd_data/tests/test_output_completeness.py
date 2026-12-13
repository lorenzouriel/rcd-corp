"""Output-completeness tests for RCD Corp generated data.

Unlike test_referential_integrity.py (which skips missing tables), these
tests FAIL when an expected table's output is missing or empty — the goal is
to catch a generator silently dropping a table, or a sink failing to write
one, before it ships.

Two modes, selected by ``RCD_SINK``:

``RCD_SINK=native``
    Per-table routing. Each destination must hold **exactly** the tables
    routed to it — nothing missing, and nothing extra. The "nothing extra"
    half is what proves routing actually removed the old fan-out duplication.

``RCD_SINK=csv|parquet|jsonl|xlsx|postgres|sqlserver|mongodb``
    Export mode, where every table goes to that one target, so every table
    must be present there.

Run after generation:

    RCD_OUTPUT_DIR=./output RCD_SINK=native \
        python -m pytest rcd_data/tests/test_output_completeness.py -v
"""
from __future__ import annotations

import os

import pytest
from sqlalchemy import inspect, text

from ..routing import (
    LOADTEST_ONLY,
    STANDARD_TABLES,
    Destination,
    destinations_for,
    tables_for,
)
from ..schema import FOREIGN_KEYS, TABLES
from ._sink_helpers import (
    UNREADABLE_DESTINATIONS,
    existing_tables_in,
    get_db_engine,
    output_dir,
    row_count_from,
)

OUTPUT_DIR = output_dir()
SINK = os.environ.get("RCD_SINK", "native")

#: Tables every profile produces, sorted for stable parametrize ids.
EXPECTED_TABLES = sorted(STANDARD_TABLES)

#: OTel-routed tables leave over OTLP and are owned by the collector, so this
#: process can't read them back. Covered by the collector's own export
#: counters instead (see the verification steps in the README).
#: (table, destination) pairs that `--sink native` must have written AND that
#: the test can verify by reading the store back.
NATIVE_CHECKS = sorted(
    (table, dest.value)
    for table in STANDARD_TABLES
    for dest in destinations_for(table)
    if dest not in UNREADABLE_DESTINATIONS
)

#: Destinations that hold at least one readable standard table.
READABLE_DESTINATIONS = sorted(
    {
        dest.value
        for dest in Destination
        if dest not in UNREADABLE_DESTINATIONS
        and tables_for(dest, include_loadtest=False)
    }
)


def _require_native() -> None:
    if SINK != "native":
        pytest.skip(f"routing checks only apply to RCD_SINK=native (got '{SINK}')")


def _require_export() -> None:
    if SINK == "native":
        pytest.skip("export-mode checks don't apply to RCD_SINK=native")


class TestNativeRouting:
    """Each table landed in its one routed destination."""

    @pytest.mark.parametrize("table,dest", NATIVE_CHECKS, ids=lambda v: v)
    def test_routed_table_exists_and_is_non_empty(self, table: str, dest: str):
        _require_native()
        rows = row_count_from(table, dest)
        assert rows is not None, (
            f"Missing table '{table}' in its routed destination '{dest}'. "
            "Did `rcd-data generate --sink native` run, and is the matching "
            "RCD_*_URL env var set?"
        )
        assert rows > 0, f"'{table}' exists in '{dest}' but has zero rows"

    @pytest.mark.parametrize("dest", READABLE_DESTINATIONS)
    def test_destination_holds_only_its_routed_tables(self, dest: str):
        """The anti-duplication check: no store may hold another's tables."""
        _require_native()
        found = existing_tables_in(dest) - LOADTEST_ONLY
        allowed = tables_for(dest)
        extra = found - allowed
        assert not extra, (
            f"'{dest}' holds {sorted(extra)}, which routing does not assign to it. "
            "Either the routing map in rcd_data/routing.py disagrees with the "
            "dispatcher, or this store still has data from an earlier "
            "fan-out run — drop it and regenerate."
        )


class TestRelationalConstraints:
    """Both databases enforce the keys declared in rcd_data.schema."""

    @pytest.mark.parametrize("dest", ["postgres", "sqlserver"])
    def test_primary_and_foreign_keys_exist(self, dest: str):
        _require_native()
        inspector = inspect(get_db_engine(dest))
        no_pk = [t for t in TABLES if not inspector.get_pk_constraint(t)["constrained_columns"]]
        assert not no_pk, f"{dest}: tables without a primary key: {no_pk}"
        found = {
            (table, fk["constrained_columns"][0]): (fk["referred_table"], fk["referred_columns"][0])
            for table in TABLES
            for fk in inspector.get_foreign_keys(table)
        }
        assert found == FOREIGN_KEYS

    def test_the_two_datasets_are_independent(self):
        _require_native()
        query = text("SELECT id FROM customers")
        ids = []
        for dest in ("postgres", "sqlserver"):
            with get_db_engine(dest).connect() as conn:
                ids.append(set(conn.execute(query).scalars()))
        assert ids[0] and ids[1] and not (ids[0] & ids[1])


class TestExportSink:
    """Export mode still writes every table to the single named target."""

    @pytest.mark.parametrize("table", EXPECTED_TABLES)
    def test_table_exists_and_is_non_empty(self, table: str):
        _require_export()
        if SINK == "otel":
            pytest.skip("OTel output is not readable back from this process")
        rows = row_count_from(table, SINK)
        assert rows is not None, f"Missing table '{table}' in {SINK} output"
        assert rows > 0, f"'{table}' in {SINK} output has zero rows"

    def test_output_has_no_untracked_tables(self):
        """Catches the inverse failure: a stray/renamed table routing missed."""
        _require_export()
        if SINK == "otel":
            pytest.skip("OTel output is not readable back from this process")
        found = existing_tables_in(SINK) - LOADTEST_ONLY
        extra = found - STANDARD_TABLES
        assert not extra, (
            f"Unexpected tables in {SINK} output not known to rcd_data.routing: "
            f"{sorted(extra)}. Add them to TABLE_ROUTES if this is intentional."
        )
