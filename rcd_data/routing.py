"""Per-table sink routing for RCD Corp — the single source of truth.

Under the default ``--sink native`` mode each table is written **once**, to the
store that suits its nature, instead of being fanned out to every active sink:

* **Postgres** — the commerce platform's OLTP system of record. FK-dense,
  needs referential integrity, point-in-time updates. These are exactly the
  16 tables the REST/GraphQL API serves (see ``rcd_data/api/models.py``), so
  the API keeps working untouched.
* **SQL Server** — the legacy Microsoft-shop ERP: finance ledger, plant floor
  (MES), and HCM. Zero overlap with Postgres.
* **MongoDB** — content, conversations and engagement. Free-text, nested,
  conversational or social payloads.
* **Files** — things that genuinely arrive as a file (CSV vendor feeds, XLSX
  business workbooks) plus high-volume append-only *flat* event streams, which
  go to Parquet.
* **OTel** — log-, span- and metric-shaped tables, exported over OTLP to an
  OpenTelemetry Collector rather than faked as database rows.

The explicit ``--sink csv|parquet|jsonl|xlsx|postgres|sqlserver|mongodb|all``
flags are unaffected by this module: they remain "export every table to this
one target".
"""
from __future__ import annotations

from enum import StrEnum


class Destination(StrEnum):
    """A routed table's single natural home."""

    POSTGRES = "postgres"
    SQLSERVER = "sqlserver"
    MONGODB = "mongodb"
    CSV = "csv"
    PARQUET = "parquet"
    XLSX = "xlsx"
    OTEL = "otel"


#: Destinations that are file formats (written under ``output.*_path``).
FILE_DESTINATIONS = frozenset({Destination.CSV, Destination.PARQUET, Destination.XLSX})

#: Destinations backed by a database connection.
DATABASE_DESTINATIONS = frozenset(
    {Destination.POSTGRES, Destination.SQLSERVER, Destination.MONGODB}
)

#: Tables only produced by ``generate_chunked()``, i.e. the ``loadtest`` profile.
LOADTEST_ONLY = frozenset({"machine_telemetry", "app_logs", "api_requests"})


TABLE_ROUTES: dict[str, Destination] = {
    # ---------------------------------------------------------------- Postgres
    # "RCD Commerce Platform" — OLTP system of record, API-backed.
    # This set must stay identical to the __tablename__s in api/models.py.
    "customers": Destination.POSTGRES,
    "products": Destination.POSTGRES,
    "employees": Destination.POSTGRES,
    "suppliers": Destination.POSTGRES,
    "stores": Destination.POSTGRES,
    "warehouses": Destination.POSTGRES,
    "orders": Destination.POSTGRES,
    "order_items": Destination.POSTGRES,
    "payments": Destination.POSTGRES,
    "invoices": Destination.POSTGRES,
    "campaigns": Destination.POSTGRES,
    "leads": Destination.POSTGRES,
    "tickets": Destination.POSTGRES,
    "shipments": Destination.POSTGRES,
    "purchase_orders": Destination.POSTGRES,
    "returns": Destination.POSTGRES,
    # -------------------------------------------------------------- SQL Server
    # "RCD ERP" — the finance ledger, plant floor and HCM nobody has migrated.
    "transactions": Destination.SQLSERVER,
    "expenses": Destination.SQLSERVER,
    "rcd_card_transactions": Destination.SQLSERVER,
    "stock_movements": Destination.SQLSERVER,
    "production_runs": Destination.SQLSERVER,
    "quality_checks": Destination.SQLSERVER,
    "maintenance_events": Destination.SQLSERVER,
    "attendance": Destination.SQLSERVER,
    "performance_reviews": Destination.SQLSERVER,
    # ----------------------------------------------------------------- MongoDB
    # Content, conversations & engagement — free-text / nested / social.
    "social_accounts": Destination.MONGODB,
    "social_posts": Destination.MONGODB,
    "social_metrics": Destination.MONGODB,
    "social_comments": Destination.MONGODB,
    "social_mentions": Destination.MONGODB,
    "social_dms": Destination.MONGODB,
    "influencer_partnerships": Destination.MONGODB,
    "influencer_posts": Destination.MONGODB,
    "community_forum_posts": Destination.MONGODB,
    "reviews": Destination.MONGODB,
    "ticket_messages": Destination.MONGODB,
    "call_center_calls": Destination.MONGODB,
    "engagement_surveys": Destination.MONGODB,
    # --------------------------------------------------------------- CSV feeds
    # Flat-file drops from external providers / vendor systems.
    "fx_rates": Destination.CSV,  # daily rate-provider feed
    "training_records": Destination.CSV,  # LMS export
    "recruitment_pipeline": Destination.CSV,  # ATS export
    # ---------------------------------------------------------- XLSX workbooks
    "budgets": Destination.XLSX,  # Finance planning workbook
    "social_ad_spend": Destination.XLSX,  # ad-agency monthly spend sheet
    # ------------------------------------------------------- Parquet (columnar)
    # High-volume, append-only, flat event streams.
    "web_sessions": Destination.PARQUET,
    "shopping_cart_events": Destination.PARQUET,
    "campaign_events": Destination.PARQUET,
    "email_events": Destination.PARQUET,
    "ab_test_exposures": Destination.PARQUET,
    "inventory_snapshots": Destination.PARQUET,
    # -------------------------------------------------------------------- OTel
    # Logs, spans and metrics — exported over OTLP, not stored as rows.
    "errors": Destination.OTEL,  # logs
    "security_events": Destination.OTEL,  # logs
    "app_logs": Destination.OTEL,  # logs      (loadtest only)
    "api_requests": Destination.OTEL,  # spans     (loadtest only)
    "deployments": Destination.OTEL,  # spans
    "machine_telemetry": Destination.OTEL,  # metrics   (loadtest only)
}

#: Every table the generator can produce.
KNOWN_TABLES = frozenset(TABLE_ROUTES)

#: Tables produced by every profile (i.e. excluding the chunked loadtest ones).
STANDARD_TABLES = KNOWN_TABLES - LOADTEST_ONLY


def destination_for(table: str) -> Destination | None:
    """Return the routed destination for ``table``, or ``None`` if unrouted."""
    return TABLE_ROUTES.get(table)


def tables_for(dest: Destination | str, include_loadtest: bool = True) -> frozenset[str]:
    """Return the tables routed to ``dest``.

    With ``include_loadtest=False`` the chunked loadtest-only tables are
    excluded, which is what the ``demo`` / ``standard`` profiles produce.
    """
    dest = Destination(dest)
    tables = {t for t, d in TABLE_ROUTES.items() if d is dest}
    if not include_loadtest:
        tables -= LOADTEST_ONLY
    return frozenset(tables)


def destinations_in_use(include_loadtest: bool = True) -> frozenset[Destination]:
    """Return every destination that has at least one table routed to it."""
    return frozenset(
        d
        for d in Destination
        if tables_for(d, include_loadtest=include_loadtest)
    )


def validate_routes(known_tables: frozenset[str] | set[str] | None = None) -> None:
    """Assert the routing map is internally consistent.

    Guards against drift: a table added to a generator but never routed would
    otherwise be silently dropped under ``--sink native`` instead of failing
    loudly. Called by ``rcd-data info`` and by ``tests/test_routing.py``.

    Raises:
        ValueError: if the map is missing tables, routes unknown tables, has an
            unreachable destination, or declares a loadtest table it can't route.
    """
    problems: list[str] = []

    unroutable = LOADTEST_ONLY - KNOWN_TABLES
    if unroutable:
        problems.append(
            f"LOADTEST_ONLY names tables absent from TABLE_ROUTES: {sorted(unroutable)}"
        )

    empty = [d.value for d in Destination if not tables_for(d)]
    if empty:
        problems.append(f"destinations with no tables routed to them: {sorted(empty)}")

    if known_tables is not None:
        expected = frozenset(known_tables)
        missing = expected - KNOWN_TABLES
        if missing:
            problems.append(f"tables with no route: {sorted(missing)}")
        extra = KNOWN_TABLES - expected - LOADTEST_ONLY
        if extra:
            problems.append(f"routed tables the generator never produces: {sorted(extra)}")

    if problems:
        raise ValueError("Invalid table routing: " + "; ".join(problems))


def describe_routes(include_loadtest: bool = True) -> str:
    """Render the routing map as a human-readable block for ``rcd-data info``."""
    lines: list[str] = []
    for dest in Destination:
        tables = sorted(tables_for(dest, include_loadtest=include_loadtest))
        if not tables:
            continue
        lines.append(f"  {dest.value:10s} ({len(tables):2d})  {', '.join(tables)}")
    return "\n".join(lines)
