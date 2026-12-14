"""Shared sink-access helpers for the output validation tests.

Not a test module itself (leading underscore keeps pytest from collecting it).

Under ``--sink native`` each table lives in exactly one store, so the tests
need to resolve a table to its destination before reading it — that's what
:func:`load_table` does. The single-target export sinks are still readable the
old way via :func:`load_table_from`.
"""
from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

from ..routing import Destination, destination_for

DB_DEFAULT_URLS = {
    "postgres": "postgresql+psycopg2://rcd:rcd@localhost:5432/rcd_corp",
    "sqlserver": (
        "mssql+pyodbc://rcd:rcd@localhost:1433/rcd_corp"
        "?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes"
    ),
}

DB_ENV_VARS = {
    "postgres": "RCD_POSTGRES_URL",
    "sqlserver": "RCD_SQLSERVER_URL",
}

MONGO_DEFAULT_URL = "mongodb://rcd:rcd@localhost:27017/rcd_corp?authSource=admin"

#: Destinations the tests cannot read back. Telemetry leaves over OTLP and is
#: owned by the collector/Loki/Tempo/Prometheus, not by this process.
UNREADABLE_DESTINATIONS = frozenset({Destination.OTEL})


def get_db_engine(sink: str):
    """Build a SQLAlchemy engine for 'postgres' or 'sqlserver' from env vars."""
    from sqlalchemy import create_engine

    url = os.environ.get(DB_ENV_VARS[sink], DB_DEFAULT_URLS[sink])
    return create_engine(url, pool_pre_ping=True)


def get_mongo_db():
    """Build a pymongo Database handle for the 'mongodb' sink from env vars."""
    from pymongo import MongoClient

    url = os.environ.get("RCD_MONGODB_URL", MONGO_DEFAULT_URL)
    return MongoClient(url).get_default_database()


def output_dir() -> Path:
    return Path(os.environ.get("RCD_OUTPUT_DIR", "./output"))


def file_path_for(table: str, fmt: str) -> Path:
    """Return the on-disk path a file sink writes `table` to."""
    base = output_dir() / fmt
    if fmt == "parquet":
        return base / table / "data.parquet"
    return base / f"{table}.{fmt}"


def _read_file(table: str, fmt: str) -> pd.DataFrame | None:
    if fmt == "parquet":
        # Partitioned tables are directories of dt=*/ parts, so read the dir.
        table_dir = output_dir() / "parquet" / table
        if not table_dir.exists():
            return None
        return pd.read_parquet(table_dir)
    path = file_path_for(table, fmt)
    if not path.exists():
        return None
    if fmt == "csv":
        return pd.read_csv(path)
    if fmt == "jsonl":
        return pd.read_json(path, lines=True)
    if fmt == "xlsx":
        return pd.read_excel(path)
    raise ValueError(f"Unsupported file format '{fmt}'")


def _destination(dest: Destination | str) -> Destination | str:
    """``jsonl`` is export-only, so it has no :class:`Destination`."""
    return dest if dest == "jsonl" else Destination(dest)


def load_table_from(table: str, dest: Destination | str) -> pd.DataFrame | None:
    """Read `table` from `dest`, or None if it isn't there.

    Returns None rather than raising so callers can decide whether a missing
    table is a skip (referential integrity) or a failure (completeness).
    """
    dest = _destination(dest)

    if dest in UNREADABLE_DESTINATIONS:
        return None

    if dest in (Destination.POSTGRES, Destination.SQLSERVER):
        from sqlalchemy import inspect

        engine = get_db_engine(dest.value)
        if not inspect(engine).has_table(table):
            return None
        return pd.read_sql_table(table, engine)

    if dest is Destination.MONGODB:
        collection = get_mongo_db()[table]
        if collection.estimated_document_count() == 0:
            return None
        return pd.DataFrame(list(collection.find({}, {"_id": 0})))

    return _read_file(table, str(dest))


def load_table(table: str) -> pd.DataFrame | None:
    """Read `table` from its routed destination (native mode)."""
    dest = destination_for(table)
    if dest is None:
        return None
    return load_table_from(table, dest)


def row_count_from(table: str, dest: Destination | str) -> int | None:
    """Return `table`'s row count in `dest`, or None if it isn't there.

    Counts server-side where possible so completeness checks don't pull whole
    tables into memory.
    """
    dest = _destination(dest)

    if dest in UNREADABLE_DESTINATIONS:
        return None

    if dest in (Destination.POSTGRES, Destination.SQLSERVER):
        from sqlalchemy import inspect, text

        engine = get_db_engine(dest.value)
        if not inspect(engine).has_table(table):
            return None
        with engine.connect() as conn:
            return int(conn.execute(text(f'SELECT COUNT(*) FROM "{table}"')).scalar_one())

    if dest is Destination.MONGODB:
        db = get_mongo_db()
        if table not in db.list_collection_names():
            return None
        return int(db[table].count_documents({}))

    df = _read_file(table, str(dest))
    return None if df is None else len(df)


def existing_tables_in(dest: Destination | str) -> set[str]:
    """List the table names actually present in `dest`.

    Used by the completeness tests to prove routing *removed* duplication —
    a store holding tables that aren't routed to it means the split leaked.
    """
    dest = _destination(dest)

    if dest in UNREADABLE_DESTINATIONS:
        return set()

    if dest in (Destination.POSTGRES, Destination.SQLSERVER):
        from sqlalchemy import inspect

        return set(inspect(get_db_engine(dest.value)).get_table_names())

    if dest is Destination.MONGODB:
        return set(get_mongo_db().list_collection_names())

    base = output_dir() / str(dest)
    if not base.exists():
        return set()
    if dest is Destination.PARQUET:
        return {p.name for p in base.iterdir() if p.is_dir()}
    suffix = f".{dest}"
    return {p.stem for p in base.iterdir() if p.is_file() and p.suffix == suffix}
