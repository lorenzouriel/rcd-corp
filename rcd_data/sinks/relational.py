"""Shared writer for the two relational stores (Postgres and SQL Server).

Tables declared in :mod:`rcd_data.schema` get that schema, with primary keys on
creation and foreign keys added by :meth:`RelationalSink.finalize`. Any other
table (only reachable through an export sink) is written with plain
``DataFrame.to_sql``.
"""
from __future__ import annotations

import pandas as pd
import structlog
from sqlalchemy import inspect, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from ..schema import FOREIGN_KEYS, TABLES

log = structlog.get_logger()

#: Rows per INSERT batch.
BATCH_ROWS = 10_000


def _fk_name(table: str, column: str) -> str:
    return f"fk_{table}_{column}"


def _records(df: pd.DataFrame) -> list[dict]:
    """Rows as native Python values, with NaN/NaT turned into NULL."""
    return df.astype(object).where(df.notna(), None).to_dict(orient="records")


class RelationalSink:
    name: str
    engine: Engine
    #: ``to_sql`` settings for tables outside the schema.
    to_sql_options: dict

    def __init__(self) -> None:
        self._constraints_dropped = False
        self.wrote_anything = False

    def write(
        self,
        table_name: str,
        df: pd.DataFrame,
        partition_col: str | None = None,
        append: bool = False,
    ) -> None:
        if df is None or df.empty:
            log.warning(f"{self.name}_skip_empty", table=table_name)
            return

        table = TABLES.get(table_name)
        if table is None:
            df.to_sql(
                name=table_name,
                con=self.engine,
                if_exists="append" if append else "replace",
                index=False,
                **self.to_sql_options,
            )
        else:
            unknown = set(df.columns) - set(table.columns.keys())
            if unknown:
                raise ValueError(
                    f"'{table_name}' has columns missing from rcd_data.schema: {sorted(unknown)}"
                )
            if not append:
                self._drop_foreign_keys()
            with self.engine.begin() as conn:
                if not append:
                    table.drop(conn, checkfirst=True)
                table.create(conn, checkfirst=True)
                for start in range(0, len(df), BATCH_ROWS):
                    conn.execute(table.insert(), _records(df.iloc[start : start + BATCH_ROWS]))
        self.wrote_anything = True
        log.info(f"{self.name}_written", table=table_name, rows=len(df), append=append)

    def finalize(self, strict: bool = True) -> None:
        """Add every foreign key whose two tables exist and doesn't have it yet.

        With ``strict=False`` (a partial ``--only`` run) a key that the existing
        rows violate is reported and left off instead of failing the run.
        """
        inspector = inspect(self.engine)
        existing = set(inspector.get_table_names())
        quote = self.engine.dialect.identifier_preparer.quote_identifier
        added = 0
        for (table, column), (parent, parent_column) in FOREIGN_KEYS.items():
            if table not in existing or parent not in existing:
                continue
            name = _fk_name(table, column)
            if any(fk["name"] == name for fk in inspector.get_foreign_keys(table)):
                continue
            statement = (
                f"ALTER TABLE {quote(table)} ADD CONSTRAINT {quote(name)} "
                f"FOREIGN KEY ({quote(column)}) REFERENCES {quote(parent)} ({quote(parent_column)})"
            )
            try:
                with self.engine.begin() as conn:
                    conn.execute(text(statement))
                added += 1
            except SQLAlchemyError as exc:
                if strict:
                    raise
                log.warning(
                    f"{self.name}_foreign_key_not_added",
                    constraint=name,
                    error=str(exc.__cause__ or exc).splitlines()[0],
                    hint="a table it spans was not regenerated; run a full generate",
                )
        self._constraints_dropped = False
        if added:
            log.info(f"{self.name}_foreign_keys_added", count=added)

    def _drop_foreign_keys(self) -> None:
        """Remove the schema's foreign keys so tables can be dropped and reloaded."""
        if self._constraints_dropped:
            return
        inspector = inspect(self.engine)
        quote = self.engine.dialect.identifier_preparer.quote_identifier
        statements = [
            f"ALTER TABLE {quote(table)} DROP CONSTRAINT {quote(fk['name'])}"
            for table in inspector.get_table_names()
            if table in TABLES
            for fk in inspector.get_foreign_keys(table)
        ]
        with self.engine.begin() as conn:
            for statement in statements:
                conn.execute(text(statement))
        self._constraints_dropped = True
