"""SQL Server output sink for RCD Corp data generator."""
from __future__ import annotations

import os

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

from .relational import RelationalSink

DEFAULT_URL = (
    "mssql+pyodbc://rcd:rcd@localhost:1433/rcd_corp"
    "?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes"
)


class SQLServerSink(RelationalSink):
    name = "sqlserver"
    # method=None: SQL Server caps a statement at 2,100 parameters.
    to_sql_options = {"chunksize": 1_000, "method": None}

    def __init__(self, connection_url: str | None = None) -> None:
        super().__init__()
        url = connection_url or os.environ.get("RCD_SQLSERVER_URL", DEFAULT_URL)
        self.engine: Engine = create_engine(url, pool_pre_ping=True, fast_executemany=True)
