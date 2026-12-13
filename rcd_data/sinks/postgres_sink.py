"""PostgreSQL output sink for RCD Corp data generator."""
from __future__ import annotations

import os

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

from .relational import RelationalSink

DEFAULT_URL = "postgresql+psycopg2://rcd:rcd@localhost:5432/rcd_corp"


class PostgresSink(RelationalSink):
    name = "postgres"
    to_sql_options = {"chunksize": 10_000, "method": "multi"}

    def __init__(self, connection_url: str | None = None) -> None:
        super().__init__()
        url = connection_url or os.environ.get("RCD_POSTGRES_URL", DEFAULT_URL)
        self.engine: Engine = create_engine(url, pool_pre_ping=True)
