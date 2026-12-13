"""Unit tests for the shared relational schema. No database needed."""
from __future__ import annotations

from ..api import models
from ..routing import RELATIONAL_TABLES
from ..schema import FOREIGN_KEYS, LOAD_ORDER, TABLES


def test_schema_covers_exactly_the_relational_tables():
    assert set(TABLES) == RELATIONAL_TABLES


def test_foreign_keys_point_at_primary_keys():
    for (table, column), (parent, parent_column) in FOREIGN_KEYS.items():
        assert column in TABLES[table].columns, f"{table}.{column}"
        assert [c.name for c in TABLES[parent].primary_key] == [parent_column]
        assert TABLES[table].c[column].type.length == TABLES[parent].c[parent_column].type.length


def test_load_order_puts_parents_first():
    """`stream` appends into constrained tables in this order."""
    for (table, _), (parent, _) in FOREIGN_KEYS.items():
        assert parent == table or LOAD_ORDER.index(parent) < LOAD_ORDER.index(table)


def test_api_models_match_the_schema():
    for model in models.Base.registry.mappers:
        name = model.local_table.name
        assert set(model.local_table.columns.keys()) == set(TABLES[name].columns.keys()), name
