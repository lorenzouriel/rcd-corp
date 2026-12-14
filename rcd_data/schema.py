"""Relational schema shared by the Postgres and SQL Server stores.

Both databases hold every table below, each with its own dataset. Tables are
created with their primary key; foreign keys are added once the data is loaded
(see :mod:`rcd_data.sinks.relational`), so load order doesn't matter for
``generate``. ``stream`` appends into constrained tables, so it inserts in
:data:`LOAD_ORDER` (parents first).
"""
from __future__ import annotations

from sqlalchemy import (
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    Unicode,
    UnicodeText,
)
from sqlalchemy.dialects.mssql import DATETIME2

metadata = MetaData()

ID = String(36)
SKU = String(20)
CODE = Unicode(50)
NAME = Unicode(200)
TEXT = Unicode(500)
MONEY = Numeric(18, 2, asdecimal=False)
RATIO = Numeric(9, 4, asdecimal=False)
TIMESTAMP = DateTime().with_variant(DATETIME2(), "mssql")

#: (table, column) -> (referenced table, referenced column)
FOREIGN_KEYS: dict[tuple[str, str], tuple[str, str]] = {}


def _table(name: str, *specs: tuple) -> Table:
    """Define a table from ``(column, type[, "table.column"])`` specs.

    The first column is the primary key. A third element declares a foreign key.
    """
    columns = []
    for i, (column, type_, *ref) in enumerate(specs):
        columns.append(Column(column, type_, primary_key=i == 0, autoincrement=False))
        if ref:
            FOREIGN_KEYS[(name, column)] = tuple(ref[0].split("."))
    return Table(name, metadata, *columns)


# Declared parents-first: this order is LOAD_ORDER.

_table(
    "suppliers",
    ("id", ID), ("name", NAME), ("country", CODE), ("rating", Float),
    ("lead_time_days", Integer), ("payment_terms", CODE), ("category", CODE),
)
_table(
    "products",
    ("sku", SKU), ("name", NAME), ("category", CODE), ("subcategory", CODE),
    ("brand", CODE), ("cost", MONEY), ("price", MONEY), ("currency", CODE),
    ("margin", RATIO), ("supplier_id", ID, "suppliers.id"), ("weight_kg", Float),
    ("launch_date", Date), ("is_active", Boolean),
)
_table(
    "customers",
    ("id", ID), ("name", NAME), ("email", NAME), ("phone", CODE),
    ("cpf_or_cnpj", CODE), ("segment", CODE), ("country", CODE), ("state", CODE),
    ("city", NAME), ("signup_date", Date), ("ltv_tier", CODE),
    ("preferred_channel", CODE), ("loyalty_points", Integer),
)
_table(
    "employees",
    ("id", ID), ("name", NAME), ("email", NAME), ("department", CODE),
    ("role", NAME), ("manager_id", ID, "employees.id"), ("hire_date", Date),
    ("salary", MONEY), ("location", NAME), ("employment_type", CODE),
    ("level", CODE), ("country", CODE),
)
_table(
    "stores",
    ("id", ID), ("name", NAME), ("region", CODE), ("country", CODE),
    ("city", NAME), ("type", CODE), ("opening_date", Date), ("size_sqm", Integer),
    ("manager_employee_id", ID, "employees.id"),
)
_table(
    "warehouses",
    ("id", ID), ("name", NAME), ("location", NAME), ("country", CODE),
    ("capacity_m3", Integer), ("manager_id", ID, "employees.id"), ("type", CODE),
)
_table(
    "campaigns",
    ("id", ID), ("name", NAME), ("type", CODE), ("channel", CODE),
    ("start_date", Date), ("end_date", Date), ("budget", MONEY),
    ("actual_spend", MONEY), ("currency", CODE), ("target_segment", CODE),
    ("status", CODE), ("owner_employee_id", ID, "employees.id"),
)
_table(
    "orders",
    ("id", ID), ("customer_id", ID, "customers.id"), ("store_id", ID, "stores.id"),
    ("channel", CODE), ("marketplace", CODE), ("status", CODE), ("subtotal", MONEY),
    ("shipping", MONEY), ("tax", MONEY), ("total", MONEY), ("currency", CODE),
    ("promo_code", CODE), ("created_at", TIMESTAMP), ("date", Date),
)
_table(
    "order_items",
    ("id", ID), ("order_id", ID, "orders.id"), ("product_id", SKU, "products.sku"),
    ("quantity", Integer), ("unit_price", MONEY), ("discount_pct", Float),
    ("line_total", MONEY),
)
_table(
    "payments",
    ("id", ID), ("order_id", ID, "orders.id"), ("method", CODE),
    ("installments", Integer), ("status", CODE), ("gateway", CODE),
    ("processing_fee", MONEY), ("authorized_at", TIMESTAMP), ("currency", CODE),
)
_table(
    "invoices",
    ("id", ID), ("order_id", ID, "orders.id"), ("customer_id", ID, "customers.id"),
    ("amount", MONEY), ("currency", CODE), ("issued_at", Date), ("due_at", Date),
    ("status", CODE), ("payment_method", CODE),
)
_table(
    "leads",
    ("id", ID), ("customer_id", ID, "customers.id"), ("source", CODE),
    ("campaign_id", ID, "campaigns.id"), ("status", CODE), ("score", Integer),
    ("created_at", TIMESTAMP), ("updated_at", TIMESTAMP),
    ("owner_employee_id", ID, "employees.id"),
)
_table(
    "tickets",
    ("id", ID), ("customer_id", ID, "customers.id"), ("channel", CODE),
    ("category", CODE), ("subject", NAME), ("status", CODE), ("priority", CODE),
    ("sentiment", CODE), ("created_at", TIMESTAMP), ("resolved_at", Date),
    ("csat_score", Float), ("agent_id", ID, "employees.id"),
)
_table(
    "shipments",
    ("id", ID), ("order_id", ID, "orders.id"),
    ("warehouse_id", ID, "warehouses.id"), ("carrier", CODE),
    ("tracking_number", CODE), ("status", CODE), ("weight_kg", Float),
    ("created_at", Date), ("delivered_at", Date),
)
_table(
    "purchase_orders",
    ("id", ID), ("supplier_id", ID, "suppliers.id"),
    ("warehouse_id", ID, "warehouses.id"), ("status", CODE),
    ("total_amount", MONEY), ("currency", CODE), ("ordered_at", Date),
    ("expected_at", Date), ("received_at", Date), ("notes", UnicodeText),
)
_table(
    "returns",
    ("id", ID), ("order_id", ID, "orders.id"),
    ("customer_id", ID, "customers.id"), ("product_sku", SKU, "products.sku"),
    ("reason", CODE), ("quantity", Integer), ("status", CODE),
    ("created_at", TIMESTAMP), ("refund_amount", MONEY), ("currency", CODE),
)
_table(
    "transactions",
    ("id", ID), ("type", CODE), ("amount", MONEY), ("currency", CODE),
    ("from_account", CODE), ("to_account", CODE), ("created_at", TIMESTAMP),
    ("status", CODE), ("reference", CODE),
)
_table(
    "expenses",
    ("id", ID), ("category", CODE), ("amount", MONEY), ("currency", CODE),
    ("department", CODE), ("employee_id", ID, "employees.id"),
    ("approved_by", ID, "employees.id"), ("date", Date), ("description", TEXT),
    ("status", CODE),
)
_table(
    "rcd_card_transactions",
    ("id", ID), ("card_id", CODE), ("customer_id", ID, "customers.id"),
    ("merchant_category", CODE), ("amount", MONEY), ("currency", CODE),
    ("status", CODE), ("posted_at", TIMESTAMP),
)
_table(
    "stock_movements",
    ("id", ID), ("product_sku", SKU, "products.sku"),
    ("warehouse_id", ID, "warehouses.id"), ("movement_type", CODE),
    ("quantity", Integer), ("unit_cost", MONEY), ("reason", TEXT),
    ("reference_id", ID), ("created_at", TIMESTAMP),
)
_table(
    "production_runs",
    ("id", ID), ("product_sku", SKU, "products.sku"), ("factory_location", CODE),
    ("planned_qty", Integer), ("actual_qty", Integer), ("status", CODE),
    ("started_at", TIMESTAMP), ("completed_at", TIMESTAMP),
    ("operator_id", ID, "employees.id"), ("shift", CODE),
)
_table(
    "quality_checks",
    ("id", ID), ("production_run_id", ID, "production_runs.id"),
    ("inspector_id", ID, "employees.id"), ("check_type", CODE),
    ("pass_rate", RATIO), ("defects_found", Integer), ("sample_size", Integer),
    ("result", CODE), ("checked_at", TIMESTAMP),
)
_table(
    "maintenance_events",
    ("id", ID), ("machine_id", CODE), ("factory", CODE), ("type", CODE),
    ("description", TEXT), ("technician_id", ID, "employees.id"),
    ("started_at", TIMESTAMP), ("completed_at", TIMESTAMP), ("downtime_h", Float),
    ("cost", MONEY), ("currency", CODE),
)
_table(
    "attendance",
    ("id", ID), ("employee_id", ID, "employees.id"), ("date", Date),
    ("check_in", String(8)), ("check_out", String(8)), ("status", CODE),
    ("hours_worked", Float), ("overtime_h", Float),
)
_table(
    "performance_reviews",
    ("id", ID), ("employee_id", ID, "employees.id"),
    ("reviewer_id", ID, "employees.id"), ("period", CODE), ("score", Float),
    ("rating", CODE), ("comments", TEXT), ("reviewed_at", Date),
)

TABLES: dict[str, Table] = dict(metadata.tables)

LOAD_ORDER: tuple[str, ...] = tuple(TABLES)
