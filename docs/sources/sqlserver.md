# SQL Server — "RCD ERP"

The legacy Microsoft shop: the finance ledger, the plant floor (MES) and HCM.
The system nobody has migrated yet.

**Zero overlap with PostgreSQL** — that is the point of the split, and
`test_postgres_and_sqlserver_do_not_overlap` enforces it. These nine tables
reference the Postgres master data by key (`employee_id`, `product_sku`,
`warehouse_id`) but live in a different engine, which is what makes the
referential-integrity suite a genuine cross-store test.

## Connection

```bash
export RCD_SQLSERVER_URL="mssql+pyodbc://sa:Rcd!Passw0rd@localhost:1433/rcd_corp?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes"
```

Needs the **ODBC Driver 18 for SQL Server** on the client. The compose stack
runs `sqlserver-init` first to create the `rcd_corp` database, because
`to_sql` can create tables but not databases.

## How it is written

[`SQLServerSink`](../../rcd_data/sinks/sqlserver_sink.py) uses
`DataFrame.to_sql(method=None, chunksize=1_000)` with
`fast_executemany=True`.

* `generate` → `if_exists="replace"`: table dropped and recreated.
* `stream` → `if_exists="append"`.

The small chunk size and `method=None` (row-wise executemany rather than
multi-row VALUES) are deliberate: SQL Server caps a statement at 2,100
parameters, which a 10,000-row multi-row insert blows through immediately.

Expect `attendance` to dominate load time — it is by far the largest table in
the whole stack.

## Timing summary

| Table | `generate` rows (demo) | Formula | Per stream tick |
|---|---|---|---|
| `attendance` | ~51,400 | `min(n_employees, 500) × weekdays in window` | ~8,600 |
| `transactions` | 1,000 | `max(1000, scale×1000)` | 1,000 |
| `expenses` | 500 | `max(500, scale×200)` | 500 |
| `rcd_card_transactions` | 500 | `max(500, scale×500)` | 500 |
| `stock_movements` | 500 | `max(500, scale×500)` | 500 |
| `production_runs` | 100 | `max(100, scale×100)` | 100 |
| `quality_checks` | ~200 | 1–3 per production run | ~200 |
| `maintenance_events` | 50 | `max(50, scale×50)` | 50 |
| `performance_reviews` | 200 | `min(n_employees, 1000)` | 200 |

`attendance` streams ~8,600 rows per tick because its row count is driven by
the 60-day streaming window (~43 weekdays × 200 employees), not by
`--rows-per-tick`. On a 300-second interval that is ~2.5M rows per day — the
one table worth watching if disk grows unexpectedly.

---

# Finance ledger

## `transactions`

A general-ledger journal. Accounts are opaque `ACC-NNNN` strings with no
chart-of-accounts table behind them, and debits/credits do not balance — this
is transaction *volume* for pipeline testing, not a reconcilable ledger.

**Timing** — `created_at` is a uniform timestamp (any hour) across the window.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `type` | text | `sale` 70% \| `refund` 10% \| `adjustment` 8% \| `fee` 7% \| `transfer` 5% |
| `amount` | float | normal-clipped µ 500, 1–100,000 |
| `currency` | text | BRL / MXN / EUR / USD, uniform |
| `from_account` | text | `ACC-1000`–`ACC-9998`, random |
| `to_account` | text | same; may equal `from_account` |
| `created_at` | timestamp | uniform, any hour |
| `status` | text | `completed` 92% \| `pending` 6% \| `failed` 2% |
| `reference` | text | `TXN-NNNNNN` |

## `expenses`

Employee expense claims with an approval workflow.

**Timing** — `date` is a uniform date (no time component).

**Note** — `approved_by` is drawn independently of `employee_id`, so an
employee can approve their own claim. `department` is drawn from a reduced
6-value list (with a literal `Other`), not the 13 real departments in
`employees.department` — so don't join those two columns.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `category` | text | software 20% \| travel 15% \| marketing 12% \| consulting/office_supplies 10% \| training 8% \| meals 7% \| utilities/miscellaneous 5% |
| `amount` | float | normal-clipped µ 150, 10–5,000 |
| `currency` | text | always `BRL` |
| `department` | text | Engineering/Marketing/Sales 20% \| Finance 15% \| HR 10% \| Other 15% |
| `employee_id` | uuid text | → `employees.id` (Postgres) |
| `approved_by` | uuid text | → `employees.id`, independent of claimant |
| `date` | date | uniform in window |
| `description` | text | `Expense item N` — placeholder, not meaningful |
| `status` | text | `approved` 80% \| `pending` 15% \| `rejected` 5% |

## `rcd_card_transactions`

The co-branded "RCD Card" consumer credit product — customer-facing card
spend, including declines. This is where failed payments live; `payments` in
Postgres is approved-only.

**Timing** — `posted_at` is a uniform timestamp, with no settlement lag
modelled.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `card_id` | text | `CARD-NNNNNN`; **not stable per customer** — redrawn per row |
| `customer_id` | uuid text | → `customers.id` (Postgres) |
| `merchant_category` | text | `electronics` 20%, the other 9 share the rest |
| `amount` | float | normal-clipped µ 120, 5–8,000 |
| `currency` | text | always `BRL` |
| `status` | text | `approved` (three list entries + weights) \| `declined` \| `pending` |
| `posted_at` | timestamp | uniform, any hour |

---

# Warehouse ledger

## `stock_movements`

Every physical movement of stock in and out of a warehouse — the transactional
counterpart to `inventory_snapshots` (which is a weekly position in Parquet).
It lives in the ERP because warehouse management is part of the same legacy
system as the plant floor.

**Timing** — `created_at` is a uniform timestamp (any hour) across the
window, so movements happen overnight too.

**Note** — the movements do **not** reconcile with `inventory_snapshots`:
levels there are redrawn independently each week rather than derived from
these rows. Summing `quantity` by SKU and warehouse will not reproduce a
snapshot's `quantity_on_hand`. Also note `quantity` is always positive —
direction lives in `movement_type`, not in the sign.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `product_sku` | text | → `products.sku` (Postgres) |
| `warehouse_id` | uuid text | → `warehouses.id` (Postgres) |
| `movement_type` | text | `inbound`/`outbound` 35% each \| `transfer` 12% \| `adjustment` 8% \| `return` 7% \| `damage_write_off` 3% |
| `quantity` | int | 1–499, always positive |
| `unit_cost` | float | normal-clipped µ 100, 10–5,000 |
| `reason` | text | `Auto movement N` — placeholder |
| `reference_id` | uuid text | a fresh UUID — **dangling**, joins to nothing (not a PO, order or return id) |
| `created_at` | timestamp | uniform, any hour |

---

# Plant floor (MES)

Three factories — **São Paulo** (45%), **Manaus** (35%), **Monterrey** (20%)
— with 20 machines each, IDs shaped `MCH-SÃO-001` … `MCH-MON-020`.

## `production_runs`

Status from the `ProductionRunStatus` state machine.

**Timing** — `started_at` is a uniform timestamp in the window minus one day.
`completed_at` is 8–72 hours later, and set **only** for `completed` runs.

**Yield** — `actual_qty = planned_qty × uniform(0.75, 1.05)`, so most runs
under-deliver and a few overshoot.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `product_sku` | text | → `products.sku` (Postgres) |
| `factory_location` | text | São Paulo / Manaus / Monterrey |
| `planned_qty` | int | 500–9,999 |
| `actual_qty` | int | `planned_qty × 0.75–1.05` |
| `status` | text | terminal state of `ProductionRunStatus` |
| `started_at` | timestamp | |
| `completed_at` | timestamp \| null | completed runs only |
| `operator_id` | uuid text | → `employees.id` (Postgres) |
| `shift` | text | `morning` 40% \| `afternoon` 35% \| `night` 25% |

## `quality_checks`

1–3 checks per production run — the only table here with a true parent/child
relationship inside SQL Server.

**Timing** — `checked_at` is copied verbatim from the parent run's
`started_at`, so all checks for a run share one timestamp and none of them
fall after the run completes.

**Defects** — `pass_rate` is a Beta(9,1) draw (heavily skewed high, median
≈ 0.93); `defects_found = (1 - pass_rate) × actual_qty`, so defect counts
scale with batch size. `result` is `pass` at ≥ 0.95, which means a **majority
of checks fail** despite the high pass rates.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `production_run_id` | uuid text | → `production_runs.id` (same database) |
| `inspector_id` | uuid text | → `employees.id` (Postgres) |
| `check_type` | text | visual_inspection, functional_test, dimensional_check, stress_test, final_qa |
| `pass_rate` | float | Beta(9,1), 4 dp |
| `defects_found` | int | `(1 - pass_rate) × actual_qty` |
| `sample_size` | int | 10–99 |
| `result` | text | `pass` if `pass_rate ≥ 0.95` else `fail` |
| `checked_at` | timestamp | = parent run's `started_at` |

## `maintenance_events`

**Timing** — `started_at` uniform in the window minus 8 hours;
`completed_at = started_at + downtime_h`, always set (no open work orders).

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `machine_id` | text | `MCH-<FAC>-NNN`, drawn from all 60 |
| `factory` | text | drawn independently of `machine_id` — **may disagree with its prefix** |
| `type` | text | `preventive` 40% \| `corrective` 35% \| `emergency` 15% \| `calibration` 10% |
| `description` | text | `Maintenance event N` — placeholder |
| `technician_id` | uuid text | → `employees.id` (Postgres) |
| `started_at` | timestamp | |
| `completed_at` | timestamp | `started_at + downtime_h` |
| `downtime_h` | float | normal-clipped µ 4, 0.5–72 |
| `cost` | float | normal-clipped µ 500, 50–20,000 |
| `currency` | text | always `BRL` |

---

# HCM

## `attendance`

Daily clock-in records, **weekdays only** (`d.weekday() < 5`) — no weekend
rows at all, and holidays appear as a `status` value rather than a gap.
Capped at 500 employees sampled without replacement, so in `standard` and
`loadtest` only 500 of the 4,200 employees ever have attendance.

**Timing** — one row per sampled employee per weekday in the window. This is
the densest table in the project: ~51k rows for `demo`, and the formula scales
with the window rather than with `scale`.

**Hours** — `present`/`remote` draw normal-clipped(8.0, 1.0, 4.0, 12.0);
`late` draws (6.0, 1.0, 3.0, 8.0); everything else is 0.0.
`overtime_h = max(0, hours_worked - 8)`.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `employee_id` | uuid text | → `employees.id` (Postgres) |
| `date` | date | weekdays only |
| `check_in` | text \| null | `"07:00:00"` / `"08:00:00"` / `"09:00:00"` — a **string**, hour granularity; null unless present/remote |
| `check_out` | text \| null | `"16:00:00"`–`"19:00:00"`; null unless present/remote |
| `status` | text | `present` 70% \| `remote` 15% \| `late` 5% \| `holiday` 4% \| `absent`/`sick_leave` 3% |
| `hours_worked` | float | see above; 0.0 for absent/holiday/sick |
| `overtime_h` | float | `max(0, hours_worked - 8)` |

Note `check_in`/`check_out` are clock strings, not timestamps, and are
inconsistent with `hours_worked` (which is drawn independently). Use
`hours_worked` for any duration maths.

## `performance_reviews`

**Timing** — `reviewed_at` is a uniform date in the window. `period` is
`<start_year>-H1` or `-H2`, drawn at random and **not** correlated with
`reviewed_at`, so an H1 review can be dated in December.

**Note** — reviewees are sampled *without* replacement (one review per
employee, capped at 1,000), but reviewers *with* replacement, and nothing
prevents `reviewer_id == employee_id`. `score` and `rating` are drawn
independently, so a 4.8 score can carry `below_expectations`.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `employee_id` | uuid text | → `employees.id` (Postgres), unique per run |
| `reviewer_id` | uuid text | → `employees.id`, may be self |
| `period` | text | `YYYY-H1` \| `YYYY-H2` |
| `score` | float | normal-clipped µ 3.5, 1.0–5.0 |
| `rating` | text | `meets_expectations` 60% \| `exceeds` 20% \| `below` 15% \| `needs_improvement` 5% — independent of `score` |
| `comments` | text | `Performance review for period <period>.` — placeholder |
| `reviewed_at` | date | uniform in window |

---

## Querying it

```bash
docker exec rcd_sqlserver /opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -d rcd_corp \
  -Q "SELECT name FROM sys.tables ORDER BY name"     # expect exactly 9
```

```sql
-- Plant yield by factory
SELECT factory_location,
       COUNT(*) AS runs,
       SUM(planned_qty) AS planned,
       SUM(actual_qty)  AS actual,
       ROUND(100.0 * SUM(actual_qty) / SUM(planned_qty), 1) AS yield_pct
FROM production_runs GROUP BY factory_location;

-- Overtime leaderboard
SELECT employee_id, SUM(overtime_h) AS ot
FROM attendance GROUP BY employee_id ORDER BY ot DESC;

-- Decline rate on the card product
SELECT status, COUNT(*) FROM rcd_card_transactions GROUP BY status;
```
