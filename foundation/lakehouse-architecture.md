# RCD Corp Lakehouse — Foundation Design

Medallion-architecture lakehouse plan built on top of the `rcd_data` synthetic
data generator. The generator's 55 tables (across 10 domains) are split across
five *simulated source systems* — PostgreSQL, SQL Server, MongoDB, flat files,
and an OpenTelemetry pipeline — mirroring the kind of heterogeneous sources a
real mid-to-large enterprise would have. Bronze/silver/gold sits on top and
unifies them.

The generator enforces this split itself: `--sink native` (the default) writes
each table **once**, to the destination declared in
[`rcd_data/routing.py`](../rcd_data/routing.py). The tables below are
generated from that map, so this document and the generator cannot drift.

For the per-table detail this document deliberately omits — schemas, value
distributions, backfill windows and streaming cadence per source — see
[`docs/sources/`](../docs/sources/). That is the reference to read before
writing a bronze ingestion for any of these zones.

Design-only document. No compute engine (DuckDB / dbt / Spark) has been
chosen yet — that's an open decision, see bottom.

---

## 1. Source-system split

Each table lives in exactly one store. `rcd-data info` prints this same map.

### PostgreSQL — "RCD Commerce Platform" (16 tables)

The OLTP system of record: relational, FK-dense, point-in-time updates.
This set is exactly what the REST/GraphQL query API
([`rcd_data/api/models.py`](../rcd_data/api/models.py)) serves, which is
asserted by a test — so bronze can also reach this zone over the API instead
of the database if that's more convenient.

| Group | Tables |
|---|---|
| Master/reference | `customers`, `products`, `employees`, `suppliers`, `stores`, `warehouses` |
| Sales core | `orders`, `order_items`, `payments` |
| Finance | `invoices` |
| Marketing | `campaigns`, `leads` |
| Support | `tickets` |
| Supply chain ops | `shipments`, `purchase_orders`, `returns` |

### SQL Server — "RCD ERP" (9 tables)

The legacy Microsoft-shop ERP nobody has migrated yet: the finance ledger,
the plant floor (MES), and HCM. Deliberately **zero overlap** with Postgres —
this is a split by system of record, not a mirror, so bronze has to join
across two relational engines the way it would in a real company.

| Group | Tables |
|---|---|
| Finance ledger | `transactions`, `expenses`, `rcd_card_transactions` |
| Supply chain ERP | `stock_movements` |
| Manufacturing (MES) | `production_runs`, `quality_checks`, `maintenance_events` |
| HCM | `attendance`, `performance_reviews` |

### MongoDB — content, conversations & engagement (13 tables)

Document-shaped: free-text, nested, conversational or social payloads, with
loose and drifting schemas. Bronze should treat these as schema-on-read.

| Group | Tables |
|---|---|
| Social | `social_accounts`, `social_posts`, `social_metrics`, `social_comments`, `social_mentions`, `social_dms` |
| Influencer & community | `influencer_partnerships`, `influencer_posts`, `community_forum_posts`, `reviews` |
| Support conversations | `ticket_messages`, `call_center_calls` |
| HR | `engagement_surveys` |

### Flat files — vendor drops & batch feeds (11 tables)

Two different things share this zone, and bronze should treat them
differently. CSV/XLSX are loosely governed vendor exports that arrive as
files in the real world; Parquet is the generator's own columnar output for
high-volume append-only event streams.

| Format | Tables | Why |
|---|---|---|
| CSV | `fx_rates`, `training_records`, `recruitment_pipeline` | daily rate-provider feed; LMS export; ATS export |
| XLSX | `budgets`, `social_ad_spend` | Finance planning workbook; ad-agency monthly spend sheet |
| Parquet | `web_sessions`, `shopping_cart_events`, `campaign_events`, `email_events`, `ab_test_exposures`, `inventory_snapshots` | high-volume, append-only, flat → columnar |

> JSONL is intentionally **not** a routing destination — it stays an
> export-only format (`--sink jsonl`), since MongoDB already covers the
> document-shaped tables.

### OpenTelemetry — logs, traces & metrics (6 tables)

These never land as files or rows at all. They are exported over OTLP to an
OpenTelemetry Collector, which fans them out to Loki (logs), Tempo (traces)
and Prometheus (metrics) — see `docker/otel-collector-config.yaml`.

| Signal | Tables | Shape |
|---|---|---|
| Logs | `errors`, `security_events`, `app_logs`¹ | severity + body + attributes |
| Traces | `api_requests`¹, `deployments` | spans with real start/end times |
| Metrics | `machine_telemetry`¹ | one gauge per sensor column |

¹ `loadtest` profile only — see [Note on loadtest-only tables](#note-on-loadtest-only-tables).

**This changes the bronze story for the observability zone.** There is no file
to land and no table to extract: the data is in Loki/Tempo/Prometheus, and
bronze either queries those APIs or taps the collector with a second exporter
(the natural choice is adding a `file` or object-store exporter to the
collector's `logs` pipeline, which lands OTLP JSON straight into bronze).
Event timestamps are preserved per record, so these remain historically
accurate rather than collapsing to ingestion time.

> **Backfilling telemetry is the one genuinely awkward part of this split.**
> `generate` writes up to four years of history, while Loki, Tempo and
> Prometheus are all built for a recent window and reject or hide data that
> falls too far behind a stream's head. `docker/` carries the settings that
> make the backfill land (notably Loki's `max_chunk_age` plus a short
> `chunk_idle_period`, and Prometheus's `out_of_order_time_window`). If you
> only need telemetry to *look* live, `rcd-data stream` is the better fit for
> this zone.

---

## 2. Medallion layers

### Bronze (landing, schema-on-read)

- Extract as-is from each source, tagged with `_source_system`,
  `_source_format`, `_ingested_at`. No joins, no transformation.
- Postgres / SQL Server → batch or incremental extract per table.
  MongoDB → document dump, schema-on-read. CSV/XLSX → raw append, columns read
  as strings (mimics real-world messiness). Parquet → pass-through
  copy/repartition. OTel → see the note in §1; there is no file to land.
- Layout convention: `lakehouse/bronze/<source>/<table>/dt=YYYY-MM-DD/`.

### Silver (conformed)

- Type casting, dedup, timestamp normalization to UTC, currency
  normalization via `fx_rates`.
- Referential integrity enforced against conformed dimensions — this
  generalizes the checks already in
  [`rcd_data/tests/test_referential_integrity.py`](../rcd_data/tests/test_referential_integrity.py),
  now applied post-ingestion instead of at generation time.
- Split conformed **dimensions** (customers, products, employees, stores,
  warehouses, suppliers — SCD2 if history is wanted) from conformed
  **facts** (orders, tickets, telemetry, etc.), regardless of which of the
  5 sources they came from.
- Note that the dimension keys are resolved in Postgres while several fact
  tables live in SQL Server, MongoDB or files, so silver is where the
  cross-store FK graph actually gets stitched together. The generator's own
  cross-store checks in
  [`test_referential_integrity.py`](../rcd_data/tests/test_referential_integrity.py)
  are the reference for which joins are expected to hold.

### Gold (marts)

Business-facing, denormalized, one mart per domain:

- `sales_mart` — revenue/AOV/orders by day-store-region
- `customer_360` — orders + tickets + social sentiment + campaigns per customer
- `finance_mart` — P&L-style rollups, budget vs. actual
- `supply_chain_mart` — inventory turns, fulfillment SLAs, PO cycle time
- `marketing_mart` — funnel/CAC/ROI by campaign
- `ops_mart` — error rates, deploy frequency, SLIs from observability
- `hr_mart` — headcount, attrition, engagement trends
- `crisis_impact` (optional) — leverages the generator's existing crisis-day
  mechanism to show cross-domain effects (ticket spikes, sentiment drops,
  cancellations) in one view

---

## 3. How to generate each dataset

One command produces the whole split — the generator routes each table to its
own store, so there is nothing to deduplicate afterwards:

```bash
export RCD_POSTGRES_URL="postgresql+psycopg2://rcd:rcd@localhost:5432/rcd_corp"
export RCD_SQLSERVER_URL="mssql+pyodbc://sa:...@localhost:1433/rcd_corp?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes"
export RCD_MONGODB_URL="mongodb://rcd:rcd@localhost:27017/rcd_corp?authSource=admin"
export RCD_OTLP_ENDPOINT="http://localhost:4317"

rcd-data generate --profile demo --seed 42 --sink native
```

Or bring every store up first and let compose wire the URLs:

```bash
docker compose up -d postgres sqlserver sqlserver-init mongodb \
                     otel-collector prometheus loki tempo grafana
docker compose --profile run up generator
```

Output locations:

- **Postgres** → tables in the DB at `RCD_POSTGRES_URL`
- **SQL Server** → tables in the DB at `RCD_SQLSERVER_URL`
- **MongoDB** → one collection per table at `RCD_MONGODB_URL`
- **CSV** → `./output/csv/<table>.csv`
- **XLSX** → `./output/xlsx/<table>.xlsx`
- **Parquet** → `./output/parquet/<table>/data.parquet` (flat) or
  `./output/parquet/<table>/dt=YYYY-MM-DD/*.parquet` (partitioned)
- **OTel** → Loki / Tempo / Prometheus, via the collector

Generation is deterministic: the same `--seed` reproduces the same rows.

### Getting one zone at a time

`--only <domains>` still works and now composes cleanly with routing: a
domain's tables each go to their own destination, so there is no longer any
need to re-run a domain or ignore stray copies. For example, writing just the
social zone touches only MongoDB and the one XLSX spend sheet:

```bash
rcd-data generate --profile demo --seed 42 --sink native --only social_media
```

> `master_data` is generated in phase 1 of every run but is only *written*
> when `--only` is omitted. To write it on its own, pass
> `--only master_data` explicitly.

### Exporting everything in one format

Routing is about simulating a source landscape. When you instead want a
complete dataset in a single format — to hand someone a folder of Parquet, or
to load every table into one database — the explicit sink flags still write
**all 52 tables** to that one target:

```bash
rcd-data generate --profile demo --seed 42 --sink parquet   # all 52 tables
rcd-data generate --profile demo --seed 42 --sink all       # every sink, every table
```

For the `loadtest` profile, the chunked high-volume tables
(`machine_telemetry`, `app_logs`, `api_requests`) are routed to OTel under
`native`; under the file/DB export sinks they are forced to Parquet to avoid
OOM.

### Validate referential integrity

After generating, sanity-check FK relationships:

```bash
# Cross-store: reads each table from its routed home, so this verifies that
# e.g. ticket_messages in MongoDB still point at tickets in Postgres.
RCD_OUTPUT_FORMAT=native pytest rcd_data/tests/test_referential_integrity.py -v

# Assert each store holds exactly its routed tables, and nothing else.
RCD_SINK=native pytest rcd_data/tests/test_output_completeness.py -v

# Single-format output (export mode)
rcd-data validate --output ./output --format parquet
```

### Profiles

| Profile | Rows | Date range | Notes |
|---|---|---|---|
| `demo` | ~200k | 30 days | fast iteration, good for building bronze/silver pipelines |
| `standard` | ~15M | 90 days | closer to production analytics scale |
| `loadtest` | ~200M+ | 730 days | stresses chunked/partitioned tables (`machine_telemetry`, `app_logs`, `api_requests`); use `generate_chunked` |

---

## 4. Open items for when you're ready to build

- Compute/orchestration engine (deferred — DuckDB / dbt / Spark are all
  viable given the demo→loadtest volume spread).
- Incremental vs. full-refresh strategy per source (Postgres and SQL Server
  lend themselves to CDC/incremental; CSV/XLSX/Parquet drops are more
  naturally full-batch per ingestion window; MongoDB can be tailed via change
  streams; the OTel zone is inherently streaming).
- Whether bronze re-materializes everything as Parquet/Delta regardless of
  source format, or keeps native format with a catalog layer (Iceberg/Delta/
  Hive-style) on top.
- How the observability zone reaches bronze: query Loki/Tempo/Prometheus, or
  add a second exporter to the collector that writes OTLP straight to object
  storage. The latter keeps one ingestion path for all three signals.

### Note on loadtest-only tables

`app_logs`, `api_requests`, and `machine_telemetry` are produced by each
generator's `generate_chunked()` override, which `main.py` only invokes when
`profile == "loadtest"`. Under `demo`/`standard`, `observability` yields just
`errors`/`deployments`/`security_events`, and `manufacturing` yields just
`production_runs`/`quality_checks`/`maintenance_events`. Keep this in mind
when sizing bronze ingestion for anything but the `loadtest` profile.
