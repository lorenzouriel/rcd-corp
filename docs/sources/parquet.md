# Parquet — high-volume event streams

Flat, append-only, wide-but-shallow event tables. No updates, no foreign-key
integrity to maintain, millions of rows — exactly what columnar storage is
for. These are the "clickstream landing zone" of the lab.

Six tables, and between them the largest row counts outside `attendance` and
the OTel-routed telemetry.

## Where it lands

```
output/parquet/
├── ab_test_exposures/
│   ├── data.parquet              # written by `generate`
│   ├── stream_1764284417123.parquet
│   └── stream_1764284717456.parquet
├── campaign_events/
├── email_events/
├── inventory_snapshots/
├── shopping_cart_events/
└── web_sessions/
```

Path from `output.parquet_path` in
[rcd_data/config.yaml](../../rcd_data/config.yaml), default
`./output/parquet`.

## How it is written

[`ParquetSink`](../../rcd_data/sinks/parquet_sink.py) via
`pyarrow.parquet`, one directory per table.

* `generate` → overwrites `<table>/data.parquet`.
* `stream` → writes a **new** `<table>/stream_<epoch_ms>.parquet` per tick.

Read a table as a whole directory, not a single file:

```python
import pandas as pd
df = pd.read_parquet("output/parquet/web_sessions")   # picks up every file
```

### Not partitioned under routing

`ParquetSink` can write a Hive-partitioned dataset, but
`SinkDispatcher._partition_col()` only returns a partition column for the
three `HIGH_VOLUME_TABLES` (`machine_telemetry`, `app_logs`, `api_requests`)
— and all three route to OTel. So **no table here is ever written as
`date=.../`**; it is always flat files. Four of the six carry a usable
date/timestamp column if you want to repartition downstream yourself.

### Gotcha: `generate` does not clear the directory

A replace only overwrites `data.parquet`. Every `stream_*.parquet` from
previous sessions survives and keeps being read, so file-backed tables drift
above what the formulas predict while the databases — which are genuinely
truncated — match exactly. This is the single most common source of confusing
row counts in the project.

```bash
rm -rf output/parquet/*/stream_*.parquet    # true reset
```

It is also why the completeness and integrity suites can fail on a dirty
output directory while passing on a clean one.

## Timing summary

| Table | `generate` rows (demo) | Formula | Per stream tick |
|---|---|---|---|
| `web_sessions` | 25,000 | `int(n_orders × 2.5)` | 62 |
| `shopping_cart_events` | 25,000 | `min(int(n_orders × 3), sessions)` | 62 |
| `email_events` | 3,000 | `max(2000, scale×3000)` | 3,000 |
| `campaign_events` | 2,000 | `max(1000, scale×2000)` | 2,000 |
| `inventory_snapshots` | 13,000 | `weekly dates × warehouses × 50 SKUs` | 2,250 |
| `ab_test_exposures` | 500 | `max(500, scale×500)` | 500 |

Note `web_sessions` and `shopping_cart_events` are the only two tables in the
project that scale directly with `--rows-per-tick` (2.5× and ~2.5× of it), so
they are the ones to watch when tuning stream volume. The other four sit on
their `max(...)` floor and ignore it entirely — `email_events` alone appends
3,000 rows per tick regardless.

---

## `web_sessions`

Front-end sessions with acquisition attribution. The parent of
`shopping_cart_events`.

**Timing** — `date` only; there is **no timestamp column**. Sessions are
uniform across the window with no time-of-day shaping, so hourly analysis
isn't possible from this table (its child has the timestamps).

**Anonymity** — 30% of sessions have `customer_id = null`, modelling
pre-login traffic. `bounced` is derived, not drawn: it is exactly
`pages_viewed == 1`.

**Note** — the primary key column is `session_id`, not `id`. This is the only
table in the project that breaks that convention.

| Column | Type | Notes |
|---|---|---|
| `session_id` | uuid text | PK — **not** `id` |
| `customer_id` | uuid text \| null | → `customers.id` (Postgres); null for 30% |
| `device` | text | `desktop` 45% \| `mobile` 45% \| `tablet` 10% |
| `browser` | text | Chrome 60% \| Safari 20% \| Firefox 8% \| Edge 7% \| Samsung Internet 5% |
| `os` | text | Windows 35% \| Android 25% \| iOS 20% \| macOS 15% \| Linux 5% — drawn independently of `device`, so `iOS` + `desktop` occurs |
| `utm_source` | text | google 30% \| facebook 20% \| instagram/email 15% \| direct/organic 10% |
| `utm_medium` | text | cpc 25% \| social/email/organic 20% \| referral 15% — independent of `utm_source` |
| `utm_campaign` | text | `camp_01`–`camp_49`; **not** a `campaigns.id` |
| `landing_page` | text | `/page-1`–`/page-29` |
| `pages_viewed` | int | 1–24 |
| `duration_s` | int | normal-clipped µ 180, 10–3,600 |
| `bounced` | bool | exactly `pages_viewed == 1` |
| `date` | date | uniform in window |

## `shopping_cart_events`

The funnel events for those sessions. Sessions are sampled **with
replacement**, so one session can own many events and others none.

**Timing** — `timestamp` is shaped into **09:00–18:00 business hours** on the
parent session's `date`. This is the table to use for time-of-day funnel
analysis.

**Note** — events are drawn independently per row, so a session's events do
**not** form a valid funnel sequence: a `purchase` can precede its `view`, and
there is no ordering guarantee within a session. Treat each row as an
independent event, or reconstruct order by `timestamp`.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `session_id` | uuid text | → `web_sessions.session_id` |
| `customer_id` | uuid text \| null | inherited from the session, so also 30% null |
| `event_type` | text | `view` 45% \| `add_to_cart` 25% \| `checkout_start` 12% \| `remove_from_cart` 10% \| `purchase` 8% |
| `product_id` | text | → `products.sku` (Postgres) — holds a SKU despite the name |
| `timestamp` | timestamp | business hours on the session's date |

## `email_events`

Email delivery and engagement events.

**Timing** — `timestamp` is uniform across the window, any hour.

**Note** — `email` is a synthetic sequential address (`user0@example.com`,
`user1@…`) assigned by row index, **unrelated to `customer_id`** and not
matching `customers.email`. Events are independent draws, so there is no
`sent → delivered → opened` chain per recipient; the weights just produce a
plausible aggregate mix.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `campaign_id` | uuid text | → `campaigns.id` (Postgres) |
| `customer_id` | uuid text | → `customers.id` (Postgres) |
| `email` | text | `userN@example.com` by row index — not the customer's real address |
| `event_type` | text | `delivered` 50% \| `sent` 20% \| `opened` 20% \| `clicked` 6% \| `bounced` 3% \| `unsubscribed` 1% |
| `timestamp` | timestamp | uniform, any hour |

## `campaign_events`

Paid-media events — the ad-side counterpart to `email_events`.

**Timing** — `timestamp` uniform across the window, any hour.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `campaign_id` | uuid text | → `campaigns.id` (Postgres) |
| `customer_id` | uuid text | → `customers.id` (Postgres) |
| `event_type` | text | `impression` 60% \| `click` 25% \| `conversion` 8% \| `video_view` 5% \| `lead_form` 2% |
| `timestamp` | timestamp | uniform, any hour |

The narrowest table in the project — five columns. Good for testing columnar
compression ratios.

## `inventory_snapshots`

Weekly stock positions per SKU per warehouse. The only *snapshot* (as opposed
to event) table routed to Parquet.

**Timing** — **weekly, not daily**: every 7th date in the window
(`i % 7 == 0`), which is 52 snapshot dates for a 360-day profile. All
warehouses and SKUs share the same snapshot dates, so the series is a clean
regular grid.

**Sampling** — 50 SKUs per warehouse per date, drawn *without* replacement but
**re-drawn on every date**. So the SKU set changes week to week and a given
SKU's history has gaps — it is not a continuous per-SKU time series. Levels
are also redrawn independently each week rather than evolving, so there is no
depletion or replenishment trend to detect.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `product_sku` | text | → `products.sku` (Postgres) |
| `warehouse_id` | uuid text | → `warehouses.id` (Postgres) |
| `date` | date | every 7th day of the window |
| `quantity_on_hand` | int | 0–4,999, redrawn each snapshot |
| `quantity_reserved` | int | 0 to `min(on_hand, 200)` |
| `quantity_available` | int | exactly `on_hand - reserved` |
| `reorder_point` | int | 50–499, redrawn each snapshot |

`quantity_available` is the only derived column; the other three are
independent draws.

## `ab_test_exposures`

Experiment assignments across five named tests: `checkout_flow_v2`,
`homepage_hero`, `email_subject_test`, `pricing_page_cta`, `cart_banner`.

**Timing** — `exposed_at` is uniform across the window, any hour.

**Note** — `session_id` is a fresh UUID per row and does **not** join to
`web_sessions.session_id`. Variant assignment is uniform across the three arms
and redrawn per row, so the same customer can be exposed to different variants
of the same test. `converted` is a flat 12% for every variant — there is **no
lift planted in the data**, so A/B analysis on it will correctly find nothing.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `test_name` | text | one of the five, uniform |
| `variant` | text | `control` \| `variant_a` \| `variant_b`, uniform |
| `customer_id` | uuid text | → `customers.id` (Postgres); may repeat across variants |
| `session_id` | uuid text | fresh UUID — **does not join** to `web_sessions` |
| `exposed_at` | timestamp | uniform, any hour |
| `converted` | bool | 12% true, identical for all variants |

---

## Querying it

```python
import pandas as pd

# Whole directory, generate + every stream tick
sessions = pd.read_parquet("output/parquet/web_sessions")

# Acquisition mix
sessions.groupby("utm_source").agg(
    sessions=("session_id", "count"),
    bounce_rate=("bounced", "mean"),
    avg_pages=("pages_viewed", "mean"),
).sort_values("sessions", ascending=False)

# Funnel by hour of day — needs the child table
events = pd.read_parquet("output/parquet/shopping_cart_events")
events["hour"] = pd.to_datetime(events["timestamp"]).dt.hour
events.pivot_table(index="hour", columns="event_type", values="id", aggfunc="count")
```

With DuckDB, which handles the multi-file layout natively:

```sql
SELECT event_type, count(*)
FROM 'output/parquet/email_events/*.parquet'
GROUP BY event_type ORDER BY 2 DESC;

-- Stock cover, latest snapshot only
SELECT warehouse_id, sum(quantity_available) AS available
FROM 'output/parquet/inventory_snapshots/*.parquet'
WHERE date = (SELECT max(date) FROM 'output/parquet/inventory_snapshots/*.parquet')
GROUP BY warehouse_id;
```
