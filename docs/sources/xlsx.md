# XLSX — finance and agency workbooks

Two tables that exist as spreadsheets because that is genuinely where this
kind of data lives: the annual budget that Finance maintains by hand, and the
monthly spend sheet the media agency sends over.

The smallest zone in the project — 2 tables — but the one that behaves least
like a database, which makes it useful for testing ingestion that has to cope
with Excel.

## Where it lands

```
output/xlsx/
├── budgets.xlsx
└── social_ad_spend.xlsx
```

Path from `output.xlsx_path` in
[rcd_data/config.yaml](../../rcd_data/config.yaml), default `./output/xlsx`.

One file per table, one sheet per file, named after the table (truncated to
Excel's 31-character sheet-name limit — neither name here is close).

## How it is written

[`XLSXSink`](../../rcd_data/sinks/xlsx_sink.py) via
`DataFrame.to_excel(index=False)`, which uses `openpyxl`.

* `generate` → overwrites the workbook.
* `stream` → **reads the existing sheet, concatenates, and rewrites the whole
  file.**

That append strategy is worth dwelling on, because it is the most expensive
write path in the project:

```python
if append and out_path.exists():
    existing = pd.read_excel(out_path)
    df = pd.concat([existing, df], ignore_index=True)
df.to_excel(out_path, index=False)
```

Every tick re-reads and re-serialises the entire workbook, so cost grows
**quadratically** with tick count. At 180 rows per tick that is harmless for
days; on a long-running `standard` stream it becomes the slowest sink by a
wide margin. If a stream feels like it is gradually slowing down, this is why.

### The Excel row ceiling

A worksheet holds 1,048,576 rows including the header, so the sink caps data
at **1,048,575 rows**. Past that it logs

```
xlsx_row_limit_exceeded  table=... rows=... truncated_to=1048575
```

and writes the **first** 1,048,575 rows, silently dropping the rest. It warns
rather than failing, by design — but it means an XLSX table can be
*incomplete* in a way no other sink is. The sink's own docstring recommends
the `demo` profile for this reason. Neither table gets close at `demo`
(180 and 2,160 rows), but a long `standard` stream of `social_ad_spend` will
eventually hit it.

### Type round-tripping

Reading back through `pd.read_excel` does not preserve everything:

* Dates come back as `datetime64`, not `date` — the time component is
  `00:00:00`, but the dtype has changed.
* Integer columns containing any null become `float64`.
* Because `stream` reads the file back on every tick, these conversions
  **accumulate into the stored data** rather than only affecting your read.
  So a streamed workbook's dtypes differ from a freshly generated one's.

## Timing summary

| Table | `generate` rows (demo) | Formula | Per stream tick |
|---|---|---|---|
| `budgets` | 180 | `9 depts × years × 4 quarters × 5 categories` | 180 |
| `social_ad_spend` | 2,160 | `days × 6 platforms` | 360 |

---

## `budgets`

Quarterly planned-vs-actual by department and spend category — a finance
planning workbook, the kind of thing that gets owned in Excel forever.

Fully **deterministic in shape**: it is the complete cross product of
9 departments × years × 4 quarters × 5 categories, with no sampling. Every
combination appears exactly once per run.

Departments: Engineering, Product, Marketing, Sales, Customer Success,
Finance, HR, IT, Security. Categories: headcount, software, marketing, capex,
opex.

**Timing** — the only table here with no date column at all; the grain is
`(year, quarter)`. And the year set is computed as:

```python
years = list({profile.start.year, profile.end.year})
```

That is a **set of just the first and last year**, not the range between them.
So:

| Profile | Window | Years in `budgets` |
|---|---|---|
| `demo` | 2025-01-01 → 2025-12-26 | `{2025}` → 180 rows |
| `standard` | 2025-01-01 → 2025-12-26 | `{2025}` → 180 rows |
| `loadtest` | 2022-01-01 → 2025-12-31 | `{2022, 2025}` → 360 rows |

Note the `loadtest` gap: **2023 and 2024 are missing entirely** even though
the window spans them. If you need a continuous budget series across a
multi-year window, this table will not give you one.

**Variance** — `actual_amount = planned_amount × max(0.5, normal(1.0, 0.08))`,
so actuals cluster within ±8% of plan with a hard floor at 50% of plan.
Roughly half of all rows are over budget, which is realistic enough for
variance reporting.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `department` | text | one of 9; every department appears in every quarter |
| `year` | int | see the table above |
| `quarter` | int | 1–4 |
| `category` | text | headcount \| software \| marketing \| capex \| opex |
| `planned_amount` | float | 50,000–2,000,000 uniform |
| `actual_amount` | float | `planned × max(0.5, normal(1.0, 0.08))` |
| `currency` | text | always `BRL` |

## `social_ad_spend`

Daily paid-social spend per platform — the agency's monthly sheet, flattened
to one row per day per platform.

Also deterministic in shape: **every calendar day in the window × all six
platforms**, no gaps and no sampling. 360 days → 2,160 rows.

**Timing** — exactly one row per `(date, platform)`. Includes weekends, when
paid campaigns genuinely do run, so this is a clean daily series with no
missing dates — the best table in the project for simple daily time-series
work.

**The funnel is internally consistent**, which is unusual for this generator:

```
impressions = spend × uniform(200, 1000)        # i.e. a CPM of 1.00–5.00 BRL
clicks      = impressions × uniform(0.01, 0.05) # CTR 1–5%
conversions = clicks × uniform(0.005, 0.03)     # CVR 0.5–3%
```

Each stage derives from the one above, so `conversions ≤ clicks ≤
impressions` always holds and computed CPC, CPM, CTR and CPA are all sane.
Compare `influencer_posts` in MongoDB, where `attributed_revenue` is an
independent draw — here the chain is real.

Note there is **no revenue column**, so you can compute cost per acquisition
but not ROAS from this table alone.

| Column | Type | Notes |
|---|---|---|
| `date` | date | every calendar day in the window |
| `platform` | text | instagram, tiktok, youtube, x, linkedin, facebook — all six every day |
| `campaign_id` | uuid text | → `campaigns.id` (Postgres), sampled per row |
| `ad_set_id` | text | `ADSET-NNNN`; **not stable** — redrawn per row, so it is not a usable grouping key |
| `spend` | float | 100.00–10,000.00 |
| `impressions` | int | `spend × 200–1000` |
| `clicks` | int | `impressions × 1–5%` |
| `conversions` | int | `clicks × 0.5–3%` |
| `currency` | text | always `BRL` |

There is **no `id` column** — the natural key is `(date, platform)`.

---

## Querying it

```python
import pandas as pd

budgets = pd.read_excel("output/xlsx/budgets.xlsx")
spend   = pd.read_excel("output/xlsx/social_ad_spend.xlsx")

# Budget variance by department
budgets.assign(var_pct=100 * (budgets.actual_amount / budgets.planned_amount - 1)) \
       .groupby("department")["var_pct"].mean().sort_values()

# Over-budget quarters
budgets[budgets.actual_amount > budgets.planned_amount] \
       .groupby(["year", "quarter"]).size()

# Paid-social efficiency — the derived funnel makes these meaningful
eff = spend.groupby("platform").agg(
    spend=("spend", "sum"),
    impressions=("impressions", "sum"),
    clicks=("clicks", "sum"),
    conversions=("conversions", "sum"),
)
eff["cpm"] = 1000 * eff.spend / eff.impressions
eff["ctr"] = eff.clicks / eff.impressions
eff["cpa"] = eff.spend / eff.conversions
eff.sort_values("cpa")

# Clean daily series, no gaps
spend.groupby("date")["spend"].sum().rolling(7).mean().plot()
```

For a quick look without Python:

```bash
# Requires `xlsx2csv` or similar; Excel files aren't greppable
xlsx2csv output/xlsx/social_ad_spend.xlsx | head -5
```
