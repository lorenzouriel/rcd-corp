# CSV — vendor and SaaS flat-file drops

Three tables that, in a real company, genuinely arrive as a file: a daily
rate feed from a market-data provider, and two scheduled exports out of SaaS
systems that nobody has an API integration for yet.

This is the "someone emails us a CSV every morning" zone — the thing a bronze
ingestion layer has to cope with.

## Where it lands

```
output/csv/
├── fx_rates.csv
├── recruitment_pipeline.csv
└── training_records.csv
```

Path from `output.csv_path` in
[rcd_data/config.yaml](../../rcd_data/config.yaml), default `./output/csv`.

## How it is written

[`CSVSink`](../../rcd_data/sinks/csv_sink.py) via
`DataFrame.to_csv(index=False)`.

* `generate` → overwrites the file, header included.
* `stream` → `mode="a", header=False`, appending to the **same file**.

Unlike Parquet, there is one file per table and it grows in place. So:

* **A CSV table is truncated by a re-run of `generate`** — unlike the Parquet
  directories, which keep their `stream_*` files. Here replace means replace.
* **Streamed rows have no provenance.** Appended rows are indistinguishable
  from backfilled ones; there is no tick marker or ingestion timestamp.
* The file is only well-formed if every tick's DataFrame has the **same
  columns in the same order**. The generators are deterministic, so this
  holds — but a schema change mid-stream would silently corrupt the file
  rather than raising.

Default dialect throughout: comma-separated, `"` quoting as needed, `\n`
newlines, UTF-8, no index column. Dates and timestamps are ISO-8601 strings;
nulls are written as empty fields, so `pandas.read_csv` infers them as `NaN`.

## Timing summary

| Table | `generate` rows (demo) | Formula | Per stream tick |
|---|---|---|---|
| `fx_rates` | 5,760 | `days × 16 currency pairs` | — (master data) |
| `training_records` | 200 | `min(n_employees, 1000)` | 200 |
| `recruitment_pipeline` | 50 | `max(50, scale×50)` | 50 |

`fx_rates` belongs to the `master_data` domain, which is not a fact domain —
so it is written once by `generate` and never appended to. The other two are
HR domain tables and do stream.

---

## `fx_rates`

Daily exchange rates for every ordered pair of the four currencies — BRL,
MXN, EUR, USD — including the identity pairs (`BRL→BRL = 1.0`). That is
4 × 4 = **16 rows per day**, which is where 5,760 comes from for a 360-day
profile.

**Timing** — exactly one row per pair per **calendar day** in the window, with
no gaps. Note this includes weekends and holidays, when a real FX provider
would send nothing — so don't use it to test gap handling.

**The random walk** is the one piece of genuine time-series modelling in the
whole generator. Each non-identity pair starts from a hard-coded base rate and
evolves as a **log-normal random walk** with 0.5% daily volatility:

```python
base       = BASE_RATES_TO_USD[from] / BASE_RATES_TO_USD[to]
shocks     = rng.normal(0.0, 0.005, size=n_days)
log_rates  = log(base) + cumsum(shocks)
rates      = exp(log_rates)
```

Base rates to USD: `BRL 0.20`, `MXN 0.058`, `EUR 1.08`, `USD 1.00`.

Because the shocks are cumulative, the series genuinely trends and drifts
rather than oscillating around the base — over 360 days a pair can wander well
away from its starting point. This is the right table for testing
window functions, `LAG`, rolling averages and as-of joins.

**Caveat** — each pair is walked *independently*, so the rates are **not
internally consistent**: `BRL→EUR` will not equal `BRL→USD × USD→EUR`, and
`BRL→USD` is not exactly `1 / (USD→BRL)`. No triangular-arbitrage-free
constraint is imposed. Pick one direction per pair and stick to it.

| Column | Type | Notes |
|---|---|---|
| `date` | date | one row per pair per calendar day |
| `from_currency` | text | `BRL` \| `MXN` \| `EUR` \| `USD` |
| `to_currency` | text | same four |
| `rate` | float | 6 dp; `1.0` exactly when the currencies match |

There is **no `id` column** — the natural key is
`(date, from_currency, to_currency)`. The only table in the project without a
surrogate key.

## `training_records`

An LMS export: course enrolments and completions. Employees are sampled
**with replacement**, so one employee can hold several records and others
none.

**Timing** — `started_at` is a uniform date in the window minus 14 days.
`completed_at` is 1–30 days later but **only for 85% of rows**; the other 15%
are in-progress courses with `completed_at`, `score` and a false `passed`.

Note `completed_at` is not clamped to the window end, so a course started in
the last fortnight can complete past it.

**Derived fields** — `score` is only populated when the course completed
(60–100 uniform), and `passed` is exactly `score >= 70`. Since scores are
uniform over 60–100, that yields roughly 75% passes among completions.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `employee_id` | uuid text | → `employees.id` (Postgres); may repeat |
| `course_name` | text | `Course NN: <topic>` — topic from Python, SQL, Cloud, Data Engineering, Leadership, Security. The number and topic are drawn independently, so the same `Course 07` appears with different topics |
| `provider` | text | `Internal` 25% \| `Coursera`/`Udemy` 20% \| `LinkedIn Learning` 15% \| `AWS Training` 8% \| `Google Cloud` 7% \| `Databricks Academy` 5% |
| `started_at` | date | uniform in window − 14 d |
| `completed_at` | date \| null | 85% populated; `started_at` + 1–30 d |
| `score` | float \| null | 60.0–100.0, 1 dp; null when incomplete |
| `passed` | bool | exactly `score >= 70`; false when incomplete |
| `credits` | int | 1–9 |

## `recruitment_pipeline`

An ATS export. Status comes from the `RecruitmentFunnel` state machine run to
a terminal state.

**Timing** — `applied_at` is a uniform **timestamp** (any hour) between the
window start and 30 days before its end. `hired_at` is set only for `hired`
candidates, 14–90 days after applying — a realistic time-to-hire — and is
**not clamped**, so hires can land past the window end.

**Scale quirk** — this is the one table sized from the employee count rather
than the order count: `scale = max(1, len(employee_ids) // 1000)`. With 200
employees (`demo`) or 4,200 (`standard`/`loadtest`) that gives scale 1 or 4,
so this table stays small at every profile — 50 rows for `demo`, 200 for the
larger ones.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `position` | text | one of 11 real role titles, uniform |
| `department` | text | one of 11 departments, uniform — drawn independently of `position`, so a "Software Engineer" can sit in HR |
| `candidate_name` | text | `Candidate NNNN` — sequential placeholder, not a Faker name |
| `candidate_email` | text | `candidateN@email.com` by row index |
| `status` | text | terminal state of `RecruitmentFunnel` |
| `applied_at` | timestamp | uniform, any hour, window − 30 d |
| `hired_at` | timestamp \| null | hired only; `applied_at` + 14–90 d, unclamped |
| `recruiter_id` | uuid text | → `employees.id` (Postgres) |
| `source` | text | `linkedin` 35% \| `referral` 25% \| `job_board` 20% \| `direct`/`agency` 10% |

---

## Querying it

Straightforward, which is the point — these are meant to be the easy files.

```bash
head -3 output/csv/fx_rates.csv
wc -l output/csv/*.csv
```

```python
import pandas as pd

fx = pd.read_csv("output/csv/fx_rates.csv", parse_dates=["date"])

# The random walk, one pair
brl_usd = fx[(fx.from_currency == "BRL") & (fx.to_currency == "USD")]
brl_usd.set_index("date")["rate"].plot()

# 30-day rolling volatility — this table rewards window functions
brl_usd = brl_usd.sort_values("date")
brl_usd["ret"] = brl_usd["rate"].pct_change()
brl_usd["vol_30d"] = brl_usd["ret"].rolling(30).std()

# Time to hire
rp = pd.read_csv("output/csv/recruitment_pipeline.csv",
                 parse_dates=["applied_at", "hired_at"])
(rp["hired_at"] - rp["applied_at"]).dt.days.describe()
```

With DuckDB:

```sql
-- As-of FX conversion, the realistic use for this table
SELECT o.id, o.total, o.currency, f.rate, o.total * f.rate AS total_usd
FROM read_csv_auto('output/csv/fx_rates.csv') f
JOIN orders o ON o.date = f.date AND o.currency = f.from_currency
WHERE f.to_currency = 'USD';
```
