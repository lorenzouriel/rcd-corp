# Source systems

RCD Corp's generator models a **heterogeneous source landscape**, not one
database. Under the default `--sink native` every table is written exactly
once, to the store that suits its nature. These documents describe what each
store holds, when the rows appear, and the schema of every table.

| Source | Tables | Doc | Role in the fiction |
|---|---|---|---|
| PostgreSQL | 25 | [postgres.md](postgres.md) | Primary relational dataset, API-backed |
| SQL Server | 25 | [sqlserver.md](sqlserver.md) | Same schema, its own independent dataset |
| MongoDB | 13 | [mongodb.md](mongodb.md) | Content, conversations & engagement |
| Parquet | 6 | [parquet.md](parquet.md) | High-volume append-only flat event streams |
| CSV | 3 | [csv.md](csv.md) | Vendor and SaaS flat-file drops |
| XLSX | 2 | [xlsx.md](xlsx.md) | Finance and agency workbooks |
| OTel | 6 | [otel.md](otel.md) | Logs, spans and metrics over OTLP |

55 tables in total: 52 produced by every profile, plus 3 that only the
`loadtest` profile emits. The map itself lives in
[rcd_data/routing.py](../../rcd_data/routing.py) and is the single source of
truth — these docs are written against it, and `validate_routes()` fails the
build if a generator grows a table nobody routed.

---

## The two timing modes

Every table gets rows from one or both of two commands.

### `generate` — a historical backfill

```bash
rcd-data generate --profile demo --seed 42 --sink native
```

One shot. It synthesises a complete company history across
`date_range_days`, ending at `start_date + date_range_days - 1`:

| Profile | Window | Orders | Customers | Employees |
|---|---|---|---|---|
| `demo` | 2025-01-01 → 2025-12-26 (360 d) | 10,000 | 1,000 | 200 |
| `standard` | 2025-01-01 → 2025-12-26 (360 d) | 1,000,000 | 50,000 | 4,200 |
| `loadtest` | 2022-01-01 → 2025-12-31 (1,461 d) | 20,000,000 | 500,000 | 4,200 |

Event timestamps are spread across that whole window, so a fresh `generate`
produces data that looks months or years old. **Nothing is anchored to "now".**

Most tables size themselves from a `scale` factor derived from the order
count:

```
scale = n_orders // 10_000        #  demo → 1,  standard → 100,  loadtest → 2000
```

Each table's row count is given as a formula in its own section.

### `stream` — continuous appends

```bash
rcd-data stream --profile demo --sink native --rows-per-tick 25 --interval 300
```

Runs forever, waking every `--interval` seconds. Each tick:

1. Builds a 60-day window ending **today** (`generate_batch`).
2. Re-runs the nine *fact* domains against the master cache loaded from the
   existing output.
3. Calls `append_all()`, so every sink appends instead of replacing.

Two consequences worth knowing up front:

**Master data never changes while streaming.** `master_data` is not in
`FACT_DOMAINS`, so `customers`, `products`, `employees`, `suppliers`,
`stores`, `warehouses` and `fx_rates` are written by `generate` only. Streamed
facts draw their foreign keys from that fixed pool.

**`--rows-per-tick` does not control most tables.** It becomes the narrow
profile's `n_orders`, so with the default 25 the derived `scale` is 0 and
nearly every generator falls back to its `max(...)` floor. A 25-row tick
therefore appends ~500 invoices, ~1,000 transactions and ~2,000 email events.
Each table's section gives its real per-tick figure. If you want proportional
volume, raise `--rows-per-tick` into the thousands.

---

## Write semantics per source

`generate` writes with `append=False`, `stream` with `append=True`. What that
means depends on the sink:

| Source | `append=False` (generate) | `append=True` (stream) |
|---|---|---|
| PostgreSQL | `DROP` + recreate the table, then add foreign keys | `INSERT`, parents first |
| SQL Server | `DROP` + recreate the table, then add foreign keys | `INSERT`, parents first |
| MongoDB | drop the collection, then insert | insert |
| CSV | overwrite `<table>.csv` | append rows, no header |
| XLSX | overwrite `<table>.xlsx` | read the sheet, concat, rewrite |
| Parquet | overwrite `<table>/data.parquet` | write a new `<table>/stream_<ms>.parquet` |
| OTel | export (append-only — nothing to delete) | export, identically |

### Gotcha: re-running `generate` does not reset the Parquet directories

The databases are truncated by a replace, but Parquet only overwrites
`data.parquet` — any `stream_*.parquet` files from a previous session survive
and keep being counted. That's why file-backed tables can show more rows than
the formulas predict while the databases match exactly. Clear the directory
by hand for a true reset:

```bash
rm -rf output/parquet/*/stream_*.parquet
```

### No Parquet table is date-partitioned under routing

`SinkDispatcher._partition_col()` only returns a partition column for the
three `HIGH_VOLUME_TABLES` (`machine_telemetry`, `app_logs`, `api_requests`) —
and all three route to OTel, not Parquet. So every Parquet table here is flat
files in `output/parquet/<table>/`, never `date=.../`.

---

## Determinism and realism

**Seeding.** `--seed` seeds `random`, `numpy` and `Faker`, so a given
profile+seed pair reproduces byte-identical data. Each streaming tick uses
`seed + tick`, so ticks differ from each other but a restarted stream repeats
the same sequence.

**Identifiers.** Primary keys are UUID4 strings (`new_uuid()`), except
`products.sku` (`generate_sku()`), machine IDs (`MCH-<FAC>-NNN`) and the
account/reference strings called out per table. Brazilian documents
(`cpf_or_cnpj`) are structurally valid but synthetic.

**Time-of-day shaping** comes from
[rcd_data/utils/time_utils.py](../../rcd_data/utils/time_utils.py):

| Helper | Effect |
|---|---|
| `timestamp_in_business_hours` | 09:00–18:00 local; used by orders and cart events |
| `timestamp_social_peak` | 19:00–22:00 BRT; 60% of social posts |
| `random_datetime` | uniform across the window, any hour |
| `black_friday_multiplier` | 10× on Black Friday and Cyber Monday, 3× in BF week, 2× in December |
| `payday_multiplier` | 2× on the 5th and 20th (Brazilian payday) |

The multipliers are computed per order date but currently **not applied as
acceptance sampling** — `_build_orders` leaves the resampling branch empty, so
order dates are uniform. The seasonality helpers are exercised by tests and
available to callers; treat the shape as flat until that branch is filled in.

**Crisis days.** `crisis_freq_per_month` injects reputational crises
(~12 for `demo`). On those dates: 5× tickets, 3× negative social sentiment,
sentiment flipped to 55% negative, and review ratings skewed to 1–2 stars.
`stream` passes `crisis_days=[]`, so crises exist only in the backfill.

**Timezones.** Generators emit naive `datetime`s and the containers run
`TZ=UTC`, so naive times are UTC. The OTel sink states and relies on this
convention explicitly — see [otel.md](otel.md#timestamps).

---

## Referential integrity

Both databases declare primary and foreign keys, defined in
[rcd_data/schema.py](../../rcd_data/schema.py), and enforce them. Each
database's dataset is self-contained.

MongoDB, the files and the telemetry reference the **Postgres** dataset's keys,
where nothing but the tests can enforce them:

```
Postgres customers.id  ←  MongoDB social_comments.customer_id
Postgres tickets.id    ←  MongoDB ticket_messages.ticket_id
Postgres campaigns.id  ←  Parquet email_events.campaign_id
Postgres employees.id  ←  MongoDB engagement_surveys.employee_id
```

48 such checks run in
[test_referential_integrity.py](../../rcd_data/tests/test_referential_integrity.py):

```bash
RCD_OUTPUT_FORMAT=native python -m pytest rcd_data/tests/test_referential_integrity.py -v
RCD_OUTPUT_FORMAT=sqlserver python -m pytest rcd_data/tests/test_referential_integrity.py -v
```
