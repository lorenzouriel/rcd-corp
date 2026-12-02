# PostgreSQL — "RCD Commerce Platform"

The OLTP system of record. These 16 tables are the FK-dense core of the
business: the customer and product catalogue, the order funnel, and the
commercial objects that hang off them.

**This set is exactly the 16 `__tablename__`s declared in
[rcd_data/api/models.py](../../rcd_data/api/models.py).** That is deliberate,
and guarded by `test_postgres_route_matches_the_api_contract` — the REST and
GraphQL API reads straight from this database, so routing a 17th table here
(or moving one away) breaks the API contract and fails the test.

## Connection

```bash
export RCD_POSTGRES_URL="postgresql+psycopg2://rcd:rcd@localhost:55432/rcd_corp"
```

Default if unset: `postgresql+psycopg2://rcd:rcd@localhost:5432/rcd_corp`.
The lab's `.env` shifts the published port to `55432`; inside the compose
network the host is `postgres:5432`.

## How it is written

[`PostgresSink`](../../rcd_data/sinks/postgres_sink.py) uses
`DataFrame.to_sql(method="multi", chunksize=10_000)`.

* `generate` → `if_exists="replace"`: each table is **dropped and recreated**,
  so a re-run resets this database completely.
* `stream` → `if_exists="append"`: plain inserts.

No indexes, primary keys or foreign keys are created — `to_sql` doesn't emit
them. Column types are whatever SQLAlchemy infers from the pandas dtype
(`text`, `bigint`, `double precision`, `boolean`, `timestamp without time
zone`, `date`). Add your own DDL afterwards if you need constraints.

## Timing summary

| Table | `generate` rows (demo) | Formula | Per stream tick |
|---|---|---|---|
| `customers` | 1,000 | `n_customers` | — (master data) |
| `products` | 209 | `9 + min(n_products-9, 200)` | — (master data) |
| `employees` | 200 | `n_employees` | — (master data) |
| `suppliers` | 20 | `n_suppliers` | — (master data) |
| `stores` | 20 | `n_stores` | — (master data) |
| `warehouses` | 5 | `n_warehouses` | — (master data) |
| `orders` | 10,000 | `n_orders` | `--rows-per-tick` (25) |
| `order_items` | ~30,000 | 1–5 per order | ~75 |
| `payments` | ~7,100 | one per paid-state order | ~18 |
| `invoices` | 500 | `max(500, scale×500)` | 500 |
| `campaigns` | 20 | `max(20, scale×10)` | 20 |
| `leads` | 500 | `max(500, scale×300)` | 500 |
| `tickets` | ~980 | `max(500, scale×300)` + crisis | 500 |
| `shipments` | 500 | `max(500, scale×500)` | 500 |
| `purchase_orders` | 100 | `max(100, scale×100)` | 100 |
| `returns` | 100 | `max(100, scale×100)` | 100 |

The six master-data tables are written by `generate` only — `master_data` is
not a fact domain, so streaming never touches them. Every streamed fact draws
its foreign keys from that frozen pool.

---

# Master data

## `customers`

Retail and business customers across four countries, localised by Faker per
country. B2B rows get a company name and a CNPJ; B2C rows get a person name
and a CPF.

**Timing** — `signup_date` is uniform over **2015-01-01 → `profile.start`**,
so every customer predates the transaction history.

**Distributions** — country BR 60% / MX 20% / PT 12% / US 8%; segment B2C 75%
/ B2B 20% / VIP 5%; `ltv_tier` derived from a Pareto LTV draw (scale 500).

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `name` | text | Faker company (B2B) or person (B2C), locale by country |
| `email` | text | Faker |
| `phone` | text | Faker, locale-formatted |
| `cpf_or_cnpj` | text | structurally valid synthetic BR tax ID |
| `segment` | text | `B2C` \| `B2B` \| `VIP` |
| `country` | text | `BR` \| `MX` \| `PT` \| `US` |
| `state` | text | Faker; empty string where the locale has no states |
| `city` | text | Faker |
| `signup_date` | date | 2015-01-01 → profile start |
| `ltv_tier` | text | from the Pareto LTV draw |
| `preferred_channel` | text | `web` \| `mobile_app` \| `in_store` \| `marketplace` \| `phone` |
| `loyalty_points` | int | 0–49,999 |

## `products`

Nine hand-written own-brand products (NovaHome, PulseAudio, GuardianIQ) plus
up to 200 third-party SKUs cycling through 12 real brand/category pairs
(Samsung, LG, Sony, Philips, Electrolux, Dell).

**Timing** — `launch_date` is 2020-01-01 + up to 4 years for own-brand,
2018-01-01 + up to 6 years for third-party. Independent of the profile window.

**Note** — the third-party count is capped at 200, so `products` is 209 rows
for every profile whose `n_products` is 250.

| Column | Type | Notes |
|---|---|---|
| `sku` | text | PK, `generate_sku(brand[:3], idx)` |
| `name` | text | own-brand: real product name; third-party: `<brand> <subcategory> NNN` |
| `category` | text | Smart Home, Audio, Security, Electronics, Appliances, Computing |
| `subcategory` | text | e.g. Plugs, Earbuds, Cameras, TVs |
| `brand` | text | 3 own + 6 third-party brands |
| `cost` | float | own-brand: 45% of price; third-party: 40–65% of price |
| `price` | float | own-brand: fixed BRL; third-party: 150–8,000 |
| `currency` | text | always `BRL` |
| `margin` | float | `(price - cost) / price`, 4 dp |
| `supplier_id` | text | → `suppliers.id` |
| `weight_kg` | float | 0.1–5.0 own-brand, 0.1–30.0 third-party |
| `launch_date` | date | see Timing |
| `is_active` | bool | own-brand always true; third-party 95% true |

## `employees`

**Timing** — `hire_date` uniform over **2008-01-01 → `profile.start`**
(2008 is RCD Corp's founding year).

**Distributions** — 12 levels (IC1–IC7, M1–M5) each with its own
normal-clipped salary band, from IC1 (µ 40k, 30–55k) to M5 (µ 280k, 200–400k).
Employment type 80% full-time / 10% part-time / 10% contractor.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `name` | text | Faker, locale by country |
| `email` | text | Faker |
| `department` | text | one of 13 departments |
| `role` | text | `<dept> Specialist` for IC levels, `<dept> Manager` for M |
| `manager_id` | uuid text \| null | → `employees.id`; null for the first 5 rows |
| `hire_date` | date | 2008-01-01 → profile start |
| `salary` | float | normal-clipped per level |
| `location` | text | a city drawn from `stores` |
| `employment_type` | text | `full_time` \| `part_time` \| `contractor` |
| `level` | text | `IC1`–`IC7` \| `M1`–`M5` |
| `country` | text | `BR` \| `MX` \| `PT` \| `US` |

## `suppliers`

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `name` | text | Faker company |
| `country` | text | BR 60% / MX 20% / PT 12% / US 8% |
| `rating` | float | 1.0–5.0, 1 dp |
| `lead_time_days` | int | 3–59 |
| `payment_terms` | text | `net_30` \| `net_60` \| `net_90` \| `prepaid` |
| `category` | text | electronics, appliances, packaging, logistics, components, raw_materials |

## `stores`

The first five rows are named flagships (RCD Paulista, Ipanema, Reforma,
Chiado, Brickell) with `opening_date` stepping one year from 2008; the rest
are generated with `opening_date` in 2008–2023.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `name` | text | flagship name, or `RCD <city>` |
| `region` | text | state code; empty where the locale has no states |
| `country` | text | |
| `city` | text | |
| `type` | text | `standard` 50% \| `outlet` 25% \| `online` 10% \| `warehouse` 8% \| `pop_up` 5% \| `flagship` 2% |
| `opening_date` | date | see above |
| `size_sqm` | int | 1,500–5,000 flagship; 200–4,000 otherwise |
| `manager_employee_id` | null | **always null** — never backfilled |

## `warehouses`

Five fixed cities cycled: São Paulo, Manaus, Monterrey, Lisbon, Miami.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `name` | text | `RCD WH <city> NN` |
| `location` | text | city |
| `country` | text | |
| `capacity_m3` | int | 1,000–49,999 |
| `manager_id` | null | **always null** — never backfilled |
| `type` | text | `regional` 50% \| `dark_store` 30% \| `central` 20% |

---

# The order funnel

## `orders`

The reference fact table. Status comes from the `OrderLifecycle` state
machine run to a terminal state, with `crisis_mode=True` on crisis dates
(which raises cancellation and return rates).

**Timing** — `date` is uniform across the profile window; `created_at` is that
date shaped into **09:00–18:00** business hours. The Black Friday and payday
multipliers are computed per date but not currently applied (see
[README — Determinism and realism](README.md#determinism-and-realism)), so
the daily distribution is flat.

**Money** — `subtotal` is normal-clipped (µ 350, σ 250, 29–15,000);
`shipping` is 0 for POS channel else 0–50; `tax` is a flat 12% of subtotal;
`total` is their sum. `currency` follows the *store's* country, not the
customer's.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `customer_id` | uuid text | → `customers.id` |
| `store_id` | uuid text | → `stores.id` |
| `channel` | text | `web` 35% \| `mobile_app` 30% \| `pos` 20% \| `marketplace` 10% \| `call_center` 5% |
| `marketplace` | text \| null | MercadoLivre / Amazon / Shopee; non-null only when channel is `marketplace` |
| `status` | text | terminal state of `OrderLifecycle` |
| `subtotal` | float | normal-clipped 29–15,000 |
| `shipping` | float | 0 for `pos`, else 0–50 |
| `tax` | float | 12% of subtotal |
| `total` | float | subtotal + shipping + tax |
| `currency` | text | from store country: BRL / MXN / EUR / USD |
| `promo_code` | text \| null | 15% of orders; RCD10, BF2024, SUMMER15, FIDELIDADE20 |
| `created_at` | timestamp | business hours on `date` |
| `date` | date | partition-friendly date key |

## `order_items`

1–5 lines per order, each a product sampled with replacement — so the same
SKU can repeat within one order.

**Timing** — no timestamp of its own; inherits the parent order's time.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `order_id` | uuid text | → `orders.id` |
| `product_id` | text | → `products.sku` (note: holds a SKU, not a UUID) |
| `quantity` | int | 1–3 |
| `unit_price` | float | the product's catalogue price |
| `discount_pct` | float | 0 (3/7 of the time), else 5/10/15/20 |
| `line_total` | float | `unit_price × quantity × (1 - discount)` |

## `payments`

One payment per order whose status reached a paid state (`paid`, `picked`,
`shipped`, `delivered`, `returned`, `refunded`) — roughly 71% of orders.
Unpaid and cancelled orders have no payment row.

**Timing** — `authorized_at` is 1–120 seconds after the order's `created_at`.

**Note** — `status` is hard-coded `"approved"`; there are no failed payments
in this table (declines live in `rcd_card_transactions` instead).

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `order_id` | uuid text | → `orders.id` |
| `method` | text | `credit_card` 35% \| `pix` 25% \| `debit_card` 15% \| `boleto` 10% \| `rcd_card` 7% \| `paypal` 5% \| `bnpl` 3% |
| `installments` | int | 1–12 for credit card, else 1 |
| `status` | text | always `approved` |
| `gateway` | text | Stripe 30% \| Cielo 25% \| PagSeguro 20% \| MercadoPago 15% \| PayPal 10% |
| `processing_fee` | float | 1.0–3.5% of order total |
| `authorized_at` | timestamp | order `created_at` + 1–120 s |
| `currency` | text | inherited from the order |

---

# Commercial objects

## `invoices`

**Timing** — `issued_at` is a uniform **date** (not a timestamp) in the
window; `due_at` is always exactly 30 days later, and may fall outside the
window.

**Note** — `order_id` is sampled with replacement from the cached order IDs,
so one order can carry several invoices and most orders carry none. Amounts
are drawn independently and **do not reconcile with `orders.total`** — this is
a separate ledger artefact, not a derived view.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `order_id` | uuid text | → `orders.id`, sampled with replacement |
| `customer_id` | uuid text | → `customers.id`, independent of the order's customer |
| `amount` | float | normal-clipped µ 800, 50–50,000 |
| `currency` | text | BRL / MXN / EUR / USD, drawn uniformly |
| `issued_at` | date | uniform in window |
| `due_at` | date | `issued_at` + 30 d |
| `status` | text | `paid` 75% \| `sent` 10% \| `overdue` 8% \| `draft` 5% \| `cancelled` 2% |
| `payment_method` | text | credit_card 40% \| pix 30% \| boleto 20% \| rcd_card 10% |

## `campaigns`

**Timing** — `start_date` is uniform in the window but at least 14 days
before its end; `end_date` is 7–60 days later, clamped to the window end.
`status` is `completed` when `end_date < profile.end`, else `active`.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK; cached for FK use by marketing, social and influencer tables |
| `name` | text | `Campaign NNN — <Type>` |
| `type` | text | `email` 30% \| `social_paid` 25% \| `search_sem` 15% \| `display`/`influencer` 10% \| `sms`/`push` 5% |
| `channel` | text | email, instagram, google, facebook, tiktok, youtube, linkedin |
| `start_date` | date | |
| `end_date` | date | start + 7–60 d, clamped |
| `budget` | float | 5,000–500,000 |
| `actual_spend` | float | 50–105% of budget |
| `currency` | text | always `BRL` |
| `target_segment` | text | B2C, B2B, VIP, all, new_customers, churned |
| `status` | text | `completed` \| `active` |
| `owner_employee_id` | null | **always null** — the column exists but is never populated |

## `leads`

Status comes from the `LeadPipeline` state machine.

**Timing** — `created_at` uniform in the window minus one day;
`updated_at` is 1–720 hours (up to 30 days) later.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `customer_id` | uuid text | → `customers.id` |
| `source` | text | organic_search 25% \| paid_search/social_media 20% \| email 15% \| referral 10% \| direct/event 5% |
| `campaign_id` | uuid text | → `campaigns.id` |
| `status` | text | terminal state of `LeadPipeline` |
| `score` | int | 0–100 |
| `created_at` | timestamp | |
| `updated_at` | timestamp | `created_at` + 1–720 h |
| `owner_employee_id` | uuid text | → `employees.id` |

## `tickets`

The crisis-sensitive table. On each of the ~12 crisis days (demo) an extra
batch of tickets is injected — `max(10, base_n / date_range_days) × 4` rows,
all dated to that day, with `sentiment` forced to `negative` and the lifecycle
run in `crisis_mode`. That's the 5× spike the config's `ticket_multiplier`
describes.

**Timing caveat** — the crisis rows are dated via the internal `all_dates`
list used for status and sentiment, but the emitted `created_at` column is
re-drawn uniformly across the whole window. So the **sentiment and status
spike is real while the `created_at` spike is not**; group by `sentiment` to
see the crisis, not by `created_at`.

`resolved_at` is set only for `closed` tickets (0–7 days after creation,
dropped if it would fall past the window end), and `csat_score` only for
closed tickets.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `customer_id` | uuid text | → `customers.id` |
| `channel` | text | email 35% \| chat 30% \| phone 20% \| social_media 10% \| app 5% |
| `category` | text | order_issue 20% \| delivery_problem 18% \| product_defect 15% \| billing 12% \| account_access/returns_refunds 10% \| technical_support 8% \| general_inquiry 7% |
| `subject` | text | `Issue with <category>` |
| `status` | text | terminal state of `TicketLifecycle` |
| `priority` | text | `medium` 45% \| `low` 30% \| `high` 20% \| `critical` 5% |
| `sentiment` | text | `negative` on crisis days, else positive 45% / neutral 35% / negative 20% |
| `created_at` | timestamp | uniform in window — see caveat |
| `resolved_at` | date \| null | closed tickets only |
| `csat_score` | float \| null | closed tickets only; 1–5 skewed to 4–5 |
| `agent_id` | uuid text | → `employees.id` |

## `shipments`

Status from the `ShipmentTracking` state machine.

**Timing** — `created_at` is a uniform **date**; `delivered_at` is set only
for `delivered` shipments, 1–10 days later, and dropped if that falls past the
window end.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `order_id` | uuid text | → `orders.id`, sampled with replacement |
| `warehouse_id` | uuid text | → `warehouses.id` |
| `carrier` | text | Correios 30% \| DHL 20% \| FedEx/UPS 15% \| Rappi/Loggi 10% |
| `tracking_number` | text | `generate_tracking_number()` |
| `status` | text | terminal state of `ShipmentTracking` |
| `weight_kg` | float | normal-clipped µ 2.0, 0.1–30.0 |
| `created_at` | date | |
| `delivered_at` | date \| null | delivered only |

## `purchase_orders`

Inbound procurement, the mirror of `shipments`.

**Timing** — `ordered_at` uniform date; `expected_at` is 3–45 days later;
`received_at` is set only for `received` POs, at `expected_at` −2 to +4 days
(so some arrive early).

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `supplier_id` | uuid text | → `suppliers.id` |
| `warehouse_id` | uuid text | → `warehouses.id` |
| `status` | text | `received` 45% \| `shipped` 20% \| `approved` 15% \| `submitted` 10% \| `draft`/`cancelled` 5% |
| `total_amount` | float | normal-clipped µ 50,000, 1,000–500,000 |
| `currency` | text | always `BRL` |
| `ordered_at` | date | |
| `expected_at` | date | `ordered_at` + 3–45 d |
| `received_at` | date \| null | received only |
| `notes` | null | **always null** |

## `returns`

**Timing** — `created_at` is a uniform timestamp in the window, **not
correlated with the referenced order's date** — a return can predate its
order. Treat the FK as a join key, not a causal chain.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid text | PK |
| `order_id` | uuid text | → `orders.id` |
| `customer_id` | uuid text | → `customers.id`, independent of the order's customer |
| `product_sku` | text | → `products.sku` |
| `reason` | text | defective 25% \| changed_mind 20% \| wrong_item/damaged_in_transit 15% \| not_as_described/late_delivery 10% \| duplicate_order 5% |
| `quantity` | int | 1–3 |
| `status` | text | `refunded` 50% \| `received` 20% \| `approved` 15% \| `requested` 10% \| `rejected` 5% |
| `created_at` | timestamp | |
| `refund_amount` | float | normal-clipped µ 200, 10–5,000; unrelated to the order total |
| `currency` | text | always `BRL` |

---

## Querying it

```bash
psql "$RCD_POSTGRES_URL" -c "\dt"      # expect exactly 16 tables
```

```sql
-- Order funnel by channel
SELECT channel, count(*), round(avg(total), 2) AS avg_ticket
FROM orders GROUP BY channel ORDER BY 2 DESC;

-- The crisis signal (visible in sentiment, not in created_at)
SELECT sentiment, count(*), round(avg(csat_score), 2)
FROM tickets GROUP BY sentiment;

-- Basket size
SELECT count(*) AS lines, sum(line_total) AS basket
FROM order_items GROUP BY order_id ORDER BY basket DESC LIMIT 10;
```

The same data is served read-only over REST and GraphQL:

```bash
rcd-data serve --port 58000
curl -H "X-API-Key: $RCD_API_KEY" localhost:58000/api/v1/orders?limit=5
```
