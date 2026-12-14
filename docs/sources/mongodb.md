# MongoDB — content, conversations & engagement

Everything free-text, nested, conversational or social. The rule applied when
routing: if a row's payload is a *message* rather than a *record*, it belongs
here.

Eleven of these come from the social-media domain, plus the two conversational
tables that hang off support (`ticket_messages`, `call_center_calls`) and the
employee survey.

## Connection

```bash
export RCD_MONGODB_URL="mongodb://rcd:rcd@localhost:27017/rcd_corp?authSource=admin"
```

The database name comes from the URL path, read via
`client.get_default_database()` — omit `/rcd_corp` and the sink raises.

## How it is written

[`MongoDBSink`](../../rcd_data/sinks/mongodb_sink.py) one collection per
table, `insert_many(ordered=False)` in chunks of 5,000.

* `generate` → `collection.drop()` then insert.
* `stream` → insert only.

Documents are produced by `df.to_json(orient="records", date_format="iso")`
and parsed back, which has three consequences worth knowing:

1. **Dates and timestamps become ISO-8601 strings**, not BSON dates. Query
   them as strings, or convert on read. Lexicographic ordering still works
   for ISO-8601, so `$gte: "2025-06-01"` behaves as expected.
2. **Mongo assigns `_id`**; the generator's own `id` field is a separate
   UUID string. Join on `id`, not `_id`.
3. **Nothing is actually nested.** Despite being the document store, every
   collection here is flat — `hashtags` is a comma-joined string rather than
   an array, because it round-trips through a DataFrame column. If you want
   true arrays, split on read.

No indexes are created. Add them yourself if you query by `post_id` or
`ticket_id` at volume — `social_metrics` and `ticket_messages` get large.

## Timing summary

| Collection | `generate` docs (demo) | Formula | Per stream tick |
|---|---|---|---|
| `social_accounts` | 36 | `6 handles × 6 platforms` (fixed) | 36 |
| `social_posts` | 100 | `max(100, scale×50)` | 100 |
| `social_metrics` | 7,200 | `posts × 72` | 7,200 |
| `social_comments` | 500 | `max(500, scale×500)` | 500 |
| `social_mentions` | 200 | `max(200, scale×200)` | 200 |
| `social_dms` | 200 | `max(200, scale×150)` | 200 |
| `influencer_partnerships` | 20 | `max(20, scale×10)` | 20 |
| `influencer_posts` | ~60 | 1–5 per partnership | ~60 |
| `community_forum_posts` | 200 | `max(200, scale×100)` | 200 |
| `reviews` | 200 | `max(200, scale×200)` | 200 |
| `ticket_messages` | ~4,400 | 2–7 per ticket | ~2,250 |
| `call_center_calls` | 440 | `max(200, scale×200)` + crisis | 200 |
| `engagement_surveys` | 200 | `min(n_employees, 2000)` | 200 |

**`social_accounts` is duplicated on every tick.** It is a fixed 36-row table
with freshly generated `id`s each run, and streaming appends rather than
upserts — so after N ticks you have 36×(N+1) accounts, most of them orphaned.
If you need a clean account dimension, read it right after `generate`, or
deduplicate on `(handle, platform)`.

Six platforms throughout: **instagram** 30%, **tiktok** 25%, **youtube** 15%,
**x** / **linkedin** / **facebook** 10% each.

---

# Owned social

## `social_accounts`

The brand's own handles — six accounts (`@rcdcorp`, `@rcd_novahome`,
`@pulseaudio_br`, `@guardian_iq`, `@rcd_online`, `@rcd_corp_pt`) × all six
platforms. Deterministic cross product, no sampling.

**Timing** — `created_at` is 2010-01-01 + 0–3,000 days, independent of the
profile window.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK |
| `handle` | string | one of the six; repeats across platforms |
| `name` | string | slug form (`rcd_corp`, `novahome`, …) |
| `platform` | string | one of the six |
| `account_type` | string | `brand` \| `product` \| `ecommerce` \| `regional` |
| `follower_count` | int | 5,000–2,000,000 |
| `following_count` | int | 100–1,999 |
| `verified` | bool | 40% true |
| `created_at` | ISO date string | 2010-01-01 + 0–3,000 d |

## `social_posts`

**Timing** — `date` is uniform in the window. `posted_at` is the interesting
part: **60% of posts land in the 19:00–22:00 BRT social peak** on that date,
and the other 40% get a fully uniform timestamp drawn independently of
`date` — so for those rows `posted_at` and `date` disagree. Filter on `date`
for day-level grouping and on `posted_at` for time-of-day analysis, not both.

**Post types are platform-correct**: instagram gets image/carousel/reel/story,
tiktok only `short`, youtube video/short/live, x text/image, and so on.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK; referenced by `social_metrics.post_id` and `social_comments.post_id` |
| `account_id` | uuid string | → `social_accounts.id` |
| `platform` | string | inherited from the account — consistent here |
| `post_type` | string | constrained to the platform's valid types |
| `caption` | string | templated — `Check out our latest product! #rcd …` |
| `hashtags` | string | **comma-joined**, 3–11 tags, all `#rcdN` |
| `posted_at` | ISO timestamp string | see Timing |
| `campaign_id` | uuid string \| null | 60% populated; → `campaigns.id` (Postgres) |
| `product_sku` | string \| null | 50% populated; → `products.sku` (Postgres) |
| `author_employee_id` | uuid string | → `employees.id` (Postgres) |
| `date` | ISO date string | |

## `social_metrics`

The densest collection: **72 hourly snapshots per post**, covering the first
three days of a post's life. 100 posts → 7,200 documents, and the ratio holds
at every profile.

**Timing** — `snapshot_ts = posted_at + h hours` for `h` in 0..71. Strictly
hourly, contiguous, one series per post.

**Growth model** — `impressions` grow linearly (`base_reach × (1 + h/72)`)
with ±10% noise; every other metric is redrawn independently per snapshot and
therefore **does not accumulate monotonically**. Video posts (reel, short,
video, live) get a 3–5× reach multiplier; non-video rows have
`video_views = 0` and `avg_watch_time_s = 0`.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK |
| `post_id` | uuid string | → `social_posts.id` |
| `snapshot_ts` | ISO timestamp string | `posted_at + 0..71 h` |
| `impressions` | int | grows with `h`, ±10% |
| `reach` | int | 70–100% of base reach |
| `likes` | int | 2–8% of base reach |
| `comments` | int | 0.5–2% |
| `shares` | int | 0.2–1% |
| `saves` | int | 0.3–1.5% |
| `video_views` | int | 30–80% of reach, else 0 |
| `avg_watch_time_s` | int | 10–60 for video, else 0 |
| `link_clicks` | int | 0.1–5% |
| `profile_visits` | int | 0.5–3% |

## `social_comments`

**Timing** — `posted_at` is uniform across the window and **independent of
the parent post's date**, so comments routinely predate their post.

**Crisis** — sentiment is chosen using the parent post's date: on a crisis day
the weights flip to 20/25/55 positive/neutral/negative (from 55/30/15). The
`body` is then templated from the sentiment, giving three distinct strings.

**Note** — `platform` is redrawn per comment rather than inherited from the
post, so it often disagrees with `social_posts.platform` for the same
`post_id`. `parent_comment_id` is always null — threads are one level deep
despite the column existing.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK |
| `post_id` | uuid string | → `social_posts.id` |
| `platform` | string | redrawn — **may disagree with the post** |
| `customer_id` | uuid string | → `customers.id` (Postgres) |
| `parent_comment_id` | null | **always null** |
| `body` | string | `Great product!` \| `It's ok.` \| `Terrible experience!` |
| `sentiment` | string | crisis-weighted — the main crisis signal in Mongo |
| `language` | string | `pt` (50%) \| `es` \| `en` |
| `posted_at` | ISO timestamp string | uniform; not tied to the post |
| `is_spam` | bool | 3% true |
| `is_moderated` | bool | 5% true |

## `social_mentions`

Earned media — third parties talking about RCD, with no `post_id` since these
aren't on owned accounts.

**Timing** — `detected_at` is uniform in the window, drawn independently of
the internal date used for crisis weighting.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK |
| `platform` | string | |
| `mention_type` | string | `mention` \| `hashtag` \| `tag` \| `dm_mention` |
| `source_handle` | string | `@user_NNNNN` |
| `reach` | int | 100–499,999 |
| `sentiment` | string | crisis-weighted |
| `url` | string | `https://platform.example.com/post/NNNNNN` |
| `body` | string | fixed string — `Loving the new NovaHome Hub X2!` |
| `detected_at` | ISO timestamp string | |
| `topic` | string | product_quality, delivery, pricing, promotion, new_launch, outage, general |

## `social_dms`

Direct messages to the brand accounts — the social-to-support bridge.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK |
| `platform` | string | redrawn, independent of `account_id` |
| `account_id` | uuid string | → `social_accounts.id` |
| `customer_id` | uuid string | → `customers.id` (Postgres) |
| `direction` | string | `inbound` 70% \| `outbound` 30% |
| `intent` | string | `support` 35% \| `order_inquiry` 25% \| `complaint` 20% \| `compliment`/`product_question` 10% |
| `body` | string | fixed string — `Hello, I need help with my order.` |
| `created_at` | ISO timestamp string | uniform |
| `converted_to_ticket_id` | null | **always null** — the bridge to `tickets` is declared but never populated |

---

# Influencers

## `influencer_partnerships`

**Timing** — `start_date` is uniform between the window start and 30 days
before its end; `end_date` is 14–90 days later and **not clamped**, so
contracts can run past the window. `status` is `completed` when `end_date <
profile.end`, else `active`.

**Contract value** scales with tier: nano ≈ 0.5–2k, micro 2.5–10k, mid
10–40k, macro 40–160k, mega 150–600k BRL.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK |
| `handle` | string | `@influencer_NNN` |
| `platform` | string | |
| `tier` | string | `micro` 35% \| `nano` 30% \| `mid` 20% \| `macro` 10% \| `mega` 5% |
| `follower_count` | int | 5,000–10,000,000 — drawn independently of `tier` |
| `contract_value` | float | tier-scaled, see above |
| `currency` | string | always `BRL` |
| `campaign_id` | uuid string | → `campaigns.id` (Postgres) |
| `start_date` | ISO date string | |
| `end_date` | ISO date string | start + 14–90 d, unclamped |
| `status` | string | `completed` \| `active` |

Note `follower_count` and `tier` are independent draws, so a `nano`
influencer can have 9M followers.

## `influencer_posts`

1–5 posts per partnership.

**Timing** — `posted_at` is uniform across the whole window, **not bounded by
the partnership's start/end dates**. Posts can fall outside their contract.

**Funnel** — `engagement = impressions × 1–8%`, `clicks = impressions ×
0.5–3%`, `conversions = impressions × 0.05–0.5%`. These are consistent with
each other, but `attributed_revenue` is an independent 500–50,000 draw and
does not follow from `conversions`.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK |
| `influencer_id` | uuid string | → `influencer_partnerships.id` |
| `post_url` | string | `https://platform.example.com/post/NNNNNNN` |
| `platform` | string | inherited from the partnership — consistent |
| `posted_at` | ISO timestamp string | uniform in window, unbounded by contract |
| `impressions` | int | 10,000–5,000,000 |
| `engagement` | int | 1–8% of impressions |
| `clicks` | int | 0.5–3% of impressions |
| `conversions` | int | 0.05–0.5% of impressions |
| `attributed_revenue` | float | 500–50,000, independent |
| `currency` | string | always `BRL` |

---

# Community, reviews & conversations

## `community_forum_posts`

An owned support forum.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK |
| `customer_id` | uuid string | → `customers.id` (Postgres) |
| `category` | string | `support` 30% \| `tips_tricks` 25% \| `product_feedback` 20% \| `general` 15% \| `announcements` 10% |
| `title` | string | `Forum post N` — placeholder |
| `body` | string | fixed string |
| `created_at` | ISO timestamp string | uniform |
| `upvotes` | int | 0–499 |
| `reply_count` | int | 0–49 |
| `status` | string | `open` 40% \| `answered` 40% \| `closed` 20% |

## `reviews`

Product and company reviews from five external sources — including
**Reclame Aqui**, the Brazilian complaints site (30%, the largest share).

**Timing** — `posted_at` is uniform in the window, drawn independently of the
internal date used for crisis weighting.

**Crisis** — rating distribution flips hard. Normal: 45% five-star, 30%
four-star, 5% one-star. Crisis: **30% one-star, 25% two-star**, only 15%
five-star. `title` and `body` are templated from the rating, and a response is
attached to 40% of reviews.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK |
| `source` | string | `reclame_aqui` 30% \| `google` 25% \| `trustpilot` 20% \| `playstore` 13% \| `appstore` 12% |
| `rating` | int | 1–5, crisis-weighted |
| `title` | string | `Great product experience` (≥4) \| `Poor product experience` |
| `body` | string | `Loved it!` (≥4) \| `Not what I expected.` |
| `posted_at` | ISO timestamp string | uniform |
| `response_body` | string \| null | 40% populated |
| `response_employee_id` | uuid string \| null | 40% populated; drawn independently of `response_body`, so one can appear without the other |
| `product_sku` | string \| null | → `products.sku` (Postgres) |

## `ticket_messages`

The conversation thread for each support ticket in Postgres — the clearest
example of the cross-store split: parent in Postgres, children in Mongo.

**Timing** — the one genuinely sequential series in this database. The first
message starts at the ticket's `created_at` and each subsequent message adds
0–23 hours, so threads advance monotonically and can span days. 2–7 messages
per ticket.

**Note** — `sender_id` is the ticket's `customer_id` when the sender is the
customer and its `agent_id` otherwise, so `bot` and `system` messages are
attributed to the agent.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK |
| `ticket_id` | uuid string | → `tickets.id` (Postgres) |
| `sender_type` | string | `customer` 50% \| `agent` 40% \| `bot` 8% \| `system` 2% |
| `sender_id` | uuid string | customer's or agent's id per `sender_type` |
| `body` | string | `Message N regarding ticket <category>.` |
| `created_at` | ISO timestamp string | monotonically increasing within a thread |
| `is_internal_note` | bool | 10% true |

## `call_center_calls`

Voice contacts. Gets a crisis bump of its own: `len(crisis_days) × max(10,
base_n/date_range_days) × 2` extra rows, which is why demo yields 440 rather
than 200.

**Timing** — `created_at` is uniform in the window (any hour, so calls land
overnight too). No link to `tickets`.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK |
| `customer_id` | uuid string | → `customers.id` (Postgres) |
| `agent_id` | uuid string | → `employees.id` (Postgres) |
| `duration_s` | int | normal-clipped µ 240, 30–2,400 |
| `direction` | string | `inbound` 75% \| `outbound` 25% |
| `call_type` | string | `inbound` 70% \| `outbound`/`callback` 15% — **a second, independent draw**, so it can contradict `direction` |
| `sentiment` | string | positive 45% \| neutral 35% \| negative 20% — not crisis-weighted |
| `resolution` | string | `resolved` 65% \| `escalated`/`no_answer` 10% \| `voicemail` 8% \| `transferred` 7% |
| `created_at` | ISO timestamp string | uniform, any hour |
| `recording_url` | string \| null | 70% populated; `https://recordings.rcd.internal/<uuid>.mp3` |
| `wait_time_s` | int | 10–599 |

## `engagement_surveys`

Employee engagement — the one HR table routed to Mongo, because it is
survey-shaped rather than ledger-shaped.

**Timing** — `submitted_at` is a uniform date; `period` is a random quarter of
the start year and **uncorrelated** with it.

**Note** — employees are sampled *with* replacement, so an employee can have
several surveys for the same period, and `would_recommend` is an independent
coin flip rather than a function of `nps`.

| Field | Type | Notes |
|---|---|---|
| `id` | uuid string | PK |
| `employee_id` | uuid string | → `employees.id` (Postgres); may repeat |
| `period` | string | `YYYY-Q1`–`Q4`, random |
| `engagement_score` | float | normal-clipped µ 3.8, 1.0–5.0 |
| `satisfaction_score` | float | normal-clipped µ 3.6, 1.0–5.0 |
| `nps` | int | **−100 to 100, uniform** — raw per-respondent value, not a computed NPS |
| `would_recommend` | bool | 72% true, independent of `nps` |
| `submitted_at` | ISO date string | uniform in window |

---

## Querying it

```bash
mongosh "$RCD_MONGODB_URL" --eval 'db.getCollectionNames().sort()'   # expect 13
```

```js
// Sentiment mix — the crisis signal
db.social_comments.aggregate([
  { $group: { _id: "$sentiment", n: { $sum: 1 } } },
  { $sort: { n: -1 } }
])

// Engagement rate per post, from the last snapshot of each series
db.social_metrics.aggregate([
  { $sort: { post_id: 1, snapshot_ts: -1 } },
  { $group: { _id: "$post_id", last: { $first: "$$ROOT" } } },
  { $project: { rate: { $divide: ["$last.likes", "$last.impressions"] } } },
  { $sort: { rate: -1 } }, { $limit: 10 }
])

// Thread lengths
db.ticket_messages.aggregate([
  { $group: { _id: "$ticket_id", msgs: { $sum: 1 } } },
  { $group: { _id: "$msgs", tickets: { $sum: 1 } } },
  { $sort: { _id: 1 } }
])

// Dates are ISO strings, so range filters are string comparisons
db.reviews.find({ posted_at: { $gte: "2025-06-01", $lt: "2025-07-01" } }).count()
```
