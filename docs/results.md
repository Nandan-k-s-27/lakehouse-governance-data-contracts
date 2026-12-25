# Results

Written by `scripts/measure.py` on 2026-12-23, on the local stand-in (Windows, Python 3.13.18). Data is synthetic. Timings show the shape of the work and say nothing about Databricks.

| Measure | Value |
|---|---|
| Personal columns found by the scanner | 15 of 17 (recall 88%) |
| Of those, recognised as the right kind | 10 of 15 |
| Columns it flagged wrongly | 4 of 19 flagged (precision 79%) |
| Planted phone numbers and emails redacted, common formats | 205 of 205 (100%) |
| Planted phone numbers and emails redacted, all formats | 205 of 257 (80%) |
| Query time with policies / without (median of 7) | 132 ms / 59 ms |
| "Who read this table last week?" (median of 7) | 52 ms |
| Work to erase one person from every layer | 7 s |
| Work to verify every old version | 7 s |
| Earliest time from request to complete evidence | 7 days, set by `delta.deletedFileRetentionDuration` |

## What the scanner got wrong

It looked at values in 59 columns and never saw the labels.

- **Missed:** `bronze.consents_raw.payload`, `silver.customers.address`.
- **Found for the wrong reason:** `gold.fact_orders.customer_id` (called birth_date), `silver.consents.customer_id` (called birth_date), `silver.customers.customer_id` (called birth_date), `silver.orders.customer_id` (called birth_date), `silver.support_tickets.customer_id` (called birth_date).
- **Flagged wrongly:** `bronze.orders_raw.ingested_at`, `gold.daily_sales.order_date`, `gold.fact_orders.order_date`, `quarantine.rejected_records.rejected_at`.

This is why the hand-written labels decide what gets a policy, and the scanner only gives a second opinion.

## Redaction by format

| Format | Redacted |
|---|---|
| email, capitals | 27 of 27 (100%) |
| email, in brackets | 35 of 35 (100%) |
| email, plain | 26 of 26 (100%) |
| phone, +91 with a space | 21 of 21 (100%) |
| phone, brackets | 20 of 20 (100%) |
| phone, hyphen | 17 of 17 (100%) |
| phone, leading zero | 17 of 17 (100%) |
| phone, spaced pairs | 16 of 16 (100%) |
| phone, ten digits | 26 of 26 (100%) |
| email, hard: at and dot | 0 of 29 (0%) |
| phone, hard: words | 0 of 23 (0%) |

Formats marked *hard* are ones that pattern matching is expected to miss. Because some get through, `body_redacted` is
labelled confidential and is still covered by the region filter.
