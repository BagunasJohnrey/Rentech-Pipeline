# Lab 5 — Stage 3: Data Load Documentation

RenTech: Rental Management System with Demand Forecasting for Mylene's Boutique (Balayan, Batangas)

## Objective

The goal of this stage is to load the validated, transformed silver dataset handed over from the Transformation Stage into the target reporting database, and to confirm that the loaded data is complete, accurate, traceable, and ready for reports, dashboards, and the demand-forecasting inputs.

This is a batch-only stage. Data is loaded in scheduled, bounded batches. Streaming, micro-batch, and real-time loading are out of scope. The load uses only the data handed over by Stage 2; it does not re-extract from Supabase or re-run transformation rules.

Pipeline name: `rentech-nightly-rental-mart`. Load schedule: daily at 01:00 Asia/Manila, after Transformation completes.

---

## 1. Load Source and Target Specification

### 1.1 Load Input

Stage 3 receives its input from Stage 2 only.

| Item | Detail |
|------|--------|
| **Input location** | `data/transformed/dt=YYYY-MM-DD/` |
| **Core files** | `dim_customer.parquet`, `dim_item.parquet`, `dim_date.parquet`, `fact_sales.parquet`, `agg_daily_category_sales.parquet` |
| **Audit files** | `audit/excluded_sales.parquet`, `audit/excluded_payments.parquet` |
| **Metadata files** | `_manifest.json`, `_reconciliation.json`, `_rules_applied.json`, `_validation.json` |
| **Transformation run ID** | Example: `TRN_20261018_0030` (from `_manifest.json.transformation_run_id`) |
| **Batch ID** | Example: `BATCH_20261018` (from `_manifest.json.batch_id`) |
| **Batch window** | Declared in `_manifest.json.batch_window`. The current demo handover is `full_snapshot`, meaning the approved partition is the complete transformed state for the run. The loader does not filter by date; it stages and upserts every row in the partition. An incremental date-window handover uses the same path. |
| **Handover status** | `_validation.json.status` must be `APPROVED`. A `REJECTED` partition is never loaded. |
| **Input access** | Read-only. Stage 3 never modifies, moves, or deletes silver or quarantine files. |

Quarantine files (`data/quarantine/transform/dt=YYYY-MM-DD/`) are **not** loaded into the mart. They remain file-based evidence for data-quality review and are referenced by the load log for traceability.

### 1.2 Target System

| Item | Detail |
|------|--------|
| **Target name and purpose** | `Rentech Mart` — reporting and forecasting database for sales, rentals, balances, and category demand. |
| **Target DBMS** | PostgreSQL 17 (Supabase-hosted; verified 17.12). PostgreSQL is used because it is the same engine family as the source, supports transactional set-based loads, joins, views, and low-cost hosting for a single-store dataset. |
| **Target database** | The Supabase project database `postgres`. The loader writes only to dedicated schemas and never to the `public` shop schema. |
| **Target schemas** | `mart` — dimensions, facts, aggregate, and audit tables; `ctl` — load control and log tables. There is no persistent `stg` schema: the loader creates session-scoped `TEMP` staging tables named `stg_<table>` (for example `stg_dim_customer`) inside the load transaction and drops them on commit or rollback. |
| **Target roles** | The design supports `rentech_loader` (load writes), `rentech_analyst` (read-only reporting), and `rentech_admin` (schema owner, DDL, retention). The current Supabase demo connects as the target owner (`postgres`) because those roles are not provisioned; the DDL grants privileges only when the roles already exist. Connection secrets are kept in the environment, never in this document. |
| **Reporting objects** | `mart` tables plus `mart.v_daily_category_sales` (implemented curated aggregate view). `mart.v_load_status` is an optional future view and is not created by the current DDL; load status is read from `ctl.load_batch` and `ctl.load_table_log`. |

### 1.3 Load Method

| Aspect | Detail |
|--------|--------|
| **Load tool** | Python 3.14 (3.11+ compatible) with **Polars** (read Parquet) and **psycopg3** (PostgreSQL access). No dbt, Spark, Airflow, or Kafka. |
| **Scripts** | `pipeline/load.py` (read, stage, upsert, aggregate rebuild), `pipeline/validate_load.py` (pre-load and post-load checks), `pipeline/run_load.py` (CLI, logging, scheduler). |
| **Connection** | Direct PostgreSQL session connection (`TARGET_DATABASE_URL`, SSL required). The transaction pooler is avoided because the load uses temporary tables and one long-lived transaction. |
| **Batch frequency** | Daily, once per day. |
| **Schedule** | 01:00 Asia/Manila, after Stage 1 (00:00) and Stage 2 (00:30). Manual runs are allowed for demos, missed days, and recovery. |
| **Write method** | Bulk **COPY** of each silver file into a temporary staging table, then set-based `INSERT ... ON CONFLICT` upserts into `mart`. All mart writes, post-load checks, and control-row inserts run in **one transaction**. |
| **Commit rule** | Commit only after every Critical post-load check passes. Any Critical failure triggers `ROLLBACK`; no partial batch is exposed. |
| **Idempotency** | Upserts are key-based, the aggregate is rebuilt deterministically for affected dates, and audit rows are keyed. Re-running the same batch produces the same target state. |

CLI commands:

```powershell
python -m pipeline.run_load --date 2026-10-18
python -m pipeline.run_load --date 2026-10-18 --validate-only
python -m pipeline.run_load --date 2026-10-18 --force-rerun
python -m pipeline.run_load --schedule
```

### 1.4 Load Scope

Tables are loaded in dependency order. Parent dimensions are loaded before the fact and aggregate.

| # | Target Table | Type | Expected Rows (Sample Batch) | Notes |
|---|--------------|------|------------------------------|-------|
| 1 | `mart.dim_customer` | Dimension | 30 | Upsert; unknown member key 0 is seeded. |
| 2 | `mart.dim_item` | Dimension | 25 | Upsert; unknown member key 0 is seeded. |
| 3 | `mart.dim_date` | Dimension | 155 | Insert new dates only; unknown date key 0 is seeded. |
| 4 | `mart.fact_sales` | Fact | 109 | Upsert on `sales_key`; cancelled transactions are removed from the fact. |
| 5 | `mart.agg_daily_category_sales` | Aggregate | 54 | Rebuilt for affected `date_key` values from `mart.fact_sales`. |
| 6 | `mart.excluded_sales` | Audit | 3 | Append/upsert on `exclusion_id` for cancelled tickets. |
| 7 | `mart.excluded_payments` | Audit | 2 | Append/upsert on `exclusion_id` for payments on cancelled tickets. |
| 8 | `ctl.load_batch`, `ctl.load_table_log` | Control | 1 + 7 | Written last inside the same transaction. |

- **Not loaded**: bronze Parquet, transformation quarantine, and any source table directly. No new cleaning, standardization, or business rules are applied here.
- **Expected duration**: under 5 minutes for a nightly batch; under 1 minute for the demo dataset. A run exceeding 10 minutes raises a non-critical warning.
- **Handover mode**: the approved `_manifest.json` declares `batch_window`. Current demo handovers are `full_snapshot`; the loader stages and upserts every row in the partition. Upsert and changed-row detection keep reruns idempotent. An incremental date-window handover follows the same COPY-then-upsert path.

### 1.5 Limitations and Assumptions

| # | Limitation or Assumption | Handling |
|---|--------------------------|----------|
| 1 | A handover may reference a customer or item that is not present in the same partition. | `fact_sales` NULL dimension keys are mapped to the unknown members (`0`) before insert; the unknown rows are seeded by DDL and checked pre-load. |
| 2 | The mart uses SCD Type 1 for dimensions. No historical versions are kept. | Current attributes are overwritten on `customer_key` / `item_key`; `is_current` stays `true`. See Section 2.3 for the SCD Type 2 extension point. |
| 3 | The aggregate handover is batch-local, while the mart aggregate is cumulative. | After the fact load, the aggregate is recomputed for the affected `date_key` values using the same B-08 measures. This is set-based aggregate maintenance, not a new business rule. |
| 4 | Target storage and compute are limited by the Supabase plan. | Pre-load storage check; 12-month retention and archival; `pg_dump` of `mart` before major loads or demos. |
| 5 | Target tables may be read by dashboards while the load runs. | Load at 01:00, set `lock_timeout`, keep the transaction short, and retry transient lock errors. |
| 6 | Connection secrets must not leak. | Credentials come from `TARGET_DATABASE_URL`; passwords/keys are never written to docs, logs, or control tables. `.env` is not committed. |
| 7 | The loader must not alter shop data. | The loader writes only to `mart` and `ctl` in the separate target database; the source shop database is never modified. The current demo connects as the target owner (`postgres`); production should use the least-privilege `rentech_loader` role when provisioned. |
| 8 | A schema change in the handover would silently corrupt a load. | The Parquet schema is checked against the contract; a mismatch rejects the batch before any mart write. |
| 9 | Only one load batch may run at a time. | A PostgreSQL advisory lock (`pg_try_advisory_lock`) guards the load; concurrent runs exit as `BUSY`. |
| 10 | Retries are limited so a broken batch is not retried forever. | Up to 3 attempts per run with 15-minute waits for transient errors; data errors are not retried and are escalated. |

---

## 2. Target Tables and Column Specification

Only columns relevant to the pipeline are listed. Target money columns use `NUMERIC(12,2)` even though Parquet carries Float64, so amounts are stored exactly for reporting.

### 2.1 Table Overview

| Table | Type | Primary Key | Foreign Keys | Match Key | Batch / History Column | Purpose |
|-------|------|-------------|--------------|-----------|------------------------|---------|
| `mart.dim_customer` | Dimension | `customer_key` | None | `customer_key` (unique `customer_id`) | `load_batch_id`; `is_current` (SCD1) | Customer attributes for rental and revenue reports. |
| `mart.dim_item` | Dimension | `item_key` | None | `item_key` (unique `item_id`) | `load_batch_id`; `is_current` (SCD1) | Item catalog, category, and effective price for demand analysis. |
| `mart.dim_date` | Dimension | `date_key` | None | `date_key` | `load_batch_id` | Calendar attributes for all business dates. |
| `mart.fact_sales` | Fact | `sales_key` | `customer_key`, `item_key`, `rental_date_key`, `due_date_key`, `return_date_key` | `sales_key` (unique `transaction_id`) | `load_batch_id` | Rental transactions with payments, balances, and overdue tracking. |
| `mart.agg_daily_category_sales` | Aggregate | (`date_key`, `category_key`) | `date_key` → `dim_date` | (`date_key`, `category_key`) | `load_batch_id` | Cumulative daily rollup by category for dashboards and forecasting. |
| `mart.excluded_sales` | Audit | `exclusion_id` | None | `exclusion_id` | `load_batch_id` | Cancelled bookings excluded by B-07, kept for audit. |
| `mart.excluded_payments` | Audit | `exclusion_id` | None | `exclusion_id` | `load_batch_id` | Payments tied to cancelled bookings, kept for audit. |
| `ctl.load_batch` | Control | `load_run_id` | None | `batch_id` (duplicate check) | One row per attempt | Batch-level load log. |
| `ctl.load_table_log` | Control | `load_table_id` | `load_run_id` | `load_run_id` + `table_name` | One row per table attempt | Table-level counts, timings, and results. |
| `ctl.load_rejection` | Control | `rejection_id` | `load_run_id` | `load_run_id` + source key | Failed-row diagnostics | Rejected-row details for troubleshooting. |

### 2.2 Column Specification

#### `mart.dim_customer`

| Column | Type | Constraints / Notes |
|--------|------|---------------------|
| `customer_key` | `BIGINT` | PK. Surrogate key from Stage 2 (`xxhash64_positive`). Key `0` is the unknown member. |
| `customer_id` | `TEXT` | `NOT NULL`, `UNIQUE`. Natural key from the shop system. Unknown member uses `UNKNOWN`. |
| `name` | `TEXT` | Nullable when `name_valid = false`. |
| `name_valid` | `BOOLEAN` | `NOT NULL`. |
| `phone` | `TEXT` | Nullable; normalized E.164 when present. |
| `phone_valid` | `BOOLEAN` | `NOT NULL`. |
| `has_phone` | `BOOLEAN` | `NOT NULL`. |
| `address` | `TEXT` | `NOT NULL`; `UNKNOWN` when missing. |
| `address_valid` | `BOOLEAN` | `NOT NULL`. |
| `preferences` | `TEXT[]` | Nullable array from the silver list. |
| `preference_count` | `INTEGER` | `NOT NULL`, `CHECK (preference_count >= 0)`. |
| `potential_duplicate_customer` | `BOOLEAN` | `NOT NULL`. |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`. UTC from silver. |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`. UTC from silver. |
| `is_current` | `BOOLEAN` | `NOT NULL DEFAULT TRUE`. SCD1 marker. |
| `load_batch_id` | `TEXT` | `NOT NULL`. Last batch that inserted/updated the row. |
| `loaded_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT now()`. |

#### `mart.dim_item`

| Column | Type | Constraints / Notes |
|--------|------|---------------------|
| `item_key` | `BIGINT` | PK. Key `0` is the unknown member. |
| `item_id` | `TEXT` | `NOT NULL`, `UNIQUE`. Unknown member uses `UNKNOWN`. |
| `name` | `TEXT` | `NOT NULL`. |
| `category` | `TEXT` | `NOT NULL`. Standardized Gown/Barong/Suit/Costume/Filipiniana/Other. |
| `source_category` | `TEXT` | Nullable. Original category when mapped to `Other`. |
| `price` | `NUMERIC(12,2)` | `NOT NULL`, `CHECK (price >= 0)`. |
| `effective_price` | `NUMERIC(12,2)` | `NOT NULL`, `CHECK (effective_price >= 0)`. |
| `on_sale` | `BOOLEAN` | `NOT NULL`. |
| `discount_pct` | `NUMERIC(5,2)` | `NOT NULL`, `CHECK (discount_pct >= 0 AND discount_pct <= 100)`. |
| `sale_price` | `NUMERIC(12,2)` | Nullable, `CHECK (sale_price >= 0)`. |
| `sale_ends_at` | `DATE` | Nullable (Manila business date). |
| `status` | `TEXT` | `NOT NULL`. Item availability status. |
| `is_deleted` | `BOOLEAN` | `NOT NULL`. Soft-delete flag; rows are never physically removed by the load. |
| `is_test_item` | `BOOLEAN` | `NOT NULL`. |
| `sale_flag_inconsistent` | `BOOLEAN` | `NOT NULL`. |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`. |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`. |
| `is_current` | `BOOLEAN` | `NOT NULL DEFAULT TRUE`. |
| `load_batch_id` | `TEXT` | `NOT NULL`. |
| `loaded_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT now()`. |

#### `mart.dim_date`

| Column | Type | Constraints / Notes |
|--------|------|---------------------|
| `date_key` | `INTEGER` | PK, format `YYYYMMDD`. Key `0` is the unknown date (`1900-01-01`). |
| `date` | `DATE` | `NOT NULL`, `UNIQUE`. |
| `year` | `SMALLINT` | `NOT NULL`. |
| `quarter` | `SMALLINT` | `NOT NULL`, `CHECK (quarter BETWEEN 1 AND 4)`. |
| `month` | `SMALLINT` | `NOT NULL`, `CHECK (month BETWEEN 1 AND 12)`. |
| `month_name` | `TEXT` | `NOT NULL`. |
| `day` | `SMALLINT` | `NOT NULL`, `CHECK (day BETWEEN 1 AND 31)`. |
| `day_of_week` | `SMALLINT` | `NOT NULL`, 1 = Monday … 7 = Sunday. |
| `day_name` | `TEXT` | `NOT NULL`. |
| `week_of_year` | `SMALLINT` | `NOT NULL`. |
| `is_weekend` | `BOOLEAN` | `NOT NULL`. |
| `is_holiday` | `BOOLEAN` | `NOT NULL DEFAULT FALSE`. |
| `load_batch_id` | `TEXT` | `NOT NULL`. |
| `loaded_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT now()`. |

#### `mart.fact_sales`

| Column | Type | Constraints / Notes |
|--------|------|---------------------|
| `sales_key` | `BIGINT` | PK. Surrogate key from Stage 2. |
| `transaction_id` | `TEXT` | `NOT NULL`, `UNIQUE`. Match to source business key. |
| `customer_key` | `BIGINT` | `NOT NULL`, FK → `dim_customer`. NULL silver keys become `0`. |
| `customer_id` | `TEXT` | Nullable; original value retained for diagnostics. |
| `item_key` | `BIGINT` | `NOT NULL`, FK → `dim_item`. NULL silver keys become `0`. |
| `item_id` | `TEXT` | Nullable; original value retained for diagnostics. |
| `rental_date_key` | `INTEGER` | `NOT NULL`, FK → `dim_date`. |
| `rental_date` | `DATE` | `NOT NULL`. Manila business date. |
| `due_date_key` | `INTEGER` | `NOT NULL`, FK → `dim_date`. |
| `due_date` | `DATE` | `NOT NULL`. |
| `return_date_key` | `INTEGER` | Nullable, FK → `dim_date`. Null when not returned. |
| `return_date` | `DATE` | Nullable. |
| `is_returned` | `BOOLEAN` | `NOT NULL`. |
| `status` | `TEXT` | `NOT NULL`. ACTIVE / RETURNED / OVERDUE / RESERVED / UNKNOWN (CANCELLED rows are excluded upstream). |
| `rental_days` | `INTEGER` | `NOT NULL`. |
| `actual_rental_days` | `INTEGER` | Nullable until returned. |
| `overdue_days` | `INTEGER` | `NOT NULL`, `CHECK (overdue_days >= 0)`. |
| `is_overdue` | `BOOLEAN` | `NOT NULL`. |
| `is_future_booking` | `BOOLEAN` | `NOT NULL`. |
| `rental_fee` | `NUMERIC(12,2)` | `NOT NULL`, `CHECK (rental_fee >= 0)`. |
| `payment_total` | `NUMERIC(12,2)` | `NOT NULL`, `CHECK (payment_total >= 0)`. |
| `payment_count` | `INTEGER` | `NOT NULL`, `CHECK (payment_count >= 0)`. |
| `balance_due` | `NUMERIC(12,2)` | `NOT NULL`, `CHECK (balance_due >= 0)`. |
| `overpayment_amount` | `NUMERIC(12,2)` | `NOT NULL`, `CHECK (overpayment_amount >= 0)`. |
| `source_balance` | `NUMERIC(12,2)` | `NOT NULL`. Original source balance for the ledger check. |
| `ledger_mismatch` | `BOOLEAN` | `NOT NULL`. |
| `latest_payment_date` | `DATE` | Nullable. |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`. |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`. |
| `load_batch_id` | `TEXT` | `NOT NULL`. |
| `loaded_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT now()`. |

Constraint: `CHECK (abs(rental_fee - (payment_total + balance_due - overpayment_amount)) <= 0.01)` using a named table constraint to enforce the B-09/B-10 identity.

#### `mart.agg_daily_category_sales`

| Column | Type | Constraints / Notes |
|--------|------|---------------------|
| `date_key` | `INTEGER` | PK part, FK → `dim_date`. |
| `category_key` | `BIGINT` | PK part. Deterministic hash of category from Stage 2. |
| `category` | `TEXT` | `NOT NULL`. |
| `rental_count` | `INTEGER` | `NOT NULL`, `CHECK (rental_count >= 0)`. |
| `returned_count` | `INTEGER` | `NOT NULL`, `CHECK (returned_count >= 0)`. |
| `total_rental_fee` | `NUMERIC(14,2)` | `NOT NULL`, `CHECK (total_rental_fee >= 0)`. |
| `total_payment` | `NUMERIC(14,2)` | `NOT NULL`, `CHECK (total_payment >= 0)`. |
| `total_balance_due` | `NUMERIC(14,2)` | `NOT NULL`, `CHECK (total_balance_due >= 0)`. |
| `total_overpayment` | `NUMERIC(14,2)` | `NOT NULL`, `CHECK (total_overpayment >= 0)`. |
| `load_batch_id` | `TEXT` | `NOT NULL`. Batch that last rebuilt this row. |
| `loaded_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT now()`. |

#### `mart.excluded_sales` and `mart.excluded_payments`

| Column | Type | Notes (both tables) |
|--------|------|---------------------|
| `exclusion_id` | `BIGINT` | PK. Deterministic key from Stage 2. |
| `transaction_id` | `TEXT` | `NOT NULL`. Cancelled transaction (both tables). |
| `exclusion_reason` | `TEXT` | `NOT NULL`; `CANCELLED` for B-07 exclusions. |
| `rule_id` | `TEXT` | `NOT NULL`; `B-07`. |
| `rental_date`, `rental_fee` | `DATE`, `NUMERIC(12,2)` | Cancelled-sale context (`excluded_sales`). |
| `payment_id`, `amount` | `TEXT`, `NUMERIC(12,2)` | Payment context (`excluded_payments`). |
| `created_at` | `TIMESTAMPTZ` | Nullable source timestamp. |
| `excluded_at` | `TIMESTAMPTZ` | `NOT NULL`. |
| `load_batch_id` | `TEXT` | `NOT NULL`. |
| `loaded_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT now()`. |

The exact Silver columns are preserved; the table above lists the reporting-critical fields. Both audit tables are loaded with the same batch transaction.

### 2.3 Keys, Indexes, and SCD Notes

- **Surrogate keys** are supplied by Stage 2 (`xxhash64_positive`); the loader does not generate sequence values.
- **Unknown members** are seeded by DDL: `dim_customer(0, 'UNKNOWN')`, `dim_item(0, 'UNKNOWN')`, `dim_date(0, 1900-01-01)`. Their `load_batch_id` is `SEED` and they are protected from deletion.
- **Indexes**:
  - `dim_customer(customer_id)`, `dim_item(item_id)`, `fact_sales(transaction_id)`, `fact_sales(rental_date_key)`, `fact_sales(customer_key)`, `fact_sales(item_key)`, `fact_sales(load_batch_id)`, `dim_date(date)`, `agg_daily_category_sales(date_key)`, audit tables on `transaction_id`.
  - `ctl.load_batch(batch_id)` for duplicate-batch checks and `ctl.load_table_log(load_run_id)` for trace queries.
- **SCD Type 1**: dimensions are overwritten on their surrogate keys. No `effective_from` / `effective_to` columns are needed for this handover, and `is_current` remains `true`. If SCD Type 2 is adopted later, add `effective_from TIMESTAMPTZ`, `effective_to TIMESTAMPTZ`, `is_current BOOLEAN`, change the PK to `(customer_key, effective_from)` or a version key, and update the upsert logic; this is out of scope for Lab 5.
- **Soft deletes**: `dim_item.is_deleted` and status values carry deletion/maintenance state. The load never physically deletes dimension rows, so historical facts remain resolvable.
- **Batch column**: `load_batch_id` records the last batch that touched a row. It is used for lineage and auditing; it is not part of any business key and does not drive deletion.

---

## 3. Load Strategy and Rules

### 3.1 Per-Table Strategy

| Table | Load Type | Write Logic | Match Key | On Failure |
|-------|-----------|-------------|-----------|------------|
| `dim_customer` | Full snapshot, SCD1 upsert | Upsert: insert new keys, update changed attributes only. | `customer_key` (verified against unique `customer_id`) | Roll back entire batch, stop. |
| `dim_item` | Full snapshot, SCD1 upsert | Upsert on key; update changed attributes, preserve soft-delete flags. | `item_key` (unique `item_id`) | Roll back entire batch, stop. |
| `dim_date` | Full snapshot, insert missing | Insert missing dates only; existing rows unchanged. | `date_key` | Roll back entire batch, stop. |
| `fact_sales` | Full snapshot upsert | Upsert on `sales_key`; update existing transactions when a later batch carries changes. Delete facts whose `transaction_id` appears in the batch's `excluded_sales`. | `sales_key` (unique `transaction_id`) | Roll back entire batch, stop. |
| `agg_daily_category_sales` | Affected-date rebuild | Delete all rows for the affected `date_key` set (from the staging fact), then insert cumulative B-08 measures computed from `mart.fact_sales` for those dates. | (`date_key`, `category_key`) | Roll back entire batch, stop. |
| `excluded_sales` | Full snapshot upsert (audit) | Upsert on `exclusion_id`; no deletes. | `exclusion_id` | Roll back entire batch, stop. |
| `excluded_payments` | Full snapshot upsert (audit) | Upsert on `exclusion_id`; no deletes. | `exclusion_id` | Roll back entire batch, stop. |

**Write-path label:** `ctl.load_table_log.load_type` records `INCREMENTAL` or `INCREMENTAL_REBUILD` for key-based changed-row handling. The current approved handover declares `batch_window = full_snapshot`, so all rows in the partition are processed; only changed rows are counted as updates.

**Write logic details**

- Rows are COPYed into session-scoped `TEMP` staging tables (`stg_dim_customer`, `stg_dim_item`, etc.) in the same transaction and typed explicitly to the target contract.
- Dimension and fact upserts use `ON CONFLICT (key) DO UPDATE ... WHERE row IS DISTINCT FROM excluded`. The `WHERE` clause avoids no-op updates, so `records_updated` counts only genuinely changed rows; unchanged matches are counted as `records_unchanged`.
- `RETURNING (xmax = 0) AS inserted` distinguishes inserts from updates for load metrics.
- The fact load maps `NULL` `customer_key` / `item_key` to `0` before insert; `return_date_key` stays `NULL` when the rental is not yet returned.
- The fact deletion for cancellations uses `DELETE FROM mart.fact_sales WHERE transaction_id IN (SELECT transaction_id FROM stg_excluded_sales)` before the fact upsert, making a re-activated transaction reappear correctly in a later batch.
- The aggregate rebuild affects only dates present in the batch fact staging; dates with no batch activity are untouched. This prevents the batch-local aggregate from understating historical totals.

### 3.2 Handling of Changing Data

| Case | Rule |
|------|------|
| **Changed customer/item attributes** | SCD1 overwrite: latest approved silver row wins. |
| **Changed transaction (e.g. Active → Returned)** | Fact upsert on `sales_key` updates measures and status. |
| **Cancelled transaction after it was loaded** | The transaction appears in `excluded_sales`, not `fact_sales`; the load deletes the existing fact row and upserts the audit row. |
| **Reactivated transaction** | It reappears in `fact_sales`; the upsert reinserts the fact. The earlier audit row is retained as history of the cancellation event. |
| **Deleted/inactive items or customers** | Preserved with `is_deleted` / status flags. No physical delete, so old facts keep valid dimension references. |
| **Late-arriving records** | Loaded and upserted by key. Dates are added to `dim_date`; affected aggregate dates are rebuilt. |
| **Handover schema differs from target** | Reject the batch before any mart write (PL-03/PL-04). No "load and flag" is allowed for schema drift. |
| **New status values** | Stage 2 already maps unknown values to `UNKNOWN`; the load stores them as-is. No new mapping is added in Stage 3. |

### 3.3 Load Order and Dependencies

1. Seed/verify unknown members (`0`) in the three dimensions.
2. Load `dim_customer`.
3. Load `dim_item`.
4. Load `dim_date`.
5. Load `fact_sales` (upsert) and delete facts cancelled in this batch.
6. Rebuild `agg_daily_category_sales` for affected dates.
7. Upsert `excluded_sales` and `excluded_payments`.
8. Run post-load checks and write control rows; commit.

Facts with no matching customer/item are not rejected: they use the unknown member so revenue is preserved and the gap is visible in reporting. `return_date_key` may legitimately be `NULL`. Any other fact with a missing dimension reference indicates a defect and fails PO-05 before commit.

### 3.4 Transaction and Rollback Handling

- One transaction covers staging, all mart writes, all post-load checks, and control-row inserts. There is no per-table commit.
- Temporary staging tables are created with `ON COMMIT DROP`; they disappear on commit or rollback.
- If a Critical pre-load check fails, nothing is written and the batch is marked `REJECTED` in `ctl.load_batch` using a separate short transaction.
- If a Critical post-load check fails, the transaction is rolled back, target tables remain at their previous state, and the batch is logged as `REJECTED`.
- If the client or database crashes mid-load, PostgreSQL rolls the transaction back automatically; the next run starts cleanly.

### 3.5 Rerun and Idempotency

- **Duplicate batch check**: before loading, the runner checks `ctl.load_batch` for the same `batch_id` with status `COMPLETE` or `WARNING`. If found, the run exits as `SKIPPED_DUPLICATE` unless `--force-rerun` is supplied by the load owner.
- **Normal rerun**: a forced rerun uses a new `load_run_id` with `attempt_no + 1`; upserts and aggregate rebuilds produce the same target state and sums for the same keys.
- **No duplicates**: `dim_customer`, `dim_item`, `fact_sales`, and audit tables are unique on their keys; `dim_date` is insert-only; the aggregate is delete-and-rebuild for affected dates.
- **Idempotency test**: running the same batch twice must leave row counts, key counts, and money sums unchanged.
- **Recovery**: a failed batch is retried with the same `--date`; the silver partition is unchanged and no failed partial rows remain in `mart`.

### 3.6 Rejected Rows

- The load is set-based and **all-or-nothing**: a row-level constraint violation aborts the whole transaction, so no partially loaded batch is accepted.
- On abort, the loader collects diagnostic rows by re-reading the staging data in a separate read-only pass and writes them to `ctl.load_rejection` and `data/rejected/load/dt=YYYY-MM-DD/load_rejections.parquet`.
- For a successful load, `records_rejected = 0`.
- For a failed attempt, `records_received = records_rejected + records_loaded` with `records_loaded = 0`; the rejected count is the number of offending rows, and the error code names the constraint or check.

---

## 4. Pre-Load Validation Checks

Pre-load checks confirm that the target and the handover are ready. Critical checks stop the load before any mart write; warnings are logged.

| Check | Name | Target | Purpose | Validation Criteria | Severity |
|-------|------|--------|---------|---------------------|----------|
| **PL-01** | Target connection | `mart` database | Ensure the load can start. | `SELECT 1` succeeds within 5 seconds over SSL. | Critical |
| **PL-02** | Write permissions | `mart`, `ctl` schemas | Ensure the loader can write and can use temp staging. | The current target user has USAGE on both schemas and INSERT/UPDATE/DELETE on target tables; temp table creation succeeds. Production uses the least-privilege `rentech_loader` role when provisioned. | Critical |
| **PL-03** | Target schema contract | All target tables | Prevent column/type errors. | All required schemas, tables, columns, PKs, FKs, and types match Section 2. | Critical |
| **PL-04** | Handover approved | `_validation.json`, `_manifest.json` | Load only approved data. | Both files exist; `_validation.json.status = APPROVED`; `_manifest.json.status = APPROVED`. | Critical |
| **PL-05** | Handover completeness | Silver partition | Ensure all required files arrived. | Seven Parquet files exist (5 core + 2 audit), plus 4 metadata JSON files; SHA-256 checksums match `_manifest.json.checksums`. | Critical |
| **PL-06** | Input counts match metadata | `_manifest.json.row_counts` | Detect missing or extra handover rows. | Parquet row count equals manifest count for every core and audit file. | Critical |
| **PL-07** | Batch identity | `_manifest.json` | Prevent loading the wrong date. | `batch_id` and `batch_date` are present; `batch_date` equals the requested `--date`. | Critical |
| **PL-08** | Duplicate batch | `ctl.load_batch` | Avoid loading the same batch twice. | No row with the same `batch_id` has status `COMPLETE` or `WARNING`, unless `--force-rerun` is set. | Critical |
| **PL-09** | Unknown members present | Three dimensions | Guarantee FK safety for late dimensions. | `dim_customer(0)`, `dim_item(0)`, and `dim_date(0)` exist. | Critical |
| **PL-10** | Storage capacity | Target database | Avoid a mid-load disk failure. | Projected database size after load is below 80% of the plan quota; `mart` free space is at least twice the input file size plus 100 MB. | Critical |
| **PL-11** | Target lock / busy check | `mart` tables, advisory lock | Avoid concurrent loads and blocked writes. | Load advisory lock is acquired; no blocking transaction older than 60 seconds on target tables. | Warning (retry) |
| **PL-12** | Preview cast check | Staging projection | Catch type/cast errors before writing. | Casting every staged column to the target type yields zero errors; money values are finite; NULLs only in allowed columns. | Critical |

Required considerations are covered: target connection and write permissions (PL-01, PL-02), tables and columns match the data contract (PL-03), handover status APPROVED (PL-04), input counts match the handover metadata (PL-05, PL-06), sufficient storage (PL-10), and duplicate batch detection (PL-08).

---

## 5. Post-Load Validation and Reconciliation

Post-load checks run **inside the same transaction**, before commit. If any Critical check fails, the load is rolled back and recorded as `REJECTED`.

| Check | Name | Target | Purpose | Validation Criteria | Severity |
|-------|------|--------|---------|---------------------|----------|
| **PO-01** | Record reconciliation | All loaded tables | Detect lost or extra records. | `records_received = records_inserted + records_updated + records_unchanged + records_rejected`; rejected = 0 for a committed load. | Critical |
| **PO-02** | Batch key presence | Dimensions, fact, audit | Confirm every handover key exists in the target. | For each table, all batch keys are present in `mart` after load. | Critical |
| **PO-03** | Row counts | Target tables | Confirm the expected volume was written. | Inserted + updated + unchanged equals the staged count; target counts are non-decreasing and match the expected batch contribution. | Critical |
| **PO-04** | Primary key uniqueness | All target tables | Prevent duplicate business rows. | Zero duplicate PKs; `transaction_id` and natural IDs unique. | Critical |
| **PO-05** | Referential integrity | `fact_sales`, aggregate | Prevent orphan facts and aggregates. | Zero orphans for customer, item, and all date FKs; unknown members resolve NULL keys. | Critical |
| **PO-06** | Required columns not null | Target tables | Data completeness. | Zero NULLs in NOT NULL columns and in keys used by reports. | Critical |
| **PO-07** | Amount reconciliation | `fact_sales` for batch keys | Confirm no value loss. | Source batch sums equal target sums for `rental_fee`, `payment_total`, `balance_due`, and `overpayment_amount`, each within 0.01. | Critical |
| **PO-08** | Ledger equation | `mart.fact_sales` (all rows) | Confirm fact amounts stay consistent. | `abs(rental_fee - (payment_total + balance_due - overpayment_amount)) <= 0.01` for every row. | Critical |
| **PO-09** | Aggregate reconciliation | `agg_daily_category_sales` | Confirm rebuilt aggregates match facts. | For every affected `date_key`, aggregate rows equal a fresh B-08 recomputation from `mart.fact_sales`; counts and amounts match within 0.01. | Critical |
| **PO-10** | Cancellation cleanup | `mart.fact_sales` | Prevent cancelled bookings from remaining revenue. | Zero `fact_sales` rows whose `transaction_id` is in the batch `excluded_sales`. | Critical |
| **PO-11** | Audit completeness | `excluded_sales`, `excluded_payments` | Preserve excluded rows for audit. | Audit counts match the handover counts and have unique `exclusion_id`. | Critical |
| **PO-12** | Plausibility | Whole batch | Detect unusual but valid loads. | Inserted + updated is within ±50% of the 30-day median for the table; zero-row batches and durations over 10 minutes are reported. | Warning |
| **PO-13** | Load log completeness | `ctl.load_batch`, `ctl.load_table_log` | Ensure the run can be traced. | One batch row and one table row per loaded table exist with counts and timestamps. | Critical |

**Reconciliation equation**

```
rows_received = rows_loaded + rows_rejected
rows_loaded   = rows_inserted + rows_updated + rows_unchanged
```

`rows_received` is the handover row count from `_manifest.json`/Parquet. A rejected batch has `rows_loaded = 0` and all rejected offense counts in `ctl.load_rejection`. The aggregate table is a derived rebuild; its reconciliation is PO-09 (affected date keys and recomputed measures), not a row-for-row copy of the batch aggregate file.

**Scope limitation**: no new cleaning or business transformations are performed here. Any inconsistency is reported and handled by the Section 8 rules. If data is wrong, Stage 1 or Stage 2 must be corrected and the batch re-run; Stage 3 never edits business values.

---

## 6. Load Metadata and Log Specification

### 6.1 Control Tables

| Table | Purpose |
|-------|---------|
| `ctl.load_batch` | One row per load attempt: run identity, linked transformation run, batch, window, status, duration, counts, pre/post validation results, error, code version, attempt number, publication state. |
| `ctl.load_table_log` | One row per table per attempt: load type, start/end, duration, received/inserted/updated/unchanged/rejected counts, status, error. |
| `ctl.load_rejection` | One row per rejected row from a failed attempt: source table, source key, rule/check ID, reason, raw record (JSONB), timestamp. |

### 6.2 Log Fields

| Field | Purpose | Example |
|-------|---------|---------|
| `load_run_id` | Unique ID of the load attempt. | `LOAD_20261018_0100` |
| `transformation_run_id` | Links to the Stage 2 run. | `TRN_20261018_0030` |
| `batch_id` | Batch being loaded. | `BATCH_20261018` |
| `batch_window` | Window declared by the handover. | `full_snapshot` (current demo) or a date range |
| `table_name` | Target table. | `mart.fact_sales` |
| `load_type` | Write path recorded by the loader. | `INCREMENTAL` / `INCREMENTAL_REBUILD` |
| `load_start_ts` | Table load start (UTC). | `2026-10-18 01:00:12+08` |
| `load_end_ts` | Table load end (UTC). | `2026-10-18 01:00:19+08` |
| `load_duration_sec` | Elapsed time. | `7` |
| `records_received` | Rows handed over for the table. | `109` |
| `records_inserted` | New rows. | `94` |
| `records_updated` | Changed existing rows. | `15` |
| `records_unchanged` | Matched rows with no changes. | `0` |
| `records_rejected` | Rows that could not be written. | `0` |
| `status` | Result. | `COMPLETE` / `WARNING` / `REJECTED` / `SKIPPED_DUPLICATE` |
| `pre_load_result` | Pre-load checks. | `PASS` |
| `post_load_result` | Post-load checks. | `PASS` |
| `error_code` | Failure category. | `FK_VIOLATION` or `NULL` |
| `error_message` | Short diagnostic. | `fact_sales.customer_key=123 missing` or `NULL` |
| `load_code_version` | Loader version. | `load-v1.0.0` |
| `attempt_no` | Attempt number for the batch. | `1` |
| `target_schema` | Schema written. | `mart` |

### 6.3 Log Files

- **Per-run log**: `data/logs/load_YYYY-MM-DD.log`
- **Run summary**: `data/logs/load_YYYY-MM-DD.json` (mirrors the committed `ctl.load_batch` row)
- **Format**: `timestamp | LEVEL | logger | message`, matching Stage 1 and Stage 2, e.g. `2026-10-18 01:00:12,104 | INFO | rentech.load | Copied fact_sales to staging: 109 rows`.
- **Levels**: INFO for normal flow, WARNING for non-critical check failures and retries, ERROR for rejection or connection failure.

### 6.4 How Metadata and Logs Are Used

| Use Case | How |
|----------|-----|
| **Monitoring** | Morning check: `load_YYYY-MM-DD.log` exists, `ctl.load_batch.status = COMPLETE`, and post-load result is `PASS`. |
| **Troubleshooting** | `ctl.load_table_log` identifies the failing table and check; `ctl.load_rejection` and the log contain the offending keys and error code. |
| **Auditing** | `ctl.load_batch` permanently records who/which run loaded each batch, its source transformation run, row counts, and validation results. |
| **Lineage** | `load_run_id → transformation_run_id → batch_id` links every mart row's `load_batch_id` back to the silver partition and the source extraction window. |
| **Recovery** | A failed batch leaves no partial rows; rerun with the same `batch_id` after fixing the cause. `attempt_no` preserves retry history. |

---

## 7. Log Retention, Rejected Data, and Access

| Item | Rule |
|------|------|
| **Retention period** | At least **12 months** for load logs, control-table records, rejected rows, silver handovers, and database backups. Covers one school year, seasonal peaks, and defense re-checks. |
| **Storage location** | File logs in `data/logs/`; control/audit rows in `ctl.*`; rejected data in `data/rejected/load/dt=YYYY-MM-DD/` and `ctl.load_rejection`; backups in secure project storage outside the repository. |
| **Rejected record location** | `data/rejected/load/dt=YYYY-MM-DD/load_rejections.parquet` plus `ctl.load_rejection`, with full raw record, source key, check/rule ID, and batch ID. |
| **Access permissions** | When provisioned, `rentech_loader` can write `mart`/`ctl` and read the silver handover; `rentech_analyst` can read `mart` (including `mart.v_daily_category_sales`) but not write; `rentech_admin` (team lead) owns DDL, retention, and deletion. The current demo connects as the target owner (`postgres`). Only authorized operators run the loader. Passwords and connection strings never appear in logs, docs, or control tables; `.env` is never shared or committed. |
| **Archiving** | File logs older than 90 days are zipped monthly to `data/logs/archive/load_YYYY-MM.zip`. Control tables stay queryable for the full 12 months. A `pg_dump` of `mart` and `ctl` is taken before major loads, demos, and schema changes. |
| **Deletion rules** | Nothing is deleted before the retention period or while needed for troubleshooting, auditing, or recovery. Deletion requires lead approval, proof that final reports/backups exist, and a recorded operator action. |
| **Operational vs audit records** | Daily file logs and table timings are operational. `ctl.load_batch`, `ctl.load_table_log`, `ctl.load_rejection`, mart rows, and backups are audit records with the same 12-month minimum. |
| **Backup / snapshot** | `pg_dump --schema=mart --schema=ctl` before a major load; restore is tested before defense. |

---

## 8. Load Acceptance, Rollback, and Completion Rules

### 8.1 Status Values

| Status | Meaning |
|--------|---------|
| `COMPLETE` | All Critical checks passed; batch committed and published. |
| `WARNING` | Batch committed but one or more non-critical checks failed; publication held for manual review. |
| `REJECTED` | A Critical check failed or the batch failed after retries; transaction rolled back. |
| `SKIPPED_DUPLICATE` | Batch already loaded; no write performed. |

### 8.2 Automatic Approval

The batch is marked `COMPLETE` automatically only when:

1. All Critical pre-load checks (PL-01 to PL-10, PL-12) pass.
2. All Critical post-load checks (PO-01 to PO-11, PO-13) pass.
3. Record reconciliation and amount reconciliation match exactly (within 0.01 for money).
4. The transaction commits successfully and control rows are written.

### 8.3 Manual Review

The batch is marked `WARNING` and held for review when only non-critical items fail, for example:

- PO-12 plausibility warning (volume outside the ±50% median band).
- A zero-row dimension or audit table in an otherwise valid batch.
- A run that took longer than 10 minutes but still passed all checks.
- A lock retry succeeded after a delay.

The data stays committed, but publication is held: dashboards and downstream notifications are not refreshed until the data owner or team lead records approval in `ctl.load_batch`. The reviewer checks the reason, confirms the amounts, and sets `published_at`. The current Lab 5 Streamlit dashboard reads the latest mart state directly and displays the batch status; it does not yet enforce `published_at` as a visual gate, so check the sidebar status before using the figures.

### 8.4 Rejection, Retry, and Notification

| Condition | Action |
|-----------|--------|
| Connection failure, timeout, or lock timeout | Roll back; retry up to **3 attempts**, waiting **15 minutes** between attempts. |
| Schema mismatch, unapproved handover, missing input, duplicate key, FK violation, reconciliation mismatch, or any other data/contract error | Do **not** retry automatically; roll back, mark `REJECTED`, and notify the data owner and team lead. |
| Failure after 3 transient attempts | Stop, mark `REJECTED`, notify the data owner and team lead; the same batch can be rerun manually after the fix. |

On rejection the loader writes a diagnostic row to `ctl.load_rejection`, a per-run log, and the summary JSON. Notifications are sent by the operator or a configured project alert (email/chat). The silver partition is not modified; recovery uses `--date` with the same batch after the cause is fixed.

### 8.5 Completion and Handover

When a batch completes:

- `ctl.load_batch` records final status, counts, timestamps, and `load_code_version`.
- `ctl.load_batch` and `ctl.load_table_log` expose the latest batch and per-table status for dashboards.
- The run summary JSON and log are written.
- The data owner is notified that new data is available; downstream BI/forecasting refreshes only for `COMPLETE` batches.
- The next batch can start on the following schedule.

### 8.6 Decision Rules

| Overall Condition | Acceptance Decision | Pipeline Action |
|-------------------|---------------------|-----------------|
| All Critical checks PASS and reconciliation matches | `COMPLETE` | Commit, mark published, notify data owner |
| Only non-critical WARNINGs | `WARNING` | Commit, hold publication, notify data owner for manual review |
| Any Critical check FAIL | `REJECTED` | Roll back; retry only transient errors; notify owner/lead |
| Batch already loaded with `COMPLETE` | `SKIPPED_DUPLICATE` | Exit without writing; log the duplicate check |

### 8.7 Validation Summary Example

| Validation Summary | Result |
|--------------------|--------|
| dim_customer load | PASS |
| dim_item load | PASS |
| dim_date load | PASS |
| fact_sales load | PASS |
| agg_daily_category_sales rebuild | PASS |
| excluded_sales / excluded_payments | PASS |
| Overall Load | COMPLETE |

---

## 9. Common Load Problems and Mitigation

| Problem | Possible Cause | Impact on Load | Mitigation |
|---------|----------------|----------------|------------|
| **Duplicate facts after a rerun** | Batch loaded twice without idempotent keys | Inflated rental and revenue totals | Upsert on `sales_key`; duplicate-batch check PL-08; aggregate rebuild; idempotency test. |
| **Foreign key violation on facts** | Customer/item not present in the current partition; NULL dimension key | Load fails or orphan facts | Map NULL keys to unknown member `0`; seed unknown rows; run PO-05 before commit. |
| **Incremental aggregate understates totals** | Batch-local aggregate loaded directly over historical dates | Dashboard revenue too low | Rebuild affected `date_key` values from `mart.fact_sales`; PO-09 compares against recomputation. |
| **Cancelled booking still counted as revenue** | A previously loaded fact is not removed when the booking is cancelled later | Overstated revenue | Delete facts whose `transaction_id` is in the batch `excluded_sales`; PO-10 checks zero remaining. |
| **Partial load after a crash** | No transaction control or connection drop | Inconsistent target data | One transaction, `ON COMMIT DROP` staging, automatic rollback; no per-table commit. |
| **Target locked by reporting users** | Load overlaps business hours or a long dashboard query | Timeout / failed batch | Schedule at 01:00; set `lock_timeout`; retry transient lock errors; use the least-privilege `rentech_loader` role when provisioned (the current demo uses the target owner). |
| **COPY / type cast failure** | Float/decimal or timestamp mismatch, unexpected NULL | Batch rejected before write | Explicit staging casts (PL-12); contract check PL-03; reject and report the offending column. |
| **Schema drift in the handover** | Stage 2 adds/renames a column or changes a type | Wrong data or load failure | Compare Parquet and manifest contract before load; reject the batch; update DDL and this document together. |
| **Database quota or disk exhaustion** | Supabase plan storage limit; growing Parquet and mart data | Mid-load failure or paused project | PL-10 storage check; 12-month retention; archive logs and old backups; `pg_dump` before major loads. |
| **Load runs too long** | Row-by-row inserts or a large date rebuild | Delayed reporting | Use `COPY` + set-based upsert; rebuild only affected dates; index only required columns; warn over 10 minutes. |
| **Duplicate batch conflict** | Scheduler and a manual run start together | Double write or lock error | Advisory lock; duplicate-batch check; one loader process; manual runs must not overlap the schedule. |
| **Time-zone drift in dates** | Re-converting Manila dates during load | Wrong date keys and aggregates | Load dates exactly as handed over; business dates are already Asia/Manila; only timestamps are UTC `TIMESTAMPTZ`. |
| **Empty or stale date dimension** | Batch has future due dates outside `dim_date` | FK failure | Stage 2 covers all event dates; PL-12/PO-05 detect gaps; insert date rows before facts. |

---

## Expected Output

The documentation describes the implemented load process and provides sufficient information for a team member to understand, validate, monitor, and maintain the load stage. The loaded data is validated, reconciled with the transformed input, and logged so that every batch can be traced, audited, and recovered. New extraction or transformation logic is not added in this stage.

Implemented deliverables for the completed lab:

1. `mart` and `ctl` schemas with tables, keys, constraints, indexes, unknown members, and the `mart.v_daily_category_sales` view.
2. A loader that loads approved silver Parquet with a single transactional, idempotent batch process.
3. Pre-load and post-load validation with clear pass/fail evidence.
4. Control tables, logs, and a run summary for every batch.
5. A repeatable demo batch with a validation summary and a rollback/idempotency test.

---

