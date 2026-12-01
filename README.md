# RenTech Pipeline (Stages 1-3: Extraction, Transformation, Load)

Stages 1-3 of **RenTech: Rental Management System with Demand Forecasting for Mylene's Boutique** (single store, Balayan, Batangas).

Pipeline name: `rentech-nightly-rental-mart`. Batch only, nightly in Asia/Manila. Stage 1 reads Supabase Postgres incrementally when a watermark exists (full extract otherwise) and stages dated bronze Parquet. Stage 2 reads bronze, applies cleaning/standardization/business rules, and writes silver Parquet. Stage 3 loads an approved silver partition into the Supabase `mart` and `ctl` schemas.

```
Supabase source
  -> Stage 1 Extract (psycopg3/SQLAlchemy) -> data/raw/dt=YYYY-MM-DD/*.parquet -> V1-V7
  -> Stage 2 Transform (Polars) -> data/transformed/dt=YYYY-MM-DD/*.parquet -> V1-V24
  -> Stage 3 Load (psycopg3) -> Supabase mart/ctl -> PL-01..PL-12 / PO-01..PO-13
```

| Stage | Suggested time (Asia/Manila) | Input | Output |
|-------|------------------------------|-------|--------|
| Extraction | 00:00 | Supabase source tables | `data/raw/dt=YYYY-MM-DD/` |
| Transformation | 00:30 | Bronze Parquet | `data/transformed/dt=YYYY-MM-DD/` |
| Load | 01:00 | Approved silver partition | Supabase `mart` + `ctl` |

## Architecture Overview

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────────┐
│  Supabase       │     │  Stage 1:        │     │  data/raw/          │
│  PostgreSQL     │────▶│  Extract         │────▶│  dt=YYYY-MM-DD/     │
│  (Source)       │     │  (Bronze)        │     │  4 Parquet files    │
└─────────────────┘     └──────────────────┘     │  _counts.json       │
                               │                  └─────────────────────┘
                               ▼
                        ┌──────────────────┐
                        │  Validate V1-V7  │
                        └────────┬─────────┘
                                 ▼
                        ┌──────────────────┐     ┌─────────────────────┐
                        │  Stage 2:        │────▶│  data/transformed/  │
                        │  Transform       │     │  dt=YYYY-MM-DD/     │
                        │  (Silver)        │     │  5 core Parquet     │
                        └────────┬─────────┘     │  audit/             │
                                 │               │  _manifest.json     │
                                 ▼               │  _validation.json   │
                        ┌──────────────────┐     └─────────────────────┘
                        │  Validate V1-V24 │
                        └────────┬─────────┘
                                 ▼
                        ┌──────────────────┐     ┌─────────────────────┐
                        │  Stage 3:        │────▶│  Supabase           │
                        │  Load            │     │  mart + ctl         │
                        │  (Transactional) │     │  (PostgreSQL)       │
                        └──────────────────┘     └─────────────────────┘
```

## Layout

```
pipeline/
  config.py               # TABLES map + settings (single source of truth)
  extract.py              # connection, watermark, extract, stage_raw, sample data
  validate_extract.py     # extraction checks V1-V7
  run_extract.py          # logging, CLI, nightly scheduler (Stage 1)
  transform.py            # cleaning, standardization, business rules (Stage 2)
  validate_transform.py   # transformation checks V1-V24 (Stage 2)
  run_transform.py        # logging, CLI (Stage 2)
  load.py                 # handover loading, transactional mart writes, control tables
  validate_load.py        # pre-load PL-01..PL-12 and post-load PO-01..PO-13 checks
  run_load.py             # logging, CLI, retries, nightly scheduler (Stage 3)

db/ddl/
  001_mart_schema.sql     # mart dimensions, fact, aggregate, audit, reporting view
  002_seed_unknown_members.sql
  003_ctl_schema.sql      # ctl.load_batch, ctl.load_table_log, ctl.load_rejection

scripts/
  apply_schema.py         # applies db/ddl/*.sql to TARGET_DATABASE_URL

tests/
  load_test_support.py    # synthetic approved handover, test DB setup/teardown
  test_load_idempotency.py
  test_load_rollback.py
  test_load_unknown_members.py

data/
  raw/dt=YYYY-MM-DD/*.parquet           # bronze: 4 files per run (Stage 1)
  transformed/dt=YYYY-MM-DD/*.parquet   # silver: 5 tables + metadata (Stage 2)
  transformed/dt=YYYY-MM-DD/audit/      # excluded_sales, excluded_payments
  quarantine/transform/dt=YYYY-MM-DD/   # quarantined transactions and payments
  rejected/load/dt=YYYY-MM-DD/          # rejected Stage 3 handover diagnostics
  logs/pipeline_YYYY-MM-DD.log          # Stage 1 per-run log
  logs/load_YYYY-MM-DD.log              # Stage 3 per-run log
  logs/load_YYYY-MM-DD.json             # Stage 3 summary
  state/last_run.json                   # incremental watermark
logs/
  transform.log                         # Stage 2 log
```

## Data Model (Silver Layer)

### Dimension Tables

| Table | Primary Key | Description |
|-------|-------------|-------------|
| `dim_customer` | `customer_key` | Customer master with normalized name, phone, address, preferences |
| `dim_item` | `item_key` | Inventory items with standardized category, pricing, sale flags |
| `dim_date` | `date_key` | Calendar dimension (YYYYMMDD), ISO week, holidays, weekends |

### Fact Table

| Table | Primary Key | Description |
|-------|-------------|-------------|
| `fact_sales` | `sales_key` | Rental transactions with payment reconciliation, overdue tracking, balance |

### Aggregate Table

| Table | Primary Key | Description |
|-------|-------------|-------------|
| `agg_daily_category_sales` | (`date_key`, `category_key`) | Daily revenue/volume by category |

## Target Mart (Stage 3)

Stage 3 writes only to the `mart` and `ctl` schemas. The `public` shop schema and the source database are never modified.

| Table | Key | Purpose |
|-------|-----|---------|
| `mart.dim_customer` | `customer_key` | Loaded customer dimension |
| `mart.dim_item` | `item_key` | Loaded item dimension |
| `mart.dim_date` | `date_key` | Loaded calendar dimension |
| `mart.fact_sales` | `sales_key` | Loaded rental facts with FK and ledger constraints |
| `mart.agg_daily_category_sales` | (`date_key`, `category_key`) | Daily category aggregate rebuilt from loaded facts |
| `mart.excluded_sales` | `exclusion_id` | Cancelled/excluded sales audit rows |
| `mart.excluded_payments` | `exclusion_id` | Payments attached to excluded sales |
| `ctl.load_batch` | `load_run_id` | One row per load attempt; status and run counts |
| `ctl.load_table_log` | `load_table_id` | Per-table load statistics |
| `ctl.load_rejection` | `rejection_id` | Rejection diagnostics for failed attempts |

Unknown dimension members use key `0`: `dim_customer(0)`, `dim_item(0)`, and `dim_date(0)`. Missing customer/item references are mapped to the unknown member instead of rejecting the fact, preserving revenue and making the gap visible.

Views:

- `mart.v_daily_category_sales`: aggregate joined to calendar dates.

Load status is queried from `ctl.load_batch` and `ctl.load_table_log`; `mart.v_load_status` is not created by the current DDL.

## Business Rules (Stage 2)

### Data Quality Rules (Quarantine - C-xx)

| Rule | Code | Description |
|------|------|-------------|
| Invalid return date | C-11 | `returnDate < rentalDate` -> quarantine |
| Duplicate transaction | C-12 | Same `(customerId, itemId, rentalDate)` -> keep latest `updatedAt` |
| Invalid parent transaction | C-16 | Payment references non-existent/quarantined transaction -> quarantine |

### Business Exclusion Rules (Audit - B-xx)

| Rule | Code | Description |
|------|------|-------------|
| Cancelled transaction | B-07 | Status = CANCELLED -> exclude from fact, audit with payments |

### Standardization

- **Names**: Title case, trimmed
- **Phones**: PH format (+639xxxxxxxxx)
- **Addresses**: Trimmed, `UNKNOWN` if empty
- **Categories**: `Gown`, `Barong`, `Suit`, `Costume`, `Filipiniana`; unknown values -> `Other`
- **Payment status**: COMPLETED / PENDING / FAILED / REFUNDED / UNKNOWN
- **Payment method**: CASH / GCASH / MAYA / CARD / BANK_TRANSFER / OTHER
- **Transaction status**: ACTIVE / RETURNED / OVERDUE / RESERVED / CANCELLED / UNKNOWN
- **Item status**: AVAILABLE / RENTED / MAINTENANCE / DELETED / UNKNOWN

### Derived Metrics (`fact_sales`)

- `balance_due = max(rental_fee - payment_total, 0)`
- `overpayment_amount = max(payment_total - rental_fee, 0)`
- `ledger_mismatch = |source_balance - balance_due| > 0.01`
- `overdue_days` calculated from due/return dates
- `is_future_booking = rental_date > batch_date`

## Validation Checks

### Stage 1 (Extraction)

V1-V3 are pre-staging guards; V4-V7 validate the staged files.

| Check | Description |
|-------|-------------|
| V1 | Source connection succeeds |
| V2-V3 | Required tables/columns are available; explicit SELECT fails fast on schema drift |
| V4 | Required primary/foreign identifier columns exist and contain no NULLs |
| V5 | Duplicate primary keys are reported as warnings (Transform dedupes) |
| V6 | Row-count drop versus the prior partition is reported as a warning |
| V7 | All four bronze files exist and on-disk row counts match the in-memory frames |

### Stage 2 (Transformation)

| Check | Description |
|-------|-------------|
| V1-V5 | Silver files exist |
| V6-V10 | Row counts > 0 |
| V11-V15 | Primary key uniqueness |
| V16-V20 | Foreign key integrity |
| V21 | Payment reconciliation (fee = payment + balance - overpayment) |
| V22 | Future bookings retained |
| V23 | Business exclusion rate <= 15% |
| V24 | Quarantine rate <= 1% |

### Stage 3 (Load)

Pre-load checks:

| Check | Description |
|-------|-------------|
| PL-01..PL-03 | Target connection, write permissions, and target schema contract |
| PL-04..PL-07 | Handover approved, complete, count-matched, and the correct batch identity |
| PL-08..PL-10 | Duplicate batch, unknown members present, and storage capacity |
| PL-11..PL-12 | Load lock/busy check and preview cast check |

Post-load checks:

| Check | Description |
|-------|-------------|
| PO-01..PO-03 | Record reconciliation, batch key presence, and target row counts |
| PO-04..PO-06 | Primary keys, foreign keys, and required non-null columns |
| PO-07..PO-08 | Amount reconciliation and the ledger equation |
| PO-09..PO-11 | Aggregate reconciliation, cancellation cleanup, and audit completeness |
| PO-12..PO-13 | Plausibility warning and control-table log completeness |

A critical pre-load failure rejects the batch before writing. A critical post-load failure rolls back the entire transaction. Duplicate completed batches are skipped unless `--force-rerun` is supplied. Transient database failures are retried up to 3 attempts with a 900-second wait by default.

## Setup

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env   # fill in source and target connection strings
```

Apply the Stage 3 DDL before the first load:

```powershell
python scripts/apply_schema.py
```

`apply_schema.py` reads `TARGET_DATABASE_URL` (or accepts `--target-url`) and applies `db/ddl/001` through `003` in order. Use a direct target session on port `5432`; do not use the transaction pooler for DDL or loads. The DDL optionally grants privileges when the `rentech_loader` and `rentech_analyst` roles already exist; role creation and secret management happen outside this repository.

**Environment Variables:**

| Variable | Purpose |
|----------|---------|
| `DATABASE_URL` / `DIRECT_URL` | Stage 1 source database |
| `TARGET_DATABASE_URL` | Stage 3 target database; direct session, SSL required |
| `RENTECH_DATA_DIR` | Override the `data/` root (default: `./data`) |
| `DB_POOL_SIZE` | Pooled source connections (default: 5) |
| `DB_MAX_OVERFLOW` | Source burst connections (default: 10) |
| `DB_SSLMODE` | Source SSL mode (default: `require`) |
| `DB_CONNECT_TIMEOUT` | Source connection timeout in seconds (default: 10) |
| `RENTECH_TARGET_SSLMODE` | Target SSL mode (default: `require`) |
| `RENTECH_LOAD_LOCK_TIMEOUT_MS` | Target lock timeout (default: 15000) |
| `RENTECH_LOAD_STATEMENT_TIMEOUT_MS` | Target statement timeout (default: 900000) |
| `RENTECH_LOAD_MAX_ATTEMPTS` | Transient-failure retry attempts (default: 3) |
| `RENTECH_LOAD_RETRY_WAIT_SEC` | Wait between retries (default: 900) |
| `RENTECH_DB_QUOTA_BYTES` | Optional database quota for PL-10; `0` disables the quota check |

Stage 2 needs no target database; it reads `data/raw/` and writes `data/transformed/`.

## Run Commands

### Stage 1: Extraction

```powershell
# File-only demo, no DB (defense demo)
python -m pipeline.run_extract --demo --date 2026-09-15

# Live nightly extract (needs DATABASE_URL)
python -m pipeline.run_extract

# Specific date
python -m pipeline.run_extract --date 2026-10-18

# Nightly scheduler (00:00 Asia/Manila)
python -m pipeline.run_extract --schedule
```

### Stage 2: Transformation

```powershell
# Transform bronze to silver Parquet
python -m pipeline.run_transform --date 2026-10-18

# Validation only (no re-transform)
python -m pipeline.run_transform --date 2026-10-18 --validate-only
```

`run_transform` does not have a built-in scheduler. Run it after extraction, for example from Windows Task Scheduler at 00:30 Asia/Manila.

### Stage 3: Load

```powershell
# Readiness/handover validation only; no mart writes
python -m pipeline.run_load --date 2026-10-18 --validate-only

# Load the approved silver partition
python -m pipeline.run_load --date 2026-10-18

# Re-run a batch already marked COMPLETE/WARNING
python -m pipeline.run_load --date 2026-10-18 --force-rerun

# Nightly scheduler (01:00 Asia/Manila)
python -m pipeline.run_load --schedule
```

Use `--target-url` to override `TARGET_DATABASE_URL` for a single run. A successful load returns `0`; a rejected load returns `1`; a busy/invalid target returns `2`.

### Stage 3: Dashboard

The Streamlit dashboard in `rentech-streamlit/` is a read-only reporter over the target `mart` and `ctl` schemas.

```powershell
cd rentech-streamlit
python -m pip install -r requirements.txt
python -m streamlit run app.py
```

Open http://localhost:8501. The app reads `TARGET_DATABASE_URL` from the repository root `.env` and issues SELECT queries only. Use `python -m streamlit` if `streamlit` is not on PATH. The sidebar shows the latest batch and status; the ETL tab shows batch history, per-table loads, checks, and rejection diagnostics. The dashboard displays the latest committed mart state, including WARNING batches, so check the batch status before using the figures.

## Output Artifacts (Stage 2 Silver)

### Core Tables

- `dim_customer.parquet` - 30+ columns including normalized fields
- `dim_item.parquet` - standardized categories, effective pricing, sale flags
- `dim_date.parquet` - full calendar covering all event dates in the batch
- `fact_sales.parquet` - rental transactions with full reconciliation
- `agg_daily_category_sales.parquet` - daily rollups by category

### Metadata

| File | Purpose |
|------|---------|
| `_manifest.json` | Run manifest: counts, checksums, amounts, status |
| `_reconciliation.json` | Input/output/quarantine/audit row balances |
| `_rules_applied.json` | Rules triggered with examples |
| `_validation.json` | Validation report (V1-V24) |

### Audit & Quarantine

- `audit/excluded_sales.parquet` - cancelled transactions (B-07)
- `audit/excluded_payments.parquet` - payments on cancelled transactions
- `data/quarantine/transform/dt=.../quarantine_transactions.parquet` - C-11, C-12
- `data/quarantine/transform/dt=.../quarantine_payments.parquet` - C-16
- `data/rejected/load/dt=.../load_rejections.parquet` - rejected Stage 3 handovers

## Testing

The load suite uses a disposable PostgreSQL database. It creates and drops the `mart` and `ctl` schemas, so never point it at a real target.

```powershell
$env:RENTECH_TEST_DATABASE_URL='postgresql://postgres:postgres@localhost:5433/postgres?sslmode=disable'
$env:RENTECH_RUN_LOAD_TESTS='1'
python -m unittest discover -s tests -t . -v
```

Without `RENTECH_TEST_DATABASE_URL` and `RENTECH_RUN_LOAD_TESTS=1`, the integration tests are skipped. The suite covers handover validation, idempotent reruns, duplicate-batch skipping, rollback/recovery, unknown-member mapping, and control-table logging.

## Scheduling

| Stage | Cron (Asia/Manila) | Command |
|-------|-------------------|---------|
| Extract | `0 0 * * *` | `python -m pipeline.run_extract --schedule` |
| Transform | `30 0 * * *` | External scheduler: `python -m pipeline.run_transform --date YYYY-MM-DD` |
| Load | `0 1 * * *` | `python -m pipeline.run_load --schedule` |

The extraction and load runners use APScheduler with timezone-aware scheduling and run forever until interrupted. Stage 2 must be invoked by an external scheduler or manually.

## Sample Log Output

### Stage 1 (`--demo`, seed=42)

```text
2026-09-16 17:27:21,703 | INFO    | rentech.extract | === RenTech nightly extract dt=2026-09-16 (mode=demo) ===
2026-09-16 17:27:21,705 | INFO    | rentech.extract | Staged raw profiles: 30 rows -> data\raw\dt=2026-09-16\profiles.parquet
2026-09-16 17:27:21,709 | INFO    | rentech.extract | Staged raw inventory_items: 25 rows -> data\raw\dt=2026-09-16\inventory_items.parquet
2026-09-16 17:27:21,712 | INFO    | rentech.extract | Staged raw transactions: 122 rows -> data\raw\dt=2026-09-16\transactions.parquet
2026-09-16 17:27:21,713 | INFO    | rentech.extract | Staged raw payments: 132 rows -> data\raw\dt=2026-09-16\payments.parquet
2026-09-16 17:27:21,713 | INFO    | rentech.extract | Raw bronze staged: data\raw\dt=2026-09-16 (309 rows total)
2026-09-16 17:27:21,714 | INFO    | pipeline.validate_extract | All extraction checks PASS (4 tables, 309 rows)
2026-09-16 17:27:21,714 | INFO    | rentech.extract | === Extract SUCCESS dt=2026-09-16 raw=data\raw\dt=2026-09-16 rows=309 status=APPROVED log=data\logs\pipeline_2026-09-16.log ===
```

### Stage 2

```text
2026-10-27 22:08:56,811 | INFO    | rentech.transform | Read bronze profiles: 30 rows
2026-10-27 22:08:56,813 | INFO    | rentech.transform | Read bronze inventory_items: 25 rows
2026-10-27 22:08:56,816 | INFO    | rentech.transform | Read bronze transactions: 122 rows
2026-10-27 22:08:56,820 | INFO    | rentech.transform | Read bronze payments: 132 rows
2026-10-27 22:08:56,871 | INFO    | rentech.transform | Transformation complete: {'dim_customer': 30, 'dim_item': 25, 'dim_date': 119, 'fact_sales': 119, 'agg_daily_category_sales': 108, 'quarantine_quarantine_transactions': 3, 'quarantine_quarantine_payments': 5, 'audit_excluded_sales': 0, 'audit_excluded_payments': 0}
2026-10-27 22:08:56,871 | INFO    | rentech.run_transform | Output partition: data\transformed\dt=2026-09-15
2026-10-27 22:08:56,894 | INFO    | rentech.run_transform | Validation APPROVED (24/24 PASS)
```

## Constraints

- Batch only; no Pandas, no Spark/Airflow/Kafka
- Single machine execution
- Read-only on source shop tables; Stage 3 writes only to `mart` and `ctl`
- Stage 1 has no transformation logic
- All timestamps in UTC; business dates in Asia/Manila (UTC+8)
- DDL is applied by the schema owner; the loader role must not own the target tables

## Troubleshooting

| Issue | Resolution |
|-------|------------|
| `FileNotFoundError: Bronze partition not found` | Run Stage 1 first for the date, or check `data/raw/dt=YYYY-MM-DD/` |
| `FK fact_sales.due_date_key -> dim_date.date_key` FAIL | Ensure `dim_date` spans all `dueDate` values (fixed in `transform.py`) |
| Quarantine rate > 1% | Check `_rules_applied.json` for C-11/C-12/C-16 patterns |
| Business exclusion rate > 15% | Review cancelled transaction volume in source |
| Validation REJECTED | Check `_validation.json` for failing check IDs |
| `TARGET_DATABASE_URL is not set` | Set the direct target URL in `.env`, or pass `--target-url` |
| PL-01 target connection FAIL | Use the direct session on port `5432`, verify SSL, network access, and credentials |
| PL-03 target schema contract FAIL | Run `python scripts/apply_schema.py` against the target |
| PL-04 handover approved FAIL | Load only a partition with `_validation.json` and `_manifest.json` status `APPROVED` |
| PL-08 duplicate batch | The batch already completed; use `--force-rerun` only when a safe rerun is intended |
| Integration tests skipped | Set both `RENTECH_TEST_DATABASE_URL` and `RENTECH_RUN_LOAD_TESTS=1` |
| Load tests fail to connect | Provide a disposable PostgreSQL database; the suite drops and recreates `mart` and `ctl` |

## Requirements

- Python 3.11+
- `psycopg3`, `SQLAlchemy`, `polars`, `pyarrow`, `APScheduler`, `python-dotenv`
- See `requirements.txt` for pinned versions
