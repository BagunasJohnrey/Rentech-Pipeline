# RenTech Pipeline - Validation Test Suite

Test datasets and tooling to exercise all 24 transformation validations (V1-V24) and 4 extraction validations (V4-V7).

Run all commands from the repository root.

## Quick Start

```bash
# Generate all test data and run full validation demo
python demo/validation/demo_validation.py

# Or step by step:
python demo/validation/test_validation_data.py all      # Synthetic partitions (2026-09-20, 21, 22)
python demo/validation/create_test_db.py all            # SQLite DB + Parquet export (2026-09-30)
python -m pipeline.run_transform --date 2026-09-30
python -m pipeline.validate_transform --date 2026-09-30
```

## Test Partitions

| Partition | Description | Expected Failures |
|-----------|-------------|-------------------|
| `2026-09-20` | Comprehensive: 114 txns, 190 payments, edge cases | V16, V17 (FK orphans) |
| `2026-09-21` | Minimal failing: 4 txns, orphan FKs | V16, V17 |
| `2026-09-22` | Extract validation: null PK/FKs | V4 REJECTED, V6 WARNINGS |
| `2026-09-30` | SQLite export: 110 txns, 143 payments | V16, V17, V23 (19.4% exclusion) |

## Validation Coverage

### Transform (V1-V24)
- **V1-V5**: File existence & row counts
- **V6-V10**: Non-empty tables
- **V11-V15**: Primary key uniqueness
- **V16-V20**: Foreign key integrity (customer, item, date)
- **V21**: Payment reconciliation (fee = payment + balance - overpayment)
- **V22**: Future bookings retained
- **V23**: Business exclusion rate ≤ 15%
- **V24**: Quarantine rate ≤ 1%

### Extract (V4-V7)
- **V4**: Required IDs not null (REJECTED if null)
- **V5**: Duplicate PK warning
- **V6**: Row count vs prior run (>50% drop = WARNING)
- **V7**: File completeness

## Files

| File | Purpose |
|------|---------|
| `demo/validation/test_validation_data.py` | Synthetic test data generator |
| `demo/validation/create_test_db.py` | SQLite DB + Parquet exporter |
| `demo/validation/demo_validation.py` | One-click demo runner |
| `data/test_rentech.db` | Main test database (110KB) |
| `data/test_rentech_extract.db` | Null-ID test database (37KB) |
| `data/raw/dt=2026-09-30/` | Pipeline-ready Parquet partition |

## View Results

```bash
# Transform validation report
cat data/transformed/dt=2026-09-30/_validation.json | jq '.checks[] | select(.status=="FAIL")'

# Extract validation
python -c "
from pipeline.validate_extract import validate_extraction
import polars as pl, sqlite3
conn = sqlite3.connect('data/test_rentech_extract.db')
frames = {t: pl.read_database(f'SELECT * FROM {t}', conn) for t in ['profiles','inventory_items','transactions','payments']}
# ... rename columns to camelCase ...
result = validate_extraction(frames, 'data/raw/dt=2026-09-22')
print(result.status, result.errors)
"
```

## Edge Cases Tested

- Cancelled transactions (B-07 exclusion)
- Future bookings (V22)
- Negative rental fee
- returnDate < rentalDate (C-11 quarantine)
- Duplicate natural keys (C-12 quarantine)
- Orphan customer/item (V16/V17 FK failures)
- Overpayments (payment > fee)
- Null PK/FK (V4 extract REJECTED)

## Errors in Test Data (Plain English)

### Partitions 2026-09-20 & 2026-09-21
| Validation | Error in Data | What It Means |
|------------|---------------|---------------|
| V16 | 1 transaction references Customer #999 | Sale points to a customer that doesn't exist |
| V17 | 1 transaction references Item #999 | Sale points to an item that doesn't exist |

### Partition 2026-09-22 (Extract Validation)
| Validation | Error in Data | What It Means |
|------------|---------------|---------------|
| V4 | 1 profile has no ID | Customer record missing required customer ID |
| V4 | 1 transaction has no customer ID | Rental doesn't say which customer |
| V4 | 1 transaction has no item ID | Rental doesn't say which item |
| V4 | 1 payment has no ID | Payment missing its own ID |
| V4 | 1 payment has no transaction ID | Payment doesn't link to a rental |
| V6 | Row counts dropped >50% vs prior run | Warning: unusually low data volume |

### Partition 2026-09-30 (SQLite Export)
| Validation | Error in Data | What It Means |
|------------|---------------|---------------|
| V16 | 1 transaction references Customer #999 | Same orphan customer as above |
| V17 | 1 transaction references Item #999 | Same orphan item as above |
| V23 | 29 of 108 transactions cancelled (27%) | Too many cancellations - exceeds 15% threshold |

## Pipeline Integration

No code changes required. The pipeline reads from `data/raw/dt={date}/` - tests simply provide different input partitions via `--date` flag.

## How Transformation & Validation Work

### Data Flow

```
Raw Data (Parquet) → [TRANSFORM] → Clean Output + Quarantine + Audit → [VALIDATE] → Pass/Fail Report
```

### Transform Step (`transform.py`) - What Happens to Bad Data

| Bad Data Found | Rule | Action | Output File |
|----------------|------|--------|-------------|
| Return date < rental date | C-11 | Quarantine | `quarantine_transactions.parquet` |
| Duplicate rental (same customer+item+date) | C-12 | Quarantine | `quarantine_transactions.parquet` |
| Payment for missing transaction | C-16 | Quarantine | `quarantine_payments.parquet` |
| Cancelled transaction | B-07 | Exclude (audit) | `excluded_sales.parquet` + `excluded_payments.parquet` |
| Missing customer/item reference | — | Keep, set FK=null | Stays in `fact_sales` → caught by V16/V17 |

### Quarantine Output Structure

```
data/transformed/dt=2026-09-30/
├── fact_sales.parquet                    ← Clean data for analytics
├── dim_customer.parquet
├── dim_item.parquet
├── dim_date.parquet
├── agg_daily_category_sales.parquet
├── quarantine/
│   ├── quarantine_transactions.parquet   ← C-11, C-12 violations
│   └── quarantine_payments.parquet       ← C-16 violations
└── audit/
    ├── excluded_sales.parquet            ← B-07 (cancelled transactions)
    └── excluded_payments.parquet         ← B-07 (cancelled payments)
```

### Each Quarantined Row Contains Full Context

| Column | Purpose |
|--------|---------|
| `quarantine_id` | Unique ID for this record |
| `source_table` | "transactions" or "payments" |
| `source_id` | Original ID (e.g., "txn-bad-return-001") |
| `rule_id` | Which rule caught it (C-11, C-12, C-16, B-07) |
| `reason_code` | Short code (INVALID_RETURN_DATE, DUPLICATE_TRANSACTION) |
| `reason_detail` | Human-readable explanation |
| `raw_record` | **Entire original row as JSON** |
| `detected_at` | Timestamp when caught |

### Validation Step (`validate_transform.py`) - Safety Net

| Check | What It Catches | Why Needed |
|-------|-----------------|------------|
| V16 | Orphan customer FK in fact_sales | Transform doesn't quarantine missing customers |
| V17 | Orphan item FK in fact_sales | Transform doesn't quarantine missing items |
| V23 | Too many cancelled (>15%) | Business rule threshold |
| V24 | Too much quarantined (>1%) | Data quality threshold |

### Test Partition Results

| Partition | Quarantined | Excluded (Cancelled) | Validation Failures |
|-----------|-------------|---------------------|---------------------|
| 09-20 | 2 transactions (C-11, C-12) | 3 cancelled | V16, V17 |
| 09-21 | 0 | 0 | V16, V17 |
| 09-30 | 2 txns + 4 payments | **29 cancelled** | V16, V17, **V23** (27% exclusion) |

### Key Insight

> **Quarantine = "We found a rule violation, set this aside for review"**
> 
> **Validation = "Final inspection - catches what quarantine missed (orphan FKs)"**

Quarantined data is **saved, not deleted** - preserved with full evidence for debugging, reprocessing, or audit.