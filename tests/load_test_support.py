import calendar
import hashlib
import json
import os
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl
import psycopg
from psycopg import pq

from pipeline.transform import xxhash64_positive

RUN_DATE = date(2026, 10, 18)
TRANSFORMATION_RUN_ID = "TRN_20261018_0030"
NOW = datetime(2026, 10, 18, 0, 0, tzinfo=timezone.utc)
DDL_DIR = Path(__file__).resolve().parents[1] / "db" / "ddl"

CORE_FILES = {
    "dim_customer": "dim_customer.parquet",
    "dim_item": "dim_item.parquet",
    "dim_date": "dim_date.parquet",
    "fact_sales": "fact_sales.parquet",
    "agg_daily_category_sales": "agg_daily_category_sales.parquet",
}
AUDIT_FILES = {
    "excluded_sales": "audit/excluded_sales.parquet",
    "excluded_payments": "audit/excluded_payments.parquet",
}
ALL_FILES = {**CORE_FILES, **AUDIT_FILES}
ROW_COUNT_KEYS = {
    "dim_customer": "dim_customer",
    "dim_item": "dim_item",
    "dim_date": "dim_date",
    "fact_sales": "fact_sales",
    "agg_daily_category_sales": "agg_daily_category_sales",
    "excluded_sales": "audit/excluded_sales",
    "excluded_payments": "audit/excluded_payments",
}

DIM_CUSTOMER_SCHEMA = {
    "customer_key": pl.Int64,
    "customer_id": pl.String,
    "name": pl.String,
    "name_valid": pl.Boolean,
    "phone": pl.String,
    "phone_valid": pl.Boolean,
    "has_phone": pl.Boolean,
    "address": pl.String,
    "address_valid": pl.Boolean,
    "preferences": pl.List(pl.String),
    "preference_count": pl.Int64,
    "potential_duplicate_customer": pl.Boolean,
    "created_at": pl.Datetime("us", "UTC"),
    "updated_at": pl.Datetime("us", "UTC"),
    "is_current": pl.Boolean,
}
DIM_ITEM_SCHEMA = {
    "item_key": pl.Int64,
    "item_id": pl.String,
    "name": pl.String,
    "category": pl.String,
    "source_category": pl.String,
    "price": pl.Float64,
    "effective_price": pl.Float64,
    "on_sale": pl.Boolean,
    "discount_pct": pl.Float64,
    "sale_price": pl.Float64,
    "sale_ends_at": pl.Datetime("us", "UTC"),
    "status": pl.String,
    "is_deleted": pl.Boolean,
    "is_test_item": pl.Boolean,
    "sale_flag_inconsistent": pl.Boolean,
    "created_at": pl.Datetime("us", "UTC"),
    "updated_at": pl.Datetime("us", "UTC"),
    "is_current": pl.Boolean,
}
DIM_DATE_SCHEMA = {
    "date_key": pl.Int32,
    "date": pl.Date,
    "year": pl.Int32,
    "quarter": pl.Int32,
    "month": pl.Int32,
    "month_name": pl.String,
    "day": pl.Int32,
    "day_of_week": pl.Int32,
    "day_name": pl.String,
    "week_of_year": pl.Int32,
    "is_weekend": pl.Boolean,
    "is_holiday": pl.Boolean,
}
FACT_SALES_SCHEMA = {
    "sales_key": pl.Int64,
    "transaction_id": pl.String,
    "customer_key": pl.Int64,
    "customer_id": pl.String,
    "item_key": pl.Int64,
    "item_id": pl.String,
    "rental_date_key": pl.Int32,
    "rental_date": pl.Date,
    "due_date_key": pl.Int32,
    "due_date": pl.Date,
    "return_date_key": pl.Int64,
    "return_date": pl.Date,
    "is_returned": pl.Boolean,
    "status": pl.String,
    "rental_days": pl.Int64,
    "actual_rental_days": pl.Int64,
    "overdue_days": pl.Int64,
    "is_overdue": pl.Boolean,
    "is_future_booking": pl.Boolean,
    "rental_fee": pl.Float64,
    "payment_total": pl.Float64,
    "payment_count": pl.Int64,
    "balance_due": pl.Float64,
    "overpayment_amount": pl.Float64,
    "source_balance": pl.Float64,
    "ledger_mismatch": pl.Boolean,
    "latest_payment_date": pl.Date,
    "created_at": pl.Datetime("us", "UTC"),
    "updated_at": pl.Datetime("us", "UTC"),
}
AGG_SCHEMA = {
    "date_key": pl.Int32,
    "category_key": pl.Int64,
    "category": pl.String,
    "rental_count": pl.Int64,
    "returned_count": pl.Int64,
    "total_rental_fee": pl.Float64,
    "total_payment": pl.Float64,
    "total_balance_due": pl.Float64,
    "total_overpayment": pl.Float64,
}
EXCLUDED_SALES_SCHEMA = {
    "exclusion_id": pl.Int64,
    "transaction_id": pl.String,
    "customer_id": pl.String,
    "item_id": pl.String,
    "rental_date": pl.Date,
    "rental_fee": pl.Float64,
    "exclusion_reason": pl.String,
    "rule_id": pl.String,
    "excluded_at": pl.Datetime("us", "UTC"),
    "transformation_run_id": pl.String,
}
EXCLUDED_PAYMENTS_SCHEMA = {
    "exclusion_id": pl.Int64,
    "payment_id": pl.String,
    "transaction_id": pl.String,
    "amount": pl.Float64,
    "method": pl.String,
    "status": pl.String,
    "created_at": pl.Datetime("us", "UTC"),
    "exclusion_reason": pl.String,
    "rule_id": pl.String,
    "excluded_at": pl.Datetime("us", "UTC"),
    "transformation_run_id": pl.String,
}


def integration_enabled() -> bool:
    return bool(os.getenv("RENTECH_TEST_DATABASE_URL")) and (
        os.getenv("RENTECH_RUN_LOAD_TESTS") == "1"
    )


def integration_required() -> None:
    if not integration_enabled():
        raise unittest.SkipTest(
            "set RENTECH_TEST_DATABASE_URL and RENTECH_RUN_LOAD_TESTS=1"
        )


def test_url() -> str:
    url = os.getenv("RENTECH_TEST_DATABASE_URL")
    if not url:
        raise RuntimeError("RENTECH_TEST_DATABASE_URL is not set")
    if "sslmode=" not in url:
        separator = "&" if "?" in url else "?"
        url = f"{url}{separator}sslmode=disable"
    return url


def connect_test() -> psycopg.Connection:
    return psycopg.connect(test_url(), autocommit=True)


def apply_ddl(conn: psycopg.Connection) -> None:
    for path in sorted(DDL_DIR.glob("*.sql")):
        result = conn.pgconn.exec_(path.read_bytes())
        if result.status not in (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.TUPLES_OK):
            message = (result.error_message or b"").decode("utf-8", "replace")
            raise RuntimeError(f"{path.name} failed: {message}")


def reset_database(conn: psycopg.Connection) -> None:
    conn.execute("DROP SCHEMA IF EXISTS mart CASCADE")
    conn.execute("DROP SCHEMA IF EXISTS ctl CASCADE")
    apply_ddl(conn)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def date_row(value: date) -> dict:
    return {
        "date_key": int(value.strftime("%Y%m%d")),
        "date": value,
        "year": value.year,
        "quarter": (value.month - 1) // 3 + 1,
        "month": value.month,
        "month_name": calendar.month_name[value.month],
        "day": value.day,
        "day_of_week": value.isoweekday(),
        "day_name": calendar.day_name[value.weekday()],
        "week_of_year": value.isocalendar().week,
        "is_weekend": value.isoweekday() >= 6,
        "is_holiday": False,
    }


def make_batch(
    root: Path,
    run_date: date = RUN_DATE,
    fact_customer_key: int | None = 101,
    fact_item_key: int | None = 201,
) -> Path:
    rental_date = run_date
    due_date = date.fromordinal(run_date.toordinal() + 1)

    customer = {
        "customer_key": 101,
        "customer_id": "C001",
        "name": "Test Customer",
        "name_valid": True,
        "phone": "+639171234567",
        "phone_valid": True,
        "has_phone": True,
        "address": "Balayan",
        "address_valid": True,
        "preferences": ["Gown"],
        "preference_count": 1,
        "potential_duplicate_customer": False,
        "created_at": NOW,
        "updated_at": NOW,
        "is_current": True,
    }
    item = {
        "item_key": 201,
        "item_id": "I001",
        "name": "Test Gown",
        "category": "Gown",
        "source_category": None,
        "price": 100.0,
        "effective_price": 100.0,
        "on_sale": False,
        "discount_pct": 0.0,
        "sale_price": None,
        "sale_ends_at": None,
        "status": "Available",
        "is_deleted": False,
        "is_test_item": False,
        "sale_flag_inconsistent": False,
        "created_at": NOW,
        "updated_at": NOW,
        "is_current": True,
    }
    fact = {
        "sales_key": 301,
        "transaction_id": "T001",
        "customer_key": fact_customer_key,
        "customer_id": "C001" if fact_customer_key is not None else "MISSING-C",
        "item_key": fact_item_key,
        "item_id": "I001" if fact_item_key is not None else "MISSING-I",
        "rental_date_key": int(rental_date.strftime("%Y%m%d")),
        "rental_date": rental_date,
        "due_date_key": int(due_date.strftime("%Y%m%d")),
        "due_date": due_date,
        "return_date_key": None,
        "return_date": None,
        "is_returned": False,
        "status": "Active",
        "rental_days": 1,
        "actual_rental_days": None,
        "overdue_days": 0,
        "is_overdue": False,
        "is_future_booking": False,
        "rental_fee": 100.0,
        "payment_total": 40.0,
        "payment_count": 1,
        "balance_due": 60.0,
        "overpayment_amount": 0.0,
        "source_balance": 60.0,
        "ledger_mismatch": False,
        "latest_payment_date": rental_date,
        "created_at": NOW,
        "updated_at": NOW,
    }
    category = item["category"] if fact_item_key is not None else "Other"
    excluded_sale = {
        "exclusion_id": 401,
        "transaction_id": "T-CANCELLED",
        "customer_id": "C001",
        "item_id": "I001",
        "rental_date": rental_date,
        "rental_fee": 50.0,
        "exclusion_reason": "cancelled",
        "rule_id": "CANCEL_001",
        "excluded_at": NOW,
        "transformation_run_id": TRANSFORMATION_RUN_ID,
    }
    excluded_payment = {
        "exclusion_id": 501,
        "payment_id": "P-CANCELLED",
        "transaction_id": "T-CANCELLED",
        "amount": 50.0,
        "method": "cash",
        "status": "cancelled",
        "created_at": NOW,
        "exclusion_reason": "cancelled",
        "rule_id": "CANCEL_001",
        "excluded_at": NOW,
        "transformation_run_id": TRANSFORMATION_RUN_ID,
    }
    agg = {
        "date_key": fact["rental_date_key"],
        "category_key": xxhash64_positive(category),
        "category": category,
        "rental_count": 1,
        "returned_count": 0,
        "total_rental_fee": fact["rental_fee"],
        "total_payment": fact["payment_total"],
        "total_balance_due": fact["balance_due"],
        "total_overpayment": fact["overpayment_amount"],
    }

    frames = {
        "dim_customer": pl.DataFrame([customer], schema=DIM_CUSTOMER_SCHEMA),
        "dim_item": pl.DataFrame([item], schema=DIM_ITEM_SCHEMA),
        "dim_date": pl.DataFrame(
            [date_row(rental_date), date_row(due_date)], schema=DIM_DATE_SCHEMA
        ),
        "fact_sales": pl.DataFrame([fact], schema=FACT_SALES_SCHEMA),
        "agg_daily_category_sales": pl.DataFrame([agg], schema=AGG_SCHEMA),
        "excluded_sales": pl.DataFrame([excluded_sale], schema=EXCLUDED_SALES_SCHEMA),
        "excluded_payments": pl.DataFrame(
            [excluded_payment], schema=EXCLUDED_PAYMENTS_SCHEMA
        ),
    }

    partition = Path(root) / "transformed" / f"dt={run_date.isoformat()}"
    (partition / "audit").mkdir(parents=True, exist_ok=True)
    for name, relative in ALL_FILES.items():
        frames[name].write_parquet(partition / relative, compression="zstd")

    manifest = {
        "manifest_version": "1.0.0",
        "stage": "transform",
        "status": "APPROVED",
        "transformation_run_id": TRANSFORMATION_RUN_ID,
        "batch_id": f"BATCH_{run_date:%Y%m%d}",
        "batch_date": run_date.isoformat(),
        "batch_window": f"{run_date.isoformat()} 00:00 to {run_date.isoformat()} 23:59",
        "generated_at": NOW.isoformat(),
        "row_counts": {
            key: frames[name].height for name, key in ROW_COUNT_KEYS.items()
        },
        "checksums": {
            relative: sha256_file(partition / relative)
            for relative in ALL_FILES.values()
        },
    }
    validation = {
        "status": "APPROVED",
        "transformation_run_id": TRANSFORMATION_RUN_ID,
        "batch_id": manifest["batch_id"],
        "validated_at": NOW.isoformat(),
        "errors": [],
        "warnings": [],
    }
    (partition / "_manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8"
    )
    (partition / "_validation.json").write_text(
        json.dumps(validation, indent=2), encoding="utf-8"
    )
    (partition / "_reconciliation.json").write_text("{}", encoding="utf-8")
    (partition / "_rules_applied.json").write_text("{}", encoding="utf-8")
    return partition


def run_load(
    root: Path,
    run_date: date = RUN_DATE,
    force_rerun: bool = False,
    postload_check=None,
):
    from pipeline.load import execute_load
    from pipeline.validate_load import run_postload_checks, run_preload_checks

    return execute_load(
        target_url=test_url(),
        data_dir=root,
        run_date=run_date,
        force_rerun=force_rerun,
        preload_check=run_preload_checks,
        postload_check=postload_check or run_postload_checks,
    )


def scalar(conn: psycopg.Connection, sql: str, params=None):
    row = conn.execute(sql, params).fetchone()
    return row[0] if row else None
