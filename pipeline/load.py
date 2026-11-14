"""Stage 3 transactional loader: approved silver Parquet -> Supabase mart."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import time
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Callable, Sequence

import polars as pl
import psycopg
from psycopg.types.json import Jsonb

from .config import DEFAULT_DATA_DIR
from .transform import xxhash64_positive

logger = logging.getLogger("rentech.load")

LOAD_CODE_VERSION = "load-v1.0.0"
MANILA = timezone(timedelta(hours=8), name="Asia/Manila")
ADVISORY_LOCK_KEY = "rentech-nightly-rental-mart"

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
METADATA_FILES = (
    "_manifest.json",
    "_reconciliation.json",
    "_rules_applied.json",
    "_validation.json",
)
ALL_FILES = {**CORE_FILES, **AUDIT_FILES}
STAGED_TABLES = (
    "dim_customer",
    "dim_item",
    "dim_date",
    "fact_sales",
    "excluded_sales",
    "excluded_payments",
)
LOADED_TABLES = (
    "dim_customer",
    "dim_item",
    "dim_date",
    "fact_sales",
    "agg_daily_category_sales",
    "excluded_sales",
    "excluded_payments",
)
MANIFEST_ROW_COUNT_KEYS = {
    "dim_customer": "dim_customer",
    "dim_item": "dim_item",
    "dim_date": "dim_date",
    "fact_sales": "fact_sales",
    "agg_daily_category_sales": "agg_daily_category_sales",
    "excluded_sales": "audit/excluded_sales",
    "excluded_payments": "audit/excluded_payments",
}

SILVER_COLUMNS = {
    "dim_customer": [
        "customer_key",
        "customer_id",
        "name",
        "name_valid",
        "phone",
        "phone_valid",
        "has_phone",
        "address",
        "address_valid",
        "preferences",
        "preference_count",
        "potential_duplicate_customer",
        "created_at",
        "updated_at",
        "is_current",
    ],
    "dim_item": [
        "item_key",
        "item_id",
        "name",
        "category",
        "source_category",
        "price",
        "effective_price",
        "on_sale",
        "discount_pct",
        "sale_price",
        "sale_ends_at",
        "status",
        "is_deleted",
        "is_test_item",
        "sale_flag_inconsistent",
        "created_at",
        "updated_at",
        "is_current",
    ],
    "dim_date": [
        "date_key",
        "date",
        "year",
        "quarter",
        "month",
        "month_name",
        "day",
        "day_of_week",
        "day_name",
        "week_of_year",
        "is_weekend",
        "is_holiday",
    ],
    "fact_sales": [
        "sales_key",
        "transaction_id",
        "customer_key",
        "customer_id",
        "item_key",
        "item_id",
        "rental_date_key",
        "rental_date",
        "due_date_key",
        "due_date",
        "return_date_key",
        "return_date",
        "is_returned",
        "status",
        "rental_days",
        "actual_rental_days",
        "overdue_days",
        "is_overdue",
        "is_future_booking",
        "rental_fee",
        "payment_total",
        "payment_count",
        "balance_due",
        "overpayment_amount",
        "source_balance",
        "ledger_mismatch",
        "latest_payment_date",
        "created_at",
        "updated_at",
    ],
    "agg_daily_category_sales": [
        "date_key",
        "category_key",
        "category",
        "rental_count",
        "returned_count",
        "total_rental_fee",
        "total_payment",
        "total_balance_due",
        "total_overpayment",
    ],
    "excluded_sales": [
        "exclusion_id",
        "transaction_id",
        "customer_id",
        "item_id",
        "rental_date",
        "rental_fee",
        "exclusion_reason",
        "rule_id",
        "excluded_at",
        "transformation_run_id",
    ],
    "excluded_payments": [
        "exclusion_id",
        "payment_id",
        "transaction_id",
        "amount",
        "method",
        "status",
        "created_at",
        "exclusion_reason",
        "rule_id",
        "excluded_at",
        "transformation_run_id",
    ],
}

TARGET_COLUMNS = {
    "dim_customer": [
        "customer_key",
        "customer_id",
        "name",
        "name_valid",
        "phone",
        "phone_valid",
        "has_phone",
        "address",
        "address_valid",
        "preferences",
        "preference_count",
        "potential_duplicate_customer",
        "created_at",
        "updated_at",
        "is_current",
        "load_batch_id",
        "loaded_at",
    ],
    "dim_item": [
        "item_key",
        "item_id",
        "name",
        "category",
        "source_category",
        "price",
        "effective_price",
        "on_sale",
        "discount_pct",
        "sale_price",
        "sale_ends_at",
        "status",
        "is_deleted",
        "is_test_item",
        "sale_flag_inconsistent",
        "created_at",
        "updated_at",
        "is_current",
        "load_batch_id",
        "loaded_at",
    ],
    "dim_date": [
        "date_key",
        "date",
        "year",
        "quarter",
        "month",
        "month_name",
        "day",
        "day_of_week",
        "day_name",
        "week_of_year",
        "is_weekend",
        "is_holiday",
        "load_batch_id",
        "loaded_at",
    ],
    "fact_sales": [
        "sales_key",
        "transaction_id",
        "customer_key",
        "customer_id",
        "item_key",
        "item_id",
        "rental_date_key",
        "rental_date",
        "due_date_key",
        "due_date",
        "return_date_key",
        "return_date",
        "is_returned",
        "status",
        "rental_days",
        "actual_rental_days",
        "overdue_days",
        "is_overdue",
        "is_future_booking",
        "rental_fee",
        "payment_total",
        "payment_count",
        "balance_due",
        "overpayment_amount",
        "source_balance",
        "ledger_mismatch",
        "latest_payment_date",
        "created_at",
        "updated_at",
        "load_batch_id",
        "loaded_at",
    ],
    "agg_daily_category_sales": [
        "date_key",
        "category_key",
        "category",
        "rental_count",
        "returned_count",
        "total_rental_fee",
        "total_payment",
        "total_balance_due",
        "total_overpayment",
        "load_batch_id",
        "loaded_at",
    ],
    "excluded_sales": [
        "exclusion_id",
        "transaction_id",
        "customer_id",
        "item_id",
        "rental_date",
        "rental_fee",
        "exclusion_reason",
        "rule_id",
        "excluded_at",
        "transformation_run_id",
        "load_batch_id",
        "loaded_at",
    ],
    "excluded_payments": [
        "exclusion_id",
        "payment_id",
        "transaction_id",
        "amount",
        "method",
        "status",
        "created_at",
        "exclusion_reason",
        "rule_id",
        "excluded_at",
        "transformation_run_id",
        "load_batch_id",
        "loaded_at",
    ],
}

TARGET_KEYS = {
    "dim_customer": ["customer_key"],
    "dim_item": ["item_key"],
    "dim_date": ["date_key"],
    "fact_sales": ["sales_key"],
    "agg_daily_category_sales": ["date_key", "category_key"],
    "excluded_sales": ["exclusion_id"],
    "excluded_payments": ["exclusion_id"],
}

REJECTION_SCHEMA = {
    "load_run_id": pl.String,
    "batch_id": pl.String,
    "source_table": pl.String,
    "source_key": pl.String,
    "check_id": pl.String,
    "reason": pl.String,
    "raw_record": pl.String,
    "detected_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}


@dataclass
class CheckResult:
    check_id: str
    description: str
    status: str
    details: str = ""
    severity: str = "Critical"

    @property
    def critical_failure(self) -> bool:
        return self.severity == "Critical" and self.status == "FAIL"


@dataclass
class TableLoadStats:
    table_name: str
    load_type: str
    received: int
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    rejected: int = 0
    duration_sec: float = 0.0
    target_count_before: int = 0
    target_count_after: int = 0
    error_code: str | None = None
    error_message: str | None = None
    status: str = "COMPLETE"

    @property
    def loaded(self) -> int:
        return self.inserted + self.updated + self.unchanged

    def as_dict(self) -> dict[str, Any]:
        return {
            "table_name": self.table_name,
            "load_type": self.load_type,
            "received": self.received,
            "inserted": self.inserted,
            "updated": self.updated,
            "unchanged": self.unchanged,
            "rejected": self.rejected,
            "duration_sec": round(self.duration_sec, 3),
            "target_count_before": self.target_count_before,
            "target_count_after": self.target_count_after,
            "error_code": self.error_code,
            "error_message": self.error_message,
            "status": self.status,
        }


@dataclass
class Handover:
    partition: Path
    manifest: dict[str, Any]
    validation: dict[str, Any]
    frames: dict[str, pl.DataFrame]

    @property
    def batch_id(self) -> str:
        return str(self.manifest.get("batch_id") or "")

    @property
    def transformation_run_id(self) -> str | None:
        value = self.manifest.get("transformation_run_id")
        return str(value) if value else None

    @property
    def batch_window(self) -> str | None:
        value = self.manifest.get("batch_window")
        return str(value) if value else None


@dataclass
class LoadContext:
    run_id: str
    batch_id: str
    transformation_run_id: str | None
    run_date: date
    attempt_no: int
    force_rerun: bool
    started_at: datetime
    loaded_at: datetime
    batch_window: str | None
    tables: dict[str, TableLoadStats] = field(default_factory=dict)
    affected_date_keys: list[int] = field(default_factory=list)
    pre_checks: list[CheckResult] = field(default_factory=list)
    post_checks: list[CheckResult] = field(default_factory=list)


@dataclass
class LoadResult:
    status: str
    run_id: str
    batch_id: str
    run_date: date
    attempt_no: int
    started_at: datetime
    finished_at: datetime
    duration_sec: float
    tables: dict[str, TableLoadStats] = field(default_factory=dict)
    checks: list[CheckResult] = field(default_factory=list)
    error_code: str | None = None
    error_message: str | None = None
    rejection_file: str | None = None

    @property
    def records_received(self) -> int:
        return sum(t.received for t in self.tables.values())

    @property
    def records_inserted(self) -> int:
        return sum(t.inserted for t in self.tables.values())

    @property
    def records_updated(self) -> int:
        return sum(t.updated for t in self.tables.values())

    @property
    def records_unchanged(self) -> int:
        return sum(t.unchanged for t in self.tables.values())

    @property
    def records_rejected(self) -> int:
        return sum(t.rejected for t in self.tables.values())

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "load_run_id": self.run_id,
            "batch_id": self.batch_id,
            "batch_date": self.run_date.isoformat(),
            "attempt_no": self.attempt_no,
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat(),
            "load_duration_sec": round(self.duration_sec, 3),
            "records_received": self.records_received,
            "records_inserted": self.records_inserted,
            "records_updated": self.records_updated,
            "records_unchanged": self.records_unchanged,
            "records_rejected": self.records_rejected,
            "error_code": self.error_code,
            "error_message": self.error_message,
            "rejection_file": self.rejection_file,
            "tables": {name: stats.as_dict() for name, stats in self.tables.items()},
            "checks": [
                {
                    "check_id": c.check_id,
                    "description": c.description,
                    "status": c.status,
                    "severity": c.severity,
                    "details": c.details,
                }
                for c in self.checks
            ],
        }


class ConfigurationError(RuntimeError):
    pass


class LoadRejected(RuntimeError):
    def __init__(
        self,
        code: str,
        message: str,
        check_id: str = "LOAD",
        details: str = "",
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.check_id = check_id
        self.details = details


PreloadCheck = Callable[[psycopg.Connection, Handover, LoadContext], Sequence[CheckResult]]
PostloadCheck = Callable[[psycopg.Connection, Handover, LoadContext], Sequence[CheckResult]]


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def latest_partition(data_dir: Path | None = None) -> date | None:
    root = (data_dir or DEFAULT_DATA_DIR) / "transformed"
    if not root.exists():
        return None
    dates = sorted(
        path.name.removeprefix("dt=")
        for path in root.glob("dt=*")
        if path.is_dir()
    )
    return date.fromisoformat(dates[-1]) if dates else None


def _normalise_target_url(url: str) -> str:
    value = url.strip()
    value = value.replace("postgresql+psycopg://", "postgresql://", 1)
    value = value.replace("postgresql+psycopg2://", "postgresql://", 1)
    sslmode = os.getenv("RENTECH_TARGET_SSLMODE", "require").lower()
    if sslmode and sslmode != "disable" and "sslmode=" not in value:
        value += ("&" if "?" in value else "?") + f"sslmode={sslmode}"
    return value


def connect_target(target_url: str | None = None) -> psycopg.Connection:
    url = target_url or os.getenv("TARGET_DATABASE_URL")
    if not url:
        raise ConfigurationError(
            "TARGET_DATABASE_URL is required for Stage 3; "
            "use the direct Supabase session connection."
        )
    conninfo = _normalise_target_url(url)
    timeout = int(os.getenv("DB_CONNECT_TIMEOUT", "10"))
    connection = psycopg.connect(conninfo, connect_timeout=timeout, autocommit=True)
    connection.execute("SET application_name = 'rentech-load'")
    return connection


def _check(
    check_id: str,
    description: str,
    passed: bool,
    details: str = "",
    severity: str = "Critical",
    warning: bool = False,
) -> CheckResult:
    if passed:
        return CheckResult(check_id, description, "PASS", details, severity)
    return CheckResult(
        check_id,
        description,
        "WARN" if warning else "FAIL",
        details,
        severity,
    )


def read_handover(data_dir: Path, run_date: date) -> Handover:
    partition = Path(data_dir) / "transformed" / f"dt={run_date.isoformat()}"
    if not partition.is_dir():
        raise LoadRejected(
            "INPUT_MISSING",
            f"transformed partition not found: {partition}",
            "PL-05",
        )
    for name in METADATA_FILES:
        if not (partition / name).is_file():
            raise LoadRejected(
                "INPUT_MISSING",
                f"metadata file missing: {partition / name}",
                "PL-05",
            )
    manifest = json.loads((partition / "_manifest.json").read_text(encoding="utf-8"))
    validation = json.loads(
        (partition / "_validation.json").read_text(encoding="utf-8")
    )
    frames: dict[str, pl.DataFrame] = {}
    for name, relative in ALL_FILES.items():
        path = partition / relative
        if not path.is_file():
            raise LoadRejected(
                "INPUT_MISSING",
                f"handover file missing: {path}",
                "PL-05",
            )
        frames[name] = pl.read_parquet(path)
    return Handover(partition, manifest, validation, frames)


def handover_checks(handover: Handover, run_date: date) -> list[CheckResult]:
    manifest = handover.manifest
    validation = handover.validation
    results: list[CheckResult] = []

    approved = (
        validation.get("status") == "APPROVED"
        and manifest.get("status") == "APPROVED"
    )
    results.append(
        _check(
            "PL-04",
            "Handover approved",
            approved,
            "validation={} manifest={}".format(
                validation.get("status"), manifest.get("status")
            ),
        )
    )

    missing_meta = [
        name for name in METADATA_FILES if not (handover.partition / name).is_file()
    ]
    missing_parquet = [
        relative
        for relative in ALL_FILES.values()
        if not (handover.partition / relative).is_file()
    ]
    results.append(
        _check(
            "PL-05",
            "Handover completeness",
            not missing_meta and not missing_parquet,
            f"missing_metadata={missing_meta}; missing_parquet={missing_parquet}",
        )
    )

    counts = manifest.get("row_counts") or {}
    count_errors = []
    for name, key in MANIFEST_ROW_COUNT_KEYS.items():
        expected = counts.get(key)
        actual = handover.frames[name].height
        if expected != actual:
            count_errors.append(f"{name}: manifest={expected} actual={actual}")
    results.append(
        _check(
            "PL-06",
            "Input counts match metadata",
            not count_errors,
            "; ".join(count_errors) or "all parquet counts match _manifest.json",
        )
    )

    batch_id = str(manifest.get("batch_id") or "")
    batch_date = str(manifest.get("batch_date") or "")
    identity_ok = bool(batch_id) and batch_date == run_date.isoformat()
    results.append(
        _check(
            "PL-07",
            "Batch identity",
            identity_ok,
            f"batch_id={batch_id}; batch_date={batch_date}; requested={run_date.isoformat()}",
        )
    )

    checksums = manifest.get("checksums") or {}
    checksum_errors = []
    for relative in ALL_FILES.values():
        expected = checksums.get(relative)
        actual = _sha256(handover.partition / relative)
        if expected != actual:
            checksum_errors.append(relative)
    results.append(
        _check(
            "PL-05-CHECKSUM",
            "Handover checksums match",
            not checksum_errors,
            f"mismatched={checksum_errors}" if checksum_errors else "all checksums match",
        )
    )

    schema_errors = []
    for name, expected in SILVER_COLUMNS.items():
        actual = handover.frames[name].columns
        if actual != expected:
            schema_errors.append(f"{name}: {actual}")
    results.append(
        _check(
            "PL-03-INPUT",
            "Handover schema contract",
            not schema_errors,
            "; ".join(schema_errors) or "silver columns match the load contract",
        )
    )

    key_errors = []
    for name, keys in TARGET_KEYS.items():
        if name == "agg_daily_category_sales":
            continue
        frame = handover.frames[name]
        duplicates = frame.select(pl.struct(keys).is_duplicated().sum()).item()
        if duplicates:
            key_errors.append(f"{name}: {duplicates} duplicate key rows")
    fact = handover.frames["fact_sales"]
    if fact.height:
        duplicate_txns = fact["transaction_id"].is_duplicated().sum()
        if duplicate_txns:
            key_errors.append(f"fact_sales: {duplicate_txns} duplicate transaction_id rows")
    results.append(
        _check(
            "PL-12-KEYS",
            "Handover key uniqueness",
            not key_errors,
            "; ".join(key_errors) or "no duplicate business keys",
        )
    )
    return results


def _basic_target_checks(
    conn: psycopg.Connection, handover: Handover
) -> list[CheckResult]:
    results: list[CheckResult] = []
    required_objects = [
        "mart.dim_customer",
        "mart.dim_item",
        "mart.dim_date",
        "mart.fact_sales",
        "mart.agg_daily_category_sales",
        "mart.excluded_sales",
        "mart.excluded_payments",
        "ctl.load_batch",
        "ctl.load_table_log",
        "ctl.load_rejection",
    ]
    missing = [
        name
        for name in required_objects
        if conn.execute("SELECT to_regclass(%s)", (name,)).fetchone()[0] is None
    ]
    results.append(
        _check(
            "PL-03",
            "Target schema contract",
            not missing,
            f"missing={missing}" if missing else "all target tables exist",
        )
    )

    privilege_errors = []
    for schema in ("mart", "ctl"):
        if not conn.execute(
            "SELECT has_schema_privilege(current_user, %s, 'USAGE')", (schema,)
        ).fetchone()[0]:
            privilege_errors.append(f"USAGE on {schema}")
    for table in ("mart.fact_sales", "mart.dim_customer", "ctl.load_batch"):
        if not conn.execute(
            "SELECT has_table_privilege(current_user, %s, 'INSERT,UPDATE,DELETE,SELECT')",
            (table,),
        ).fetchone()[0]:
            privilege_errors.append(f"DML on {table}")
    results.append(
        _check(
            "PL-02",
            "Write permissions",
            not privilege_errors,
            "; ".join(privilege_errors) or "loader can write mart and ctl",
        )
    )

    unknown_errors = []
    for table, key in (
        ("dim_customer", "customer_key"),
        ("dim_item", "item_key"),
        ("dim_date", "date_key"),
    ):
        exists = conn.execute(
            f"SELECT 1 FROM mart.{table} WHERE {key} = 0"
        ).fetchone()
        if not exists:
            unknown_errors.append(f"mart.{table}({key}=0)")
    results.append(
        _check(
            "PL-09",
            "Unknown members present",
            not unknown_errors,
            f"missing={unknown_errors}" if unknown_errors else "unknown keys 0 exist",
        )
    )

    expected_counts = {
        name: handover.frames[name].height
        for name in ("dim_customer", "dim_item", "dim_date", "fact_sales")
    }
    results.append(
        _check(
            "PL-06-PREVIEW",
            "Source row counts available",
            all(value >= 0 for value in expected_counts.values()),
            str(expected_counts),
        )
    )
    return results


def _next_attempt(conn: psycopg.Connection, batch_id: str) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(attempt_no), 0) + 1 FROM ctl.load_batch WHERE batch_id = %s",
        (batch_id,),
    ).fetchone()
    return int(row[0])


def _is_duplicate(conn: psycopg.Connection, batch_id: str) -> bool:
    row = conn.execute(
        """
        SELECT 1
        FROM ctl.load_batch
        WHERE batch_id = %s AND status IN ('COMPLETE', 'WARNING')
        LIMIT 1
        """,
        (batch_id,),
    ).fetchone()
    return row is not None


def _acquire_lock(conn: psycopg.Connection) -> bool:
    return bool(
        conn.execute(
            "SELECT pg_try_advisory_lock(hashtext(%s))",
            (ADVISORY_LOCK_KEY,),
        ).fetchone()[0]
    )


def _release_lock(conn: psycopg.Connection) -> None:
    try:
        conn.execute(
            "SELECT pg_advisory_unlock(hashtext(%s))",
            (ADVISORY_LOCK_KEY,),
        )
    except Exception:
        logger.debug("advisory lock release failed", exc_info=True)


def _target_count(conn: psycopg.Connection, table: str) -> int:
    row = conn.execute(f"SELECT count(*) FROM mart.{table}").fetchone()
    return int(row[0])


def _money(value: Any) -> Decimal | None:
    if value is None:
        return None
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _decimal(value: Any) -> Decimal | None:
    if value is None:
        return None
    return Decimal(str(value))


def _integer(value: Any) -> int | None:
    return None if value is None else int(value)


def _boolean(value: Any) -> bool | None:
    return None if value is None else bool(value)


def _text(value: Any) -> str | None:
    return None if value is None else str(value)


def _timestamp(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, date):
        return datetime.combine(value, time.min, tzinfo=timezone.utc)
    raise TypeError(f"not a timestamp: {value!r}")


def _date_value(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    raise TypeError(f"not a date: {value!r}")


def _pg_array(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, list):
        value = [value]
    escaped = []
    for item in value:
        text = str(item).replace("\\", "\\\\").replace('"', '\\"')
        escaped.append(f'"{text}"')
    return "{" + ",".join(escaped) + "}"


def _row_tuple(
    table: str, row: dict[str, Any], context: LoadContext
) -> tuple[Any, ...]:
    batch_id = context.batch_id
    loaded_at = context.loaded_at

    if table == "dim_customer":
        return (
            int(row["customer_key"]),
            _text(row["customer_id"]),
            _text(row.get("name")),
            _boolean(row["name_valid"]),
            _text(row.get("phone")),
            _boolean(row["phone_valid"]),
            _boolean(row["has_phone"]),
            _text(row["address"]),
            _boolean(row["address_valid"]),
            _pg_array(row.get("preferences")),
            _integer(row["preference_count"]),
            _boolean(row["potential_duplicate_customer"]),
            _timestamp(row["created_at"]),
            _timestamp(row["updated_at"]),
            _boolean(row.get("is_current", True)),
            batch_id,
            loaded_at,
        )

    if table == "dim_item":
        return (
            int(row["item_key"]),
            _text(row["item_id"]),
            _text(row["name"]),
            _text(row["category"]),
            _text(row.get("source_category")),
            _money(row["price"]),
            _money(row["effective_price"]),
            _boolean(row["on_sale"]),
            _decimal(row["discount_pct"]),
            _money(row.get("sale_price")),
            _date_value(row.get("sale_ends_at")),
            _text(row["status"]),
            _boolean(row["is_deleted"]),
            _boolean(row["is_test_item"]),
            _boolean(row["sale_flag_inconsistent"]),
            _timestamp(row["created_at"]),
            _timestamp(row["updated_at"]),
            _boolean(row.get("is_current", True)),
            batch_id,
            loaded_at,
        )

    if table == "dim_date":
        return (
            int(row["date_key"]),
            _date_value(row["date"]),
            _integer(row["year"]),
            _integer(row["quarter"]),
            _integer(row["month"]),
            _text(row["month_name"]),
            _integer(row["day"]),
            _integer(row["day_of_week"]),
            _text(row["day_name"]),
            _integer(row["week_of_year"]),
            _boolean(row["is_weekend"]),
            _boolean(row.get("is_holiday", False)),
            batch_id,
            loaded_at,
        )

    if table == "fact_sales":
        customer_key = row.get("customer_key")
        item_key = row.get("item_key")
        return (
            int(row["sales_key"]),
            _text(row["transaction_id"]),
            0 if customer_key is None else int(customer_key),
            _text(row.get("customer_id")),
            0 if item_key is None else int(item_key),
            _text(row.get("item_id")),
            _integer(row["rental_date_key"]),
            _date_value(row["rental_date"]),
            _integer(row["due_date_key"]),
            _date_value(row["due_date"]),
            _integer(row.get("return_date_key")),
            _date_value(row.get("return_date")),
            _boolean(row["is_returned"]),
            _text(row["status"]),
            _integer(row["rental_days"]),
            _integer(row.get("actual_rental_days")),
            _integer(row["overdue_days"]),
            _boolean(row["is_overdue"]),
            _boolean(row["is_future_booking"]),
            _money(row["rental_fee"]),
            _money(row["payment_total"]),
            _integer(row["payment_count"]),
            _money(row["balance_due"]),
            _money(row["overpayment_amount"]),
            _money(row["source_balance"]),
            _boolean(row["ledger_mismatch"]),
            _date_value(row.get("latest_payment_date")),
            _timestamp(row["created_at"]),
            _timestamp(row["updated_at"]),
            batch_id,
            loaded_at,
        )

    if table == "excluded_sales":
        return (
            int(row["exclusion_id"]),
            _text(row["transaction_id"]),
            _text(row.get("customer_id")),
            _text(row.get("item_id")),
            _date_value(row.get("rental_date")),
            _money(row.get("rental_fee", 0)),
            _text(row["exclusion_reason"]),
            _text(row["rule_id"]),
            _timestamp(row["excluded_at"]),
            _text(row.get("transformation_run_id")),
            batch_id,
            loaded_at,
        )

    if table == "excluded_payments":
        return (
            int(row["exclusion_id"]),
            _text(row["payment_id"]),
            _text(row["transaction_id"]),
            _money(row.get("amount", 0)),
            _text(row.get("method")),
            _text(row.get("status")),
            _timestamp(row.get("created_at")),
            _text(row["exclusion_reason"]),
            _text(row["rule_id"]),
            _timestamp(row["excluded_at"]),
            _text(row.get("transformation_run_id")),
            batch_id,
            loaded_at,
        )

    raise ValueError(f"unknown load table: {table}")


def _stage_frame(
    conn: psycopg.Connection,
    table: str,
    frame: pl.DataFrame,
    context: LoadContext,
) -> None:
    columns = TARGET_COLUMNS[table]
    statement = (
        f"COPY stg_{table} ({', '.join(columns)}) FROM STDIN"
    )
    with conn.cursor() as cursor:
        with cursor.copy(statement) as copy:
            for row in frame.iter_rows(named=True):
                copy.write_row(_row_tuple(table, row, context))


def _create_staging(conn: psycopg.Connection) -> None:
    for table in STAGED_TABLES:
        conn.execute(
            f"CREATE TEMP TABLE stg_{table} "
            f"(LIKE mart.{table} INCLUDING DEFAULTS) ON COMMIT DROP"
        )


def _upsert(
    conn: psycopg.Connection,
    table: str,
    received: int,
) -> tuple[int, int, int]:
    columns = TARGET_COLUMNS[table]
    keys = TARGET_KEYS[table]
    compare_columns = [
        column
        for column in columns
        if column not in set(keys) | {"load_batch_id", "loaded_at"}
    ]
    update_columns = [
        column for column in columns if column not in set(keys)
    ]
    set_clause = ", ".join(
        f"{column} = EXCLUDED.{column}" for column in update_columns
    )
    compare_target = ", ".join(f"t.{column}" for column in compare_columns)
    compare_source = ", ".join(f"EXCLUDED.{column}" for column in compare_columns)
    statement = f"""
        WITH upserted AS (
            INSERT INTO mart.{table} AS t ({", ".join(columns)})
            SELECT {", ".join(columns)}
            FROM stg_{table}
            ON CONFLICT ({", ".join(keys)}) DO UPDATE
            SET {set_clause}
            WHERE ({compare_target}) IS DISTINCT FROM ({compare_source})
            RETURNING (xmax = 0) AS inserted
        )
        SELECT
            count(*) FILTER (WHERE inserted)::bigint,
            count(*) FILTER (WHERE NOT inserted)::bigint
        FROM upserted
    """
    inserted, updated = conn.execute(statement).fetchone()
    inserted = int(inserted)
    updated = int(updated)
    return inserted, updated, received - inserted - updated


def _insert_dates(conn: psycopg.Connection, received: int) -> tuple[int, int, int]:
    columns = TARGET_COLUMNS["dim_date"]
    statement = f"""
        WITH inserted AS (
            INSERT INTO mart.dim_date ({", ".join(columns)})
            SELECT {", ".join(columns)}
            FROM stg_dim_date
            ON CONFLICT (date_key) DO NOTHING
            RETURNING 1
        )
        SELECT count(*)::bigint FROM inserted
    """
    inserted = int(conn.execute(statement).fetchone()[0])
    return inserted, 0, received - inserted


def _rebuild_aggregate(
    conn: psycopg.Connection, context: LoadContext
) -> int:
    affected = sorted(set(context.affected_date_keys))
    conn.execute(
        "CREATE TEMP TABLE stg_affected_dates "
        "(date_key INTEGER PRIMARY KEY) ON COMMIT DROP"
    )
    if affected:
        with conn.cursor() as cursor:
            with cursor.copy(
                "COPY stg_affected_dates (date_key) FROM STDIN"
            ) as copy:
                for date_key in affected:
                    copy.write_row((int(date_key),))
    conn.execute(
        "DELETE FROM mart.agg_daily_category_sales "
        "WHERE date_key IN (SELECT date_key FROM stg_affected_dates)"
    )
    categories = [
        row[0]
        for row in conn.execute(
            """
            SELECT DISTINCT i.category
            FROM mart.fact_sales AS f
            JOIN mart.dim_item AS i ON i.item_key = f.item_key
            WHERE f.rental_date_key IN (
                SELECT date_key FROM stg_affected_dates
            )
            """
        ).fetchall()
    ]
    conn.execute(
        "CREATE TEMP TABLE stg_category "
        "(category TEXT PRIMARY KEY, category_key BIGINT NOT NULL) "
        "ON COMMIT DROP"
    )
    if categories:
        with conn.cursor() as cursor:
            with cursor.copy(
                "COPY stg_category (category, category_key) FROM STDIN"
            ) as copy:
                for category in categories:
                    copy.write_row((category, xxhash64_positive(category)))
    rows = conn.execute(
        """
        INSERT INTO mart.agg_daily_category_sales (
            date_key, category_key, category, rental_count, returned_count,
            total_rental_fee, total_payment, total_balance_due,
            total_overpayment, load_batch_id, loaded_at
        )
        SELECT
            f.rental_date_key,
            c.category_key,
            i.category,
            count(*)::integer,
            count(*) FILTER (WHERE f.is_returned)::integer,
            COALESCE(sum(f.rental_fee), 0)::numeric(14, 2),
            COALESCE(sum(f.payment_total), 0)::numeric(14, 2),
            COALESCE(sum(f.balance_due), 0)::numeric(14, 2),
            COALESCE(sum(f.overpayment_amount), 0)::numeric(14, 2),
            %s,
            %s
        FROM mart.fact_sales AS f
        JOIN mart.dim_item AS i ON i.item_key = f.item_key
        JOIN stg_category AS c ON c.category = i.category
        WHERE f.rental_date_key IN (
            SELECT date_key FROM stg_affected_dates
        )
        GROUP BY f.rental_date_key, c.category_key, i.category
        RETURNING 1
        """,
        (context.batch_id, context.loaded_at),
    ).fetchall()
    return len(rows)


def _load_into_transaction(
    conn: psycopg.Connection,
    handover: Handover,
    context: LoadContext,
) -> dict[str, TableLoadStats]:
    lock_timeout = int(os.getenv("RENTECH_LOAD_LOCK_TIMEOUT_MS", "15000"))
    statement_timeout = int(os.getenv("RENTECH_LOAD_STATEMENT_TIMEOUT_MS", "900000"))
    conn.execute(f"SET LOCAL lock_timeout = {lock_timeout}")
    conn.execute(f"SET LOCAL statement_timeout = {statement_timeout}")

    _create_staging(conn)
    for table in STAGED_TABLES:
        _stage_frame(conn, table, handover.frames[table], context)

    stats: dict[str, TableLoadStats] = {}
    for table in STAGED_TABLES:
        stats[table] = TableLoadStats(
            table_name=table,
            load_type="INCREMENTAL",
            received=handover.frames[table].height,
            target_count_before=_target_count(conn, table),
        )
    stats["agg_daily_category_sales"] = TableLoadStats(
        table_name="agg_daily_category_sales",
        load_type="INCREMENTAL_REBUILD",
        received=handover.frames["agg_daily_category_sales"].height,
        target_count_before=_target_count(conn, "agg_daily_category_sales"),
    )

    start = time.perf_counter()
    inserted, updated, unchanged = _upsert(
        conn, "dim_customer", stats["dim_customer"].received
    )
    stats["dim_customer"].inserted = inserted
    stats["dim_customer"].updated = updated
    stats["dim_customer"].unchanged = unchanged
    stats["dim_customer"].duration_sec = time.perf_counter() - start
    stats["dim_customer"].target_count_after = _target_count(
        conn, "dim_customer"
    )

    start = time.perf_counter()
    inserted, updated, unchanged = _upsert(
        conn, "dim_item", stats["dim_item"].received
    )
    stats["dim_item"].inserted = inserted
    stats["dim_item"].updated = updated
    stats["dim_item"].unchanged = unchanged
    stats["dim_item"].duration_sec = time.perf_counter() - start
    stats["dim_item"].target_count_after = _target_count(conn, "dim_item")

    start = time.perf_counter()
    inserted, updated, unchanged = _insert_dates(
        conn, stats["dim_date"].received
    )
    stats["dim_date"].inserted = inserted
    stats["dim_date"].updated = updated
    stats["dim_date"].unchanged = unchanged
    stats["dim_date"].duration_sec = time.perf_counter() - start
    stats["dim_date"].target_count_after = _target_count(conn, "dim_date")

    start = time.perf_counter()
    deleted_rows = conn.execute(
        """
        SELECT DISTINCT f.rental_date_key
        FROM mart.fact_sales AS f
        JOIN stg_excluded_sales AS e
          ON e.transaction_id = f.transaction_id
        WHERE f.rental_date_key IS NOT NULL
        """
    ).fetchall()
    affected_dates = {int(row[0]) for row in deleted_rows}
    affected_dates.update(
        int(row[0])
        for row in conn.execute(
            """
            SELECT DISTINCT rental_date_key
            FROM stg_fact_sales
            WHERE rental_date_key IS NOT NULL
            """
        ).fetchall()
    )
    context.affected_date_keys = sorted(affected_dates)
    deleted = conn.execute(
        """
        DELETE FROM mart.fact_sales AS f
        USING stg_excluded_sales AS e
        WHERE f.transaction_id = e.transaction_id
        """
    ).rowcount
    inserted, updated, unchanged = _upsert(
        conn, "fact_sales", stats["fact_sales"].received
    )
    stats["fact_sales"].inserted = inserted
    stats["fact_sales"].updated = updated
    stats["fact_sales"].unchanged = unchanged
    stats["fact_sales"].duration_sec = time.perf_counter() - start
    stats["fact_sales"].target_count_after = _target_count(conn, "fact_sales")
    if deleted:
        stats["fact_sales"].error_message = f"cancelled_facts_deleted={deleted}"

    start = time.perf_counter()
    rebuilt = _rebuild_aggregate(conn, context)
    stats["agg_daily_category_sales"].inserted = rebuilt
    stats["agg_daily_category_sales"].updated = 0
    stats["agg_daily_category_sales"].unchanged = 0
    stats["agg_daily_category_sales"].duration_sec = time.perf_counter() - start
    stats["agg_daily_category_sales"].target_count_after = _target_count(
        conn, "agg_daily_category_sales"
    )
    stats["agg_daily_category_sales"].error_message = (
        f"rebuilt_rows={rebuilt}; handover_rows="
        f"{stats['agg_daily_category_sales'].received}"
    )

    start = time.perf_counter()
    inserted, updated, unchanged = _upsert(
        conn, "excluded_sales", stats["excluded_sales"].received
    )
    stats["excluded_sales"].inserted = inserted
    stats["excluded_sales"].updated = updated
    stats["excluded_sales"].unchanged = unchanged
    stats["excluded_sales"].duration_sec = time.perf_counter() - start
    stats["excluded_sales"].target_count_after = _target_count(
        conn, "excluded_sales"
    )

    start = time.perf_counter()
    inserted, updated, unchanged = _upsert(
        conn, "excluded_payments", stats["excluded_payments"].received
    )
    stats["excluded_payments"].inserted = inserted
    stats["excluded_payments"].updated = updated
    stats["excluded_payments"].unchanged = unchanged
    stats["excluded_payments"].duration_sec = time.perf_counter() - start
    stats["excluded_payments"].target_count_after = _target_count(
        conn, "excluded_payments"
    )

    return stats


def _basic_post_checks(
    conn: psycopg.Connection, handover: Handover, context: LoadContext
) -> list[CheckResult]:
    results: list[CheckResult] = []
    orphan_queries = {
        "customer": (
            "SELECT count(*) FROM mart.fact_sales f "
            "LEFT JOIN mart.dim_customer d USING (customer_key) "
            "WHERE d.customer_key IS NULL"
        ),
        "item": (
            "SELECT count(*) FROM mart.fact_sales f "
            "LEFT JOIN mart.dim_item d USING (item_key) "
            "WHERE d.item_key IS NULL"
        ),
        "rental_date": (
            "SELECT count(*) FROM mart.fact_sales f "
            "LEFT JOIN mart.dim_date d ON d.date_key = f.rental_date_key "
            "WHERE d.date_key IS NULL"
        ),
        "due_date": (
            "SELECT count(*) FROM mart.fact_sales f "
            "LEFT JOIN mart.dim_date d ON d.date_key = f.due_date_key "
            "WHERE d.date_key IS NULL"
        ),
        "return_date": (
            "SELECT count(*) FROM mart.fact_sales f "
            "LEFT JOIN mart.dim_date d ON d.date_key = f.return_date_key "
            "WHERE f.return_date_key IS NOT NULL AND d.date_key IS NULL"
        ),
        "aggregate_date": (
            "SELECT count(*) FROM mart.agg_daily_category_sales a "
            "LEFT JOIN mart.dim_date d USING (date_key) "
            "WHERE d.date_key IS NULL"
        ),
    }
    orphans = {
        name: int(conn.execute(query).fetchone()[0])
        for name, query in orphan_queries.items()
    }
    results.append(
        _check(
            "PO-05",
            "Referential integrity",
            not any(orphans.values()),
            str(orphans),
        )
    )

    cancelled = int(
        conn.execute(
            """
            SELECT count(*)
            FROM mart.fact_sales AS f
            JOIN stg_excluded_sales AS e USING (transaction_id)
            """
        ).fetchone()[0]
    )
    results.append(
        _check(
            "PO-10",
            "Cancellation cleanup",
            cancelled == 0,
            f"remaining_cancelled_facts={cancelled}",
        )
    )

    for table, keys in TARGET_KEYS.items():
        if table == "agg_daily_category_sales":
            continue
        missing = int(
            conn.execute(
                f"""
                SELECT count(*)
                FROM stg_{table} AS s
                LEFT JOIN mart.{table} AS t USING ({", ".join(keys)})
                WHERE t.{keys[0]} IS NULL
                """
            ).fetchone()[0]
        )
        results.append(
            _check(
                f"PO-02-{table}",
                f"Batch key presence: {table}",
                missing == 0,
                f"missing_keys={missing}",
            )
        )

    ledger_mismatch = int(
        conn.execute(
            """
            SELECT count(*) FROM mart.fact_sales
            WHERE abs(rental_fee - (
                payment_total + balance_due - overpayment_amount
            )) > 0.01
            """
        ).fetchone()[0]
    )
    results.append(
        _check(
            "PO-08",
            "Ledger equation",
            ledger_mismatch == 0,
            f"mismatched_rows={ledger_mismatch}",
        )
    )
    return results


def _all_checks_passed(checks: Sequence[CheckResult]) -> bool:
    return not any(check.critical_failure for check in checks)


def _result_status(checks: Sequence[CheckResult]) -> str:
    if any(check.critical_failure for check in checks):
        return "REJECTED"
    if any(check.status in ("WARN", "WARNING") for check in checks):
        return "WARNING"
    return "COMPLETE"


def _insert_control_rows(
    conn: psycopg.Connection,
    context: LoadContext,
    status: str,
    pre_result: str,
    post_result: str | None,
    error_code: str | None = None,
    error_message: str | None = None,
) -> None:
    finished = datetime.now(timezone.utc)
    duration = (finished - context.started_at).total_seconds()
    received = sum(t.received for t in context.tables.values())
    inserted = sum(t.inserted for t in context.tables.values())
    updated = sum(t.updated for t in context.tables.values())
    unchanged = sum(t.unchanged for t in context.tables.values())
    rejected = sum(t.rejected for t in context.tables.values())
    published_at = finished if status == "COMPLETE" else None
    conn.execute(
        """
        INSERT INTO ctl.load_batch (
            load_run_id, transformation_run_id, batch_id, batch_date,
            batch_window, status, load_start_ts, load_end_ts, load_duration_sec,
            records_received, records_inserted, records_updated,
            records_unchanged, records_rejected, pre_load_result,
            post_load_result, error_code, error_message, load_code_version,
            attempt_no, target_schema, published_at, created_at
        )
        VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
        )
        ON CONFLICT (load_run_id) DO UPDATE SET
            status = EXCLUDED.status,
            load_end_ts = EXCLUDED.load_end_ts,
            load_duration_sec = EXCLUDED.load_duration_sec,
            records_received = EXCLUDED.records_received,
            records_inserted = EXCLUDED.records_inserted,
            records_updated = EXCLUDED.records_updated,
            records_unchanged = EXCLUDED.records_unchanged,
            records_rejected = EXCLUDED.records_rejected,
            pre_load_result = EXCLUDED.pre_load_result,
            post_load_result = EXCLUDED.post_load_result,
            error_code = EXCLUDED.error_code,
            error_message = EXCLUDED.error_message,
            published_at = EXCLUDED.published_at
        """,
        (
            context.run_id,
            context.transformation_run_id,
            context.batch_id,
            context.run_date,
            context.batch_window,
            status,
            context.started_at,
            finished,
            duration,
            received,
            inserted,
            updated,
            unchanged,
            rejected,
            pre_result,
            post_result,
            error_code,
            error_message,
            LOAD_CODE_VERSION,
            context.attempt_no,
            "mart",
            published_at,
            finished,
        ),
    )
    for table_name, stats in context.tables.items():
        conn.execute(
            """
            INSERT INTO ctl.load_table_log (
                load_run_id, table_name, load_type, load_start_ts, load_end_ts,
                load_duration_sec, records_received, records_inserted,
                records_updated, records_unchanged, records_rejected, status,
                error_code, error_message
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (load_run_id, table_name) DO UPDATE SET
                load_end_ts = EXCLUDED.load_end_ts,
                load_duration_sec = EXCLUDED.load_duration_sec,
                records_received = EXCLUDED.records_received,
                records_inserted = EXCLUDED.records_inserted,
                records_updated = EXCLUDED.records_updated,
                records_unchanged = EXCLUDED.records_unchanged,
                records_rejected = EXCLUDED.records_rejected,
                status = EXCLUDED.status,
                error_code = EXCLUDED.error_code,
                error_message = EXCLUDED.error_message
            """,
            (
                context.run_id,
                table_name,
                stats.load_type,
                context.started_at,
                finished,
                stats.duration_sec,
                stats.received,
                stats.inserted,
                stats.updated,
                stats.unchanged,
                stats.rejected,
                "REJECTED" if status == "REJECTED" else stats.status,
                stats.error_code,
                stats.error_message,
            ),
        )


def _build_rejections(
    handover: Handover | None,
    context: LoadContext,
    checks: Sequence[CheckResult],
    code: str,
    message: str,
) -> list[dict[str, Any]]:
    detected_at = datetime.now(timezone.utc)
    rows: list[dict[str, Any]] = []
    failing = [check for check in checks if check.critical_failure]
    for check in failing[:20]:
        rows.append(
            {
                "load_run_id": context.run_id,
                "batch_id": context.batch_id,
                "source_table": "batch",
                "source_key": context.batch_id,
                "check_id": check.check_id,
                "reason": f"{check.description}: {check.details}"[:2000],
                "raw_record": json.dumps(
                    {"check": check.check_id, "details": check.details}
                ),
                "detected_at": detected_at,
            }
        )
    if handover and handover.frames.get("fact_sales") is not None:
        fact = handover.frames["fact_sales"]
        dims = {
            "customer_key": set(
                handover.frames["dim_customer"]["customer_key"].to_list()
            )
            | {0},
            "item_key": set(handover.frames["dim_item"]["item_key"].to_list())
            | {0},
            "rental_date_key": set(
                handover.frames["dim_date"]["date_key"].to_list()
            )
            | {0},
            "due_date_key": set(
                handover.frames["dim_date"]["date_key"].to_list()
            )
            | {0},
            "return_date_key": set(
                handover.frames["dim_date"]["date_key"].to_list()
            )
            | {0, None},
        }
        for column, allowed in dims.items():
            for row in fact.iter_rows(named=True):
                value = row.get(column)
                if value not in allowed:
                    rows.append(
                        {
                            "load_run_id": context.run_id,
                            "batch_id": context.batch_id,
                            "source_table": "fact_sales",
                            "source_key": str(row.get("transaction_id")),
                            "check_id": "PO-05",
                            "reason": f"{column}={value} has no dimension reference",
                            "raw_record": json.dumps(
                                {"transaction_id": row.get("transaction_id"), column: value}
                            ),
                            "detected_at": detected_at,
                        }
                    )
    if not rows:
        rows.append(
            {
                "load_run_id": context.run_id,
                "batch_id": context.batch_id,
                "source_table": "batch",
                "source_key": context.batch_id,
                "check_id": "LOAD",
                "reason": f"{code}: {message}"[:2000],
                "raw_record": json.dumps({"error_code": code, "error": message}),
                "detected_at": detected_at,
            }
        )
    return rows


def _write_rejection_file(
    data_dir: Path, run_date: date, rows: Sequence[dict[str, Any]]
) -> str | None:
    if not rows:
        return None
    partition = Path(data_dir) / "rejected" / "load" / f"dt={run_date.isoformat()}"
    partition.mkdir(parents=True, exist_ok=True)
    path = partition / "load_rejections.parquet"
    try:
        pl.DataFrame(rows, schema=REJECTION_SCHEMA).write_parquet(
            path, compression="zstd"
        )
        return str(path)
    except Exception:
        logger.exception("failed to write load rejection parquet")
        return None


def _write_rejections_to_ctl(
    conn: psycopg.Connection, rows: Sequence[dict[str, Any]]
) -> None:
    for row in rows:
        conn.execute(
            """
            INSERT INTO ctl.load_rejection (
                load_run_id, batch_id, source_table, source_key, check_id,
                reason, raw_record, detected_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                row["load_run_id"],
                row["batch_id"],
                row["source_table"],
                row["source_key"],
                row["check_id"],
                row["reason"],
                Jsonb(json.loads(row["raw_record"])),
                row["detected_at"],
            ),
        )


def _make_result(
    context: LoadContext,
    status: str,
    checks: Sequence[CheckResult],
    error_code: str | None = None,
    error_message: str | None = None,
    rejection_file: str | None = None,
) -> LoadResult:
    finished = datetime.now(timezone.utc)
    return LoadResult(
        status=status,
        run_id=context.run_id,
        batch_id=context.batch_id,
        run_date=context.run_date,
        attempt_no=context.attempt_no,
        started_at=context.started_at,
        finished_at=finished,
        duration_sec=(finished - context.started_at).total_seconds(),
        tables=dict(context.tables),
        checks=list(checks),
        error_code=error_code,
        error_message=error_message,
        rejection_file=rejection_file,
    )


def execute_load(
    target_url: str | None = None,
    data_dir: Path | None = None,
    run_date: date | None = None,
    force_rerun: bool = False,
    preload_check: PreloadCheck | None = None,
    postload_check: PostloadCheck | None = None,
) -> LoadResult:
    data_dir = Path(data_dir or DEFAULT_DATA_DIR)
    run_date = run_date or latest_partition(data_dir)
    if run_date is None:
        raise LoadRejected(
            "INPUT_MISSING",
            "no transformed partition found; pass --date",
            "PL-05",
        )

    started_at = datetime.now(timezone.utc)
    loaded_at = datetime.now(timezone.utc)
    manila = started_at.astimezone(MANILA)
    run_id = f"LOAD_{run_date:%Y%m%d}_{manila:%H%M%S}_{uuid.uuid4().hex[:8]}"
    batch_guess = f"BATCH_{run_date:%Y%m%d}"
    context = LoadContext(
        run_id=run_id,
        batch_id=batch_guess,
        transformation_run_id=None,
        run_date=run_date,
        attempt_no=1,
        force_rerun=force_rerun,
        started_at=started_at,
        loaded_at=loaded_at,
        batch_window=None,
    )

    conn = connect_target(target_url)
    handover: Handover | None = None
    try:
        try:
            handover = read_handover(data_dir, run_date)
            context.batch_id = handover.batch_id or batch_guess
            context.transformation_run_id = handover.transformation_run_id
            context.batch_window = handover.batch_window
        except LoadRejected as exc:
            context.attempt_no = _next_attempt(conn, context.batch_id)
            context.pre_checks = [
                CheckResult(exc.check_id, "Handover input", "FAIL", exc.message)
            ]
            context.post_checks = []
            rows = _build_rejections(None, context, context.pre_checks, exc.code, exc.message)
            rejection_file = _write_rejection_file(data_dir, run_date, rows)
            try:
                _insert_control_rows(
                    conn,
                    context,
                    "REJECTED",
                    "FAIL",
                    None,
                    exc.code,
                    exc.message,
                )
                _write_rejections_to_ctl(conn, rows)
            except Exception:
                logger.exception("failed to record rejected pre-load attempt")
            return _make_result(
                context,
                "REJECTED",
                context.pre_checks,
                exc.code,
                exc.message,
                rejection_file,
            )

        context.attempt_no = _next_attempt(conn, context.batch_id)

        if _is_duplicate(conn, context.batch_id) and not force_rerun:
            context.pre_checks = [
                CheckResult(
                    "PL-08",
                    "Duplicate batch",
                    "FAIL",
                    "batch already COMPLETE/WARNING; use --force-rerun",
                )
            ]
            _insert_control_rows(
                conn,
                context,
                "SKIPPED_DUPLICATE",
                "PASS",
                None,
                "DUPLICATE_BATCH",
                "batch already loaded",
            )
            return _make_result(
                context,
                "SKIPPED_DUPLICATE",
                context.pre_checks,
                "DUPLICATE_BATCH",
                "batch already loaded",
            )

        if not _acquire_lock(conn):
            context.pre_checks = [
                CheckResult(
                    "PL-11",
                    "Target lock / busy check",
                    "FAIL",
                    "another load holds the advisory lock",
                    "Warning",
                )
            ]
            return _make_result(
                context,
                "BUSY",
                context.pre_checks,
                "BUSY",
                "another load holds the advisory lock",
            )

        if preload_check is not None:
            try:
                checks = list(preload_check(conn, handover, context))
            except Exception as exc:
                checks = [
                    CheckResult(
                        "PL-01",
                        "Pre-load checks",
                        "FAIL",
                        str(exc).strip().splitlines()[0][:1000],
                    )
                ]
        else:
            checks = handover_checks(handover, run_date)
            checks.extend(_basic_target_checks(conn, handover))
        context.pre_checks = checks
        pre_status = _result_status(checks)
        if pre_status == "REJECTED":
            failed = next(check for check in checks if check.critical_failure)
            error_code = failed.check_id
            error_message = f"{failed.description}: {failed.details}"
            rows = _build_rejections(
                handover, context, checks, error_code, error_message
            )
            rejection_file = _write_rejection_file(data_dir, run_date, rows)
            try:
                _insert_control_rows(
                    conn,
                    context,
                    "REJECTED",
                    "FAIL",
                    None,
                    error_code,
                    error_message,
                )
                _write_rejections_to_ctl(conn, rows)
            except Exception:
                logger.exception("failed to record rejected pre-load attempt")
            return _make_result(
                context,
                "REJECTED",
                checks,
                error_code,
                error_message,
                rejection_file,
            )

        pre_result = (
            "WARNING"
            if any(c.status in ("WARN", "WARNING") for c in checks)
            else "PASS"
        )
        try:
            with conn.transaction():
                context.tables = _load_into_transaction(conn, handover, context)
                _insert_control_rows(
                    conn,
                    context,
                    "LOADING",
                    pre_result,
                    None,
                )
                if postload_check is not None:
                    post_checks = list(
                        postload_check(conn, handover, context)
                    )
                else:
                    post_checks = _basic_post_checks(conn, handover, context)
                context.post_checks = post_checks
                post_status = _result_status(post_checks)
                if post_status == "REJECTED":
                    failed = next(
                        check for check in post_checks if check.critical_failure
                    )
                    raise LoadRejected(
                        failed.check_id,
                        f"{failed.description}: {failed.details}",
                        failed.check_id,
                        failed.details,
                    )
                final_status = (
                    "WARNING"
                    if pre_result == "WARNING" or post_status == "WARNING"
                    else "COMPLETE"
                )
                post_result = (
                    "WARNING" if post_status == "WARNING" else "PASS"
                )
                _insert_control_rows(
                    conn,
                    context,
                    final_status,
                    pre_result,
                    post_result,
                )
            return _make_result(
                context,
                final_status,
                list(checks) + list(post_checks),
            )
        except LoadRejected as exc:
            rows = _build_rejections(
                handover,
                context,
                context.post_checks,
                exc.code,
                exc.message,
            )
            rejection_file = _write_rejection_file(data_dir, run_date, rows)
            try:
                _insert_control_rows(
                    conn,
                    context,
                    "REJECTED",
                    pre_result,
                    "FAIL",
                    exc.code,
                    exc.message,
                )
                _write_rejections_to_ctl(conn, rows)
            except Exception:
                logger.exception("failed to record rejected load attempt")
            return _make_result(
                context,
                "REJECTED",
                list(checks) + list(context.post_checks),
                exc.code,
                exc.message,
                rejection_file,
            )
        except psycopg.Error as exc:
            sqlstate = getattr(exc, "sqlstate", None)
            transient = isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)) or sqlstate in {
                "08001",
                "08006",
                "57014",
                "57P01",
                "57P02",
                "57P03",
                "55P03",
            }
            code = "TRANSIENT_DB_ERROR" if transient else "DB_ERROR"
            message = str(exc).strip().splitlines()[0][:1000]
            rows = _build_rejections(
                handover, context, context.post_checks, code, message
            )
            rejection_file = _write_rejection_file(data_dir, run_date, rows)
            try:
                _insert_control_rows(
                    conn,
                    context,
                    "REJECTED",
                    pre_result,
                    "FAIL",
                    code,
                    message,
                )
                _write_rejections_to_ctl(conn, rows)
            except Exception:
                logger.exception("failed to record rejected load attempt")
            return _make_result(
                context,
                "REJECTED",
                list(checks) + list(context.post_checks),
                code,
                message,
                rejection_file,
            )
        except Exception as exc:
            code = "LOAD_ERROR"
            message = str(exc).strip().splitlines()[0][:1000]
            rows = _build_rejections(
                handover, context, context.post_checks, code, message
            )
            rejection_file = _write_rejection_file(data_dir, run_date, rows)
            try:
                _insert_control_rows(
                    conn,
                    context,
                    "REJECTED",
                    pre_result,
                    "FAIL",
                    code,
                    message,
                )
                _write_rejections_to_ctl(conn, rows)
            except Exception:
                logger.exception("failed to record rejected load attempt")
            return _make_result(
                context,
                "REJECTED",
                list(checks) + list(context.post_checks),
                code,
                message,
                rejection_file,
            )
    finally:
        _release_lock(conn)
        conn.close()
