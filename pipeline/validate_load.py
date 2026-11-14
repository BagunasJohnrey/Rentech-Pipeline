"""Stage 3 pre-load and post-load validation checks."""
from __future__ import annotations

import math
import os
import re
import time
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable, Sequence

import psycopg

from .load import (
    CheckResult,
    Handover,
    LoadContext,
    TableLoadStats,
    TARGET_COLUMNS,
    TARGET_KEYS,
    handover_checks,
)

INT32_MAX = 2_147_483_647
INT64_MAX = 9_223_372_036_854_775_807

TARGET_CONTRACT = {
    "dim_customer": {
        "customer_key": "bigint",
        "customer_id": "text",
        "name": "text",
        "name_valid": "boolean",
        "phone": "text",
        "phone_valid": "boolean",
        "has_phone": "boolean",
        "address": "text",
        "address_valid": "boolean",
        "preferences": "text[]",
        "preference_count": "integer",
        "potential_duplicate_customer": "boolean",
        "created_at": "timestamptz",
        "updated_at": "timestamptz",
        "is_current": "boolean",
        "load_batch_id": "text",
        "loaded_at": "timestamptz",
    },
    "dim_item": {
        "item_key": "bigint",
        "item_id": "text",
        "name": "text",
        "category": "text",
        "source_category": "text",
        "price": "numeric",
        "effective_price": "numeric",
        "on_sale": "boolean",
        "discount_pct": "numeric",
        "sale_price": "numeric",
        "sale_ends_at": "date",
        "status": "text",
        "is_deleted": "boolean",
        "is_test_item": "boolean",
        "sale_flag_inconsistent": "boolean",
        "created_at": "timestamptz",
        "updated_at": "timestamptz",
        "is_current": "boolean",
        "load_batch_id": "text",
        "loaded_at": "timestamptz",
    },
    "dim_date": {
        "date_key": "integer",
        "date": "date",
        "year": "smallint",
        "quarter": "smallint",
        "month": "smallint",
        "month_name": "text",
        "day": "smallint",
        "day_of_week": "smallint",
        "day_name": "text",
        "week_of_year": "smallint",
        "is_weekend": "boolean",
        "is_holiday": "boolean",
        "load_batch_id": "text",
        "loaded_at": "timestamptz",
    },
    "fact_sales": {
        "sales_key": "bigint",
        "transaction_id": "text",
        "customer_key": "bigint",
        "customer_id": "text",
        "item_key": "bigint",
        "item_id": "text",
        "rental_date_key": "integer",
        "rental_date": "date",
        "due_date_key": "integer",
        "due_date": "date",
        "return_date_key": "integer",
        "return_date": "date",
        "is_returned": "boolean",
        "status": "text",
        "rental_days": "integer",
        "actual_rental_days": "integer",
        "overdue_days": "integer",
        "is_overdue": "boolean",
        "is_future_booking": "boolean",
        "rental_fee": "numeric",
        "payment_total": "numeric",
        "payment_count": "integer",
        "balance_due": "numeric",
        "overpayment_amount": "numeric",
        "source_balance": "numeric",
        "ledger_mismatch": "boolean",
        "latest_payment_date": "date",
        "created_at": "timestamptz",
        "updated_at": "timestamptz",
        "load_batch_id": "text",
        "loaded_at": "timestamptz",
    },
    "agg_daily_category_sales": {
        "date_key": "integer",
        "category_key": "bigint",
        "category": "text",
        "rental_count": "integer",
        "returned_count": "integer",
        "total_rental_fee": "numeric",
        "total_payment": "numeric",
        "total_balance_due": "numeric",
        "total_overpayment": "numeric",
        "load_batch_id": "text",
        "loaded_at": "timestamptz",
    },
    "excluded_sales": {
        "exclusion_id": "bigint",
        "transaction_id": "text",
        "customer_id": "text",
        "item_id": "text",
        "rental_date": "date",
        "rental_fee": "numeric",
        "exclusion_reason": "text",
        "rule_id": "text",
        "excluded_at": "timestamptz",
        "transformation_run_id": "text",
        "load_batch_id": "text",
        "loaded_at": "timestamptz",
    },
    "excluded_payments": {
        "exclusion_id": "bigint",
        "payment_id": "text",
        "transaction_id": "text",
        "amount": "numeric",
        "method": "text",
        "status": "text",
        "created_at": "timestamptz",
        "exclusion_reason": "text",
        "rule_id": "text",
        "excluded_at": "timestamptz",
        "transformation_run_id": "text",
        "load_batch_id": "text",
        "loaded_at": "timestamptz",
    },
}

TARGET_PKS = {
    "dim_customer": ["customer_key"],
    "dim_item": ["item_key"],
    "dim_date": ["date_key"],
    "fact_sales": ["sales_key"],
    "agg_daily_category_sales": ["date_key", "category_key"],
    "excluded_sales": ["exclusion_id"],
    "excluded_payments": ["exclusion_id"],
}

TARGET_UNIQUES = {
    "dim_customer": [["customer_id"]],
    "dim_item": [["item_id"]],
    "fact_sales": [["transaction_id"]],
}

TARGET_FKS = [
    ("fact_sales", "customer_key", "mart.dim_customer", "customer_key"),
    ("fact_sales", "item_key", "mart.dim_item", "item_key"),
    ("fact_sales", "rental_date_key", "mart.dim_date", "date_key"),
    ("fact_sales", "due_date_key", "mart.dim_date", "date_key"),
    ("fact_sales", "return_date_key", "mart.dim_date", "date_key"),
    ("agg_daily_category_sales", "date_key", "mart.dim_date", "date_key"),
]

SOURCE_REQUIRED = {
    "dim_customer": [
        "customer_key",
        "customer_id",
        "name_valid",
        "phone_valid",
        "has_phone",
        "address",
        "address_valid",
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
        "price",
        "effective_price",
        "on_sale",
        "discount_pct",
        "status",
        "is_deleted",
        "is_test_item",
        "sale_flag_inconsistent",
        "created_at",
        "updated_at",
        "is_current",
    ],
    "dim_date": [
        column
        for column in TARGET_CONTRACT["dim_date"]
        if column not in {"load_batch_id", "loaded_at"}
    ],
    "fact_sales": [
        "sales_key",
        "transaction_id",
        "rental_date_key",
        "rental_date",
        "due_date_key",
        "due_date",
        "is_returned",
        "status",
        "rental_days",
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
        "created_at",
        "updated_at",
    ],
    "agg_daily_category_sales": [
        column
        for column in TARGET_CONTRACT["agg_daily_category_sales"]
        if column not in {"load_batch_id", "loaded_at"}
    ],
    "excluded_sales": [
        "exclusion_id",
        "transaction_id",
        "rental_fee",
        "exclusion_reason",
        "rule_id",
        "excluded_at",
    ],
    "excluded_payments": [
        "exclusion_id",
        "payment_id",
        "transaction_id",
        "amount",
        "exclusion_reason",
        "rule_id",
        "excluded_at",
    ],
}

MONEY_COLUMNS = {
    "dim_item": ["price", "effective_price", "discount_pct", "sale_price"],
    "fact_sales": [
        "rental_fee",
        "payment_total",
        "balance_due",
        "overpayment_amount",
        "source_balance",
    ],
    "agg_daily_category_sales": [
        "total_rental_fee",
        "total_payment",
        "total_balance_due",
        "total_overpayment",
    ],
    "excluded_sales": ["rental_fee"],
    "excluded_payments": ["amount"],
}

TARGET_REQUIRED_COLUMNS = {
    "dim_customer": [
        column
        for column in TARGET_CONTRACT["dim_customer"]
        if column not in {"name", "phone", "preferences"}
    ],
    "dim_item": [
        column
        for column in TARGET_CONTRACT["dim_item"]
        if column not in {"source_category", "sale_price", "sale_ends_at"}
    ],
    "dim_date": list(TARGET_CONTRACT["dim_date"]),
    "fact_sales": [
        column
        for column in TARGET_CONTRACT["fact_sales"]
        if column
        not in {
            "customer_id",
            "item_id",
            "return_date_key",
            "return_date",
            "actual_rental_days",
            "latest_payment_date",
        }
    ],
    "agg_daily_category_sales": list(
        TARGET_CONTRACT["agg_daily_category_sales"]
    ),
    "excluded_sales": [
        column
        for column in TARGET_CONTRACT["excluded_sales"]
        if column not in {"customer_id", "item_id", "rental_date"}
    ],
    "excluded_payments": [
        column
        for column in TARGET_CONTRACT["excluded_payments"]
        if column
        not in {
            "method",
            "status",
            "created_at",
            "transformation_run_id",
        }
    ],
}

PG_TYPE_MAP = {
    "timestamp with time zone": "timestamptz",
    "ARRAY": "text[]",
}


def _result(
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


def _scalar(conn: psycopg.Connection, query: str, params: Sequence[Any] = ()) -> Any:
    if params:
        row = conn.execute(query, params).fetchone()
    else:
        row = conn.execute(query).fetchone()
    return row[0] if row else None


def _normalised_type(data_type: str, udt_name: str) -> str:
    if data_type == "ARRAY":
        return "text[]" if udt_name == "_text" else udt_name
    return PG_TYPE_MAP.get(data_type, data_type)


def _target_columns(
    conn: psycopg.Connection, table: str
) -> dict[str, str]:
    rows = conn.execute(
        """
        SELECT column_name, data_type, udt_name
        FROM information_schema.columns
        WHERE table_schema = 'mart' AND table_name = %s
        """,
        (table,),
    ).fetchall()
    return {
        row[0]: _normalised_type(row[1], row[2])
        for row in rows
    }


def _primary_key(conn: psycopg.Connection, table: str) -> list[str]:
    rows = conn.execute(
        """
        SELECT a.attname
        FROM pg_index AS i
        JOIN pg_attribute AS a
          ON a.attrelid = i.indrelid
         AND a.attnum = ANY(i.indkey::smallint[])
        WHERE i.indrelid = to_regclass(%s) AND i.indisprimary
        ORDER BY a.attname
        """,
        (f"mart.{table}",),
    ).fetchall()
    return sorted(row[0] for row in rows)


def _unique_keys(conn: psycopg.Connection, table: str) -> list[list[str]]:
    rows = conn.execute(
        """
        SELECT i.indexrelid, a.attname
        FROM pg_index AS i
        JOIN pg_attribute AS a
          ON a.attrelid = i.indrelid
         AND a.attnum = ANY(i.indkey::smallint[])
        WHERE i.indrelid = to_regclass(%s)
          AND i.indisunique
          AND NOT i.indisprimary
        ORDER BY i.indexrelid, a.attname
        """,
        (f"mart.{table}",),
    ).fetchall()
    grouped: dict[int, list[str]] = {}
    for index_id, column in rows:
        grouped.setdefault(index_id, []).append(column)
    return [sorted(columns) for columns in grouped.values()]


def _foreign_keys(
    conn: psycopg.Connection, table: str
) -> set[tuple[str, str, str]]:
    rows = conn.execute(
        """
        SELECT
            child.attname,
            parent_ns.nspname || '.' || parent.relname,
            parent_att.attname
        FROM pg_constraint AS c
        JOIN pg_class AS child_rel ON child_rel.oid = c.conrelid
        JOIN pg_namespace AS child_ns ON child_ns.oid = child_rel.relnamespace
        JOIN pg_class AS parent ON parent.oid = c.confrelid
        JOIN pg_namespace AS parent_ns ON parent_ns.oid = parent.relnamespace
        JOIN pg_attribute AS child
          ON child.attrelid = c.conrelid
         AND child.attnum = ANY(c.conkey)
        JOIN pg_attribute AS parent_att
          ON parent_att.attrelid = c.confrelid
         AND parent_att.attnum = ANY(c.confkey)
        WHERE child_ns.nspname = 'mart'
          AND child_rel.relname = %s
          AND c.contype = 'f'
        """,
        (table,),
    ).fetchall()
    return {(row[0], row[1], row[2]) for row in rows}


def _finite(value: Any) -> bool:
    if value is None:
        return True
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def _preview_cast_checks(handover: Handover) -> list[str]:
    errors: list[str] = []
    for table, columns in TARGET_CONTRACT.items():
        frame = handover.frames[table]
        expected = [
            column for column in columns if column not in {"load_batch_id", "loaded_at"}
        ]
        missing = [column for column in expected if column not in frame.columns]
        if missing:
            errors.append(f"{table}: missing source columns {missing}")
            continue
        for column in SOURCE_REQUIRED[table]:
            if column not in frame.columns:
                errors.append(f"{table}: missing required source column {column}")
                continue
            nulls = int(frame[column].null_count())
            if nulls:
                errors.append(f"{table}.{column}: {nulls} NULL values")
        for column in MONEY_COLUMNS.get(table, []):
            if column not in frame.columns:
                continue
            values = frame[column].to_list()
            invalid = [value for value in values if not _finite(value)]
            negative = [value for value in values if value is not None and value < 0]
            if invalid:
                errors.append(f"{table}.{column}: {len(invalid)} non-finite values")
            if negative:
                errors.append(f"{table}.{column}: {len(negative)} negative values")
        for column in ("date_key", "rental_date_key", "due_date_key", "return_date_key"):
            if column not in frame.columns:
                continue
            values = [
                value
                for value in frame[column].to_list()
                if value is not None
            ]
            if any(value <= 0 or value > INT32_MAX for value in values):
                errors.append(f"{table}.{column}: value outside INTEGER range")
        for column in ("customer_key", "item_key", "sales_key", "exclusion_id", "category_key"):
            if column not in frame.columns:
                continue
            values = [
                value
                for value in frame[column].to_list()
                if value is not None
            ]
            if any(value < 0 or value > INT64_MAX for value in values):
                errors.append(f"{table}.{column}: value outside BIGINT range")
    return errors


def run_preload_checks(
    conn: psycopg.Connection,
    handover: Handover,
    context: LoadContext,
) -> list[CheckResult]:
    results = handover_checks(handover, context.run_date)

    start = time.perf_counter()
    try:
        conn.execute("SET statement_timeout = '5s'")
        conn.execute("SELECT 1")
        elapsed = time.perf_counter() - start
        results.append(
            _result(
                "PL-01",
                "Target connection",
                elapsed <= 5.0,
                f"SELECT 1 completed in {elapsed:.3f}s over the session connection",
            )
        )
    except psycopg.Error as exc:
        results.append(
            _result("PL-01", "Target connection", False, str(exc).splitlines()[0])
        )
    finally:
        try:
            conn.execute("SET statement_timeout = 0")
        except psycopg.Error:
            pass

    privilege_errors = []
    for schema in ("mart", "ctl"):
        if not _scalar(
            conn,
            "SELECT has_schema_privilege(current_user, %s, 'USAGE')",
            (schema,),
        ):
            privilege_errors.append(f"USAGE on {schema}")
    for table in TARGET_CONTRACT:
        if not _scalar(
            conn,
            "SELECT has_table_privilege(current_user, %s, 'INSERT,UPDATE,DELETE,SELECT')",
            (f"mart.{table}",),
        ):
            privilege_errors.append(f"DML on mart.{table}")
    for table in ("ctl.load_batch", "ctl.load_table_log", "ctl.load_rejection"):
        if not _scalar(
            conn,
            "SELECT has_table_privilege(current_user, %s, 'INSERT,UPDATE,DELETE,SELECT')",
            (table,),
        ):
            privilege_errors.append(f"DML on {table}")
    for sequence in (
        "ctl.load_table_log_load_table_id_seq",
        "ctl.load_rejection_rejection_id_seq",
    ):
        if not _scalar(
            conn,
            "SELECT has_sequence_privilege(current_user, %s, 'USAGE,SELECT')",
            (sequence,),
        ):
            privilege_errors.append(f"USAGE on {sequence}")
    try:
        with conn.transaction():
            conn.execute(
                "CREATE TEMP TABLE _rentech_privcheck (id integer) "
                "ON COMMIT DROP"
            )
    except psycopg.Error as exc:
        privilege_errors.append(f"temporary table: {str(exc).splitlines()[0]}")
    results.append(
        _result(
            "PL-02",
            "Write permissions",
            not privilege_errors,
            "; ".join(privilege_errors) or "loader can write mart, ctl, and temp staging",
        )
    )

    contract_errors = []
    for table, expected in TARGET_CONTRACT.items():
        actual = _target_columns(conn, table)
        if not actual:
            contract_errors.append(f"mart.{table}: table missing")
            continue
        missing = sorted(set(expected) - set(actual))
        extra = sorted(set(actual) - set(expected))
        type_errors = [
            f"{column}: expected {expected[column]}, found {actual[column]}"
            for column in expected
            if column in actual and actual[column] != expected[column]
        ]
        if missing:
            contract_errors.append(f"mart.{table}: missing columns {missing}")
        if extra:
            contract_errors.append(f"mart.{table}: unexpected columns {extra}")
        if type_errors:
            contract_errors.append(f"mart.{table}: {'; '.join(type_errors)}")
    for table, expected in TARGET_PKS.items():
        actual = _primary_key(conn, table)
        if actual != sorted(expected):
            contract_errors.append(
                f"mart.{table}: PK expected {sorted(expected)}, found {actual}"
            )
    for table, expected_sets in TARGET_UNIQUES.items():
        actual_sets = [sorted(columns) for columns in _unique_keys(conn, table)]
        for expected in expected_sets:
            if sorted(expected) not in actual_sets:
                contract_errors.append(
                    f"mart.{table}: missing unique key {expected}"
                )
    for table in TARGET_CONTRACT:
        actual_fks = _foreign_keys(conn, table)
        expected_fks = {
            (child_col, parent, parent_col)
            for child, child_col, parent, parent_col in TARGET_FKS
            if child == table
        }
        missing_fks = expected_fks - actual_fks
        if missing_fks:
            contract_errors.append(
                f"mart.{table}: missing FKs {sorted(missing_fks)}"
            )
    results.append(
        _result(
            "PL-03",
            "Target schema contract",
            not contract_errors,
            "; ".join(contract_errors) or "target tables, columns, PKs, and FKs match",
        )
    )

    duplicate = _scalar(
        conn,
        """
        SELECT 1 FROM ctl.load_batch
        WHERE batch_id = %s
          AND load_run_id <> %s
          AND status IN ('COMPLETE', 'WARNING')
        LIMIT 1
        """,
        (context.batch_id, context.run_id),
    )
    duplicate_ok = duplicate is None or context.force_rerun
    results.append(
        _result(
            "PL-08",
            "Duplicate batch",
            duplicate_ok,
            "duplicate found; --force-rerun supplied"
            if duplicate is not None and context.force_rerun
            else ("duplicate found" if duplicate is not None else "no completed batch"),
        )
    )

    unknown_missing = [
        f"mart.{table}({key}=0)"
        for table, key in (
            ("dim_customer", "customer_key"),
            ("dim_item", "item_key"),
            ("dim_date", "date_key"),
        )
        if _scalar(conn, f"SELECT 1 FROM mart.{table} WHERE {key} = 0") is None
    ]
    results.append(
        _result(
            "PL-09",
            "Unknown members present",
            not unknown_missing,
            f"missing={unknown_missing}" if unknown_missing else "unknown keys 0 exist",
        )
    )

    database_size = int(_scalar(conn, "SELECT pg_database_size(current_database())"))
    input_size = sum(
        path.stat().st_size for path in handover.partition.rglob("*.parquet")
    )
    quota = int(os.getenv("RENTECH_DB_QUOTA_BYTES", "0") or 0)
    storage_ok = quota <= 0 or database_size < int(quota * 0.8)
    results.append(
        _result(
            "PL-10",
            "Storage capacity",
            storage_ok,
            f"database_size={database_size} input_size={input_size} quota={quota}",
        )
    )

    lock_held = bool(
        _scalar(
            conn,
            """
            SELECT count(*) FROM pg_locks
            WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND granted
            """,
        )
    )
    blocking = int(
        _scalar(
            conn,
            """
            SELECT count(*) FROM pg_stat_activity
            WHERE state = 'active'
              AND query_start < now() - interval '60 seconds'
              AND pid <> pg_backend_pid()
              AND query ILIKE '%mart.%'
            """,
        )
    )
    results.append(
        _result(
            "PL-11",
            "Target lock / busy check",
            lock_held and not blocking,
            f"advisory_lock={lock_held}; long_running_mart_queries={blocking}",
            "Warning" if blocking else "Critical",
            warning=bool(blocking),
        )
    )

    preview_errors = _preview_cast_checks(handover)
    results.append(
        _result(
            "PL-12",
            "Preview cast check",
            not preview_errors,
            "; ".join(preview_errors) or "staged values cast to target types",
        )
    )
    return results


def _reconciliation(ctx: LoadContext) -> list[str]:
    errors = []
    for table, stats in ctx.tables.items():
        if table == "agg_daily_category_sales":
            continue
        if stats.received != stats.loaded + stats.rejected:
            errors.append(
                f"{table}: received={stats.received} loaded={stats.loaded} rejected={stats.rejected}"
            )
    return errors


def _count_rows(conn: psycopg.Connection, query: str) -> int:
    return int(_scalar(conn, query) or 0)


def _row_count_checks(ctx: LoadContext, conn: psycopg.Connection) -> list[str]:
    errors = []
    for table, stats in ctx.tables.items():
        if table == "agg_daily_category_sales":
            continue
        expected_after = stats.target_count_before + stats.inserted
        if table == "fact_sales" and stats.error_message:
            match = re.search(r"cancelled_facts_deleted=(\d+)", stats.error_message)
            if match:
                expected_after -= int(match.group(1))
        if stats.target_count_after != expected_after:
            errors.append(
                f"{table}: before={stats.target_count_before} inserted={stats.inserted} "
                f"deleted={stats.target_count_before + stats.inserted - stats.target_count_after} "
                f"after={stats.target_count_after} expected={expected_after}"
            )
        if stats.loaded != stats.received:
            errors.append(
                f"{table}: loaded={stats.loaded} received={stats.received}"
            )
    return errors


def _batched_nulls(conn: psycopg.Connection) -> list[str]:
    errors = []
    for table, columns in TARGET_REQUIRED_COLUMNS.items():
        keys = TARGET_KEYS[table]
        if table == "agg_daily_category_sales":
            source = "stg_affected_dates"
            condition = " AND ".join(f"t.{column} IS NULL" for column in columns)
            count = _count_rows(
                conn,
                f"SELECT count(*) FROM mart.{table} AS t "
                f"WHERE {condition}",
            )
        else:
            condition = " OR ".join(f"t.{column} IS NULL" for column in columns)
            count = _count_rows(
                conn,
                f"SELECT count(*) FROM mart.{table} AS t "
                f"JOIN stg_{table} AS s USING ({', '.join(keys)}) "
                f"WHERE {condition}",
            )
        if count:
            errors.append(f"{table}: {count} rows with NULL required columns")
    return errors


def _amount_errors(conn: psycopg.Connection) -> list[str]:
    source = conn.execute(
        """
        SELECT
            COALESCE(sum(rental_fee), 0),
            COALESCE(sum(payment_total), 0),
            COALESCE(sum(balance_due), 0),
            COALESCE(sum(overpayment_amount), 0)
        FROM stg_fact_sales
        """
    ).fetchone()
    target = conn.execute(
        """
        SELECT
            COALESCE(sum(f.rental_fee), 0),
            COALESCE(sum(f.payment_total), 0),
            COALESCE(sum(f.balance_due), 0),
            COALESCE(sum(f.overpayment_amount), 0)
        FROM mart.fact_sales AS f
        JOIN stg_fact_sales AS s USING (sales_key)
        """
    ).fetchone()
    names = ("rental_fee", "payment_total", "balance_due", "overpayment_amount")
    errors = []
    for name, source_value, target_value in zip(names, source, target):
        if abs(Decimal(source_value) - Decimal(target_value)) > Decimal("0.01"):
            errors.append(f"{name}: source={source_value} target={target_value}")
    return errors


def _aggregate_mismatches(conn: psycopg.Connection) -> int:
    return _count_rows(
        conn,
        """
        WITH recomp AS (
            SELECT
                f.rental_date_key AS date_key,
                c.category_key,
                i.category,
                count(*)::integer AS rental_count,
                count(*) FILTER (WHERE f.is_returned)::integer AS returned_count,
                COALESCE(sum(f.rental_fee), 0)::numeric(14, 2) AS total_rental_fee,
                COALESCE(sum(f.payment_total), 0)::numeric(14, 2) AS total_payment,
                COALESCE(sum(f.balance_due), 0)::numeric(14, 2) AS total_balance_due,
                COALESCE(sum(f.overpayment_amount), 0)::numeric(14, 2) AS total_overpayment
            FROM mart.fact_sales AS f
            JOIN mart.dim_item AS i ON i.item_key = f.item_key
            JOIN stg_category AS c ON c.category = i.category
            WHERE f.rental_date_key IN (
                SELECT date_key FROM stg_affected_dates
            )
            GROUP BY f.rental_date_key, c.category_key, i.category
        ),
        actual AS (
            SELECT
                a.date_key,
                a.category_key,
                a.category,
                a.rental_count,
                a.returned_count,
                a.total_rental_fee,
                a.total_payment,
                a.total_balance_due,
                a.total_overpayment
            FROM mart.agg_daily_category_sales AS a
            JOIN stg_affected_dates AS d USING (date_key)
        )
        SELECT count(*)
        FROM recomp AS r
        FULL OUTER JOIN actual AS a
          ON a.date_key = r.date_key
         AND a.category_key = r.category_key
        WHERE a.date_key IS NULL
           OR r.date_key IS NULL
           OR r.category IS DISTINCT FROM a.category
           OR r.rental_count IS DISTINCT FROM a.rental_count
           OR r.returned_count IS DISTINCT FROM a.returned_count
           OR abs(COALESCE(r.total_rental_fee, 0) - COALESCE(a.total_rental_fee, 0)) > 0.01
           OR abs(COALESCE(r.total_payment, 0) - COALESCE(a.total_payment, 0)) > 0.01
           OR abs(COALESCE(r.total_balance_due, 0) - COALESCE(a.total_balance_due, 0)) > 0.01
           OR abs(COALESCE(r.total_overpayment, 0) - COALESCE(a.total_overpayment, 0)) > 0.01
        """,
    )


def _duplicate_errors(conn: psycopg.Connection) -> list[str]:
    errors = []
    for table, keys in TARGET_PKS.items():
        count = _count_rows(
            conn,
            f"""
            SELECT count(*) FROM (
                SELECT {", ".join(keys)}
                FROM mart.{table}
                GROUP BY {", ".join(keys)}
                HAVING count(*) > 1
            ) AS duplicates
            """,
        )
        if count:
            errors.append(f"{table}: {count} duplicate PK groups")
    fact_duplicates = _count_rows(
        conn,
        """
        SELECT count(*) FROM (
            SELECT transaction_id
            FROM mart.fact_sales
            GROUP BY transaction_id
            HAVING count(*) > 1
        ) AS duplicates
        """,
    )
    if fact_duplicates:
        errors.append(f"fact_sales: {fact_duplicates} duplicate transaction_id groups")
    return errors


def _orphan_errors(conn: psycopg.Connection) -> list[str]:
    errors = []
    checks = {
        "fact_sales.customer_key": """
            SELECT count(*) FROM mart.fact_sales AS f
            LEFT JOIN mart.dim_customer AS d USING (customer_key)
            WHERE d.customer_key IS NULL
        """,
        "fact_sales.item_key": """
            SELECT count(*) FROM mart.fact_sales AS f
            LEFT JOIN mart.dim_item AS d USING (item_key)
            WHERE d.item_key IS NULL
        """,
        "fact_sales.rental_date_key": """
            SELECT count(*) FROM mart.fact_sales AS f
            LEFT JOIN mart.dim_date AS d ON d.date_key = f.rental_date_key
            WHERE d.date_key IS NULL
        """,
        "fact_sales.due_date_key": """
            SELECT count(*) FROM mart.fact_sales AS f
            LEFT JOIN mart.dim_date AS d ON d.date_key = f.due_date_key
            WHERE d.date_key IS NULL
        """,
        "fact_sales.return_date_key": """
            SELECT count(*) FROM mart.fact_sales AS f
            LEFT JOIN mart.dim_date AS d ON d.date_key = f.return_date_key
            WHERE f.return_date_key IS NOT NULL AND d.date_key IS NULL
        """,
        "agg_daily_category_sales.date_key": """
            SELECT count(*) FROM mart.agg_daily_category_sales AS a
            LEFT JOIN mart.dim_date AS d USING (date_key)
            WHERE d.date_key IS NULL
        """,
    }
    for name, query in checks.items():
        count = _count_rows(conn, query)
        if count:
            errors.append(f"{name}: {count} orphans")
    return errors


def _plausibility(ctx: LoadContext, conn: psycopg.Connection) -> list[str]:
    warnings = []
    for table, stats in ctx.tables.items():
        if stats.received == 0:
            warnings.append(f"{table}: zero rows")
        if stats.duration_sec > 600:
            warnings.append(f"{table}: duration={stats.duration_sec:.1f}s")
        median = _scalar(
            conn,
            """
            SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY l.records_received)
            FROM ctl.load_table_log AS l
            JOIN ctl.load_batch AS b USING (load_run_id)
            WHERE l.table_name = %s
              AND b.status IN ('COMPLETE', 'WARNING')
              AND b.load_start_ts >= now() - interval '30 days'
            """,
            (table,),
        )
        if median and median > 0:
            loaded = stats.loaded if table != "agg_daily_category_sales" else stats.inserted
            if loaded < median * 0.5 or loaded > median * 1.5:
                warnings.append(
                    f"{table}: loaded={loaded} median_30d={median}"
                )
    return warnings


def _log_completeness(ctx: LoadContext, conn: psycopg.Connection) -> list[str]:
    errors = []
    batches = int(
        _scalar(
            conn,
            "SELECT count(*) FROM ctl.load_batch WHERE load_run_id = %s",
            (ctx.run_id,),
        )
        or 0
    )
    if batches != 1:
        errors.append(f"load_batch rows={batches}")
    tables = int(
        _scalar(
            conn,
            "SELECT count(*) FROM ctl.load_table_log WHERE load_run_id = %s",
            (ctx.run_id,),
        )
        or 0
    )
    if tables != len(ctx.tables):
        errors.append(f"load_table_log rows={tables} expected={len(ctx.tables)}")
    missing = _scalar(
        conn,
        """
        SELECT array_agg(expected.table_name)
        FROM (
            SELECT unnest(%s::text[]) AS table_name
        ) AS expected
        WHERE NOT EXISTS (
            SELECT 1 FROM ctl.load_table_log AS l
            WHERE l.load_run_id = %s AND l.table_name = expected.table_name
        )
        """,
        (list(ctx.tables), ctx.run_id),
    )
    if missing:
        errors.append(f"missing table logs={missing}")
    return errors


def run_postload_checks(
    conn: psycopg.Connection,
    handover: Handover,
    context: LoadContext,
) -> list[CheckResult]:
    results: list[CheckResult] = []

    reconciliation = _reconciliation(context)
    results.append(
        _result(
            "PO-01",
            "Record reconciliation",
            not reconciliation,
            "; ".join(reconciliation) or "received = loaded + rejected",
        )
    )

    key_errors = []
    for table in (
        "dim_customer",
        "dim_item",
        "dim_date",
        "fact_sales",
        "excluded_sales",
        "excluded_payments",
    ):
        missing = _count_rows(
            conn,
            f"""
            SELECT count(*)
            FROM stg_{table} AS s
            LEFT JOIN mart.{table} AS t USING ({", ".join(TARGET_KEYS[table])})
            WHERE t.{TARGET_KEYS[table][0]} IS NULL
            """,
        )
        if missing:
            key_errors.append(f"{table}: {missing} batch keys missing")
    results.append(
        _result(
            "PO-02",
            "Batch key presence",
            not key_errors,
            "; ".join(key_errors) or "all batch keys present in mart",
        )
    )

    count_errors = _row_count_checks(context, conn)
    results.append(
        _result(
            "PO-03",
            "Row counts",
            not count_errors,
            "; ".join(count_errors) or "target row counts match batch contribution",
        )
    )

    duplicate_errors = _duplicate_errors(conn)
    results.append(
        _result(
            "PO-04",
            "Primary key uniqueness",
            not duplicate_errors,
            "; ".join(duplicate_errors) or "no duplicate primary keys",
        )
    )

    orphan_errors = _orphan_errors(conn)
    results.append(
        _result(
            "PO-05",
            "Referential integrity",
            not orphan_errors,
            "; ".join(orphan_errors) or "no orphan facts or aggregates",
        )
    )

    null_errors = _batched_nulls(conn)
    results.append(
        _result(
            "PO-06",
            "Required columns not null",
            not null_errors,
            "; ".join(null_errors) or "required batch columns populated",
        )
    )

    amount_errors = _amount_errors(conn)
    results.append(
        _result(
            "PO-07",
            "Amount reconciliation",
            not amount_errors,
            "; ".join(amount_errors) or "fact amounts reconcile within 0.01",
        )
    )

    ledger_mismatches = _count_rows(
        conn,
        """
        SELECT count(*) FROM mart.fact_sales
        WHERE abs(rental_fee - (
            payment_total + balance_due - overpayment_amount
        )) > 0.01
        """,
    )
    results.append(
        _result(
            "PO-08",
            "Ledger equation",
            ledger_mismatches == 0,
            f"mismatched_rows={ledger_mismatches}",
        )
    )

    aggregate_mismatches = _aggregate_mismatches(conn)
    results.append(
        _result(
            "PO-09",
            "Aggregate reconciliation",
            aggregate_mismatches == 0,
            f"mismatched_aggregate_rows={aggregate_mismatches}",
        )
    )

    cancelled = _count_rows(
        conn,
        """
        SELECT count(*)
        FROM mart.fact_sales AS f
        JOIN stg_excluded_sales AS e USING (transaction_id)
        """,
    )
    results.append(
        _result(
            "PO-10",
            "Cancellation cleanup",
            cancelled == 0,
            f"remaining_cancelled_facts={cancelled}",
        )
    )

    audit_errors = []
    for table in ("excluded_sales", "excluded_payments"):
        missing = _count_rows(
            conn,
            f"""
            SELECT count(*)
            FROM stg_{table} AS s
            LEFT JOIN mart.{table} AS t USING (exclusion_id)
            WHERE t.exclusion_id IS NULL
            """,
        )
        duplicates = _count_rows(
            conn,
            f"""
            SELECT count(*) FROM (
                SELECT exclusion_id FROM mart.{table}
                WHERE exclusion_id IN (
                    SELECT exclusion_id FROM stg_{table}
                )
                GROUP BY exclusion_id
                HAVING count(*) > 1
            ) AS duplicates
            """,
        )
        stats = context.tables[table]
        if missing:
            audit_errors.append(f"{table}: {missing} missing audit rows")
        if duplicates:
            audit_errors.append(f"{table}: {duplicates} duplicate exclusion_id groups")
        if stats.loaded != stats.received:
            audit_errors.append(
                f"{table}: loaded={stats.loaded} received={stats.received}"
            )
    results.append(
        _result(
            "PO-11",
            "Audit completeness",
            not audit_errors,
            "; ".join(audit_errors) or "audit rows complete and unique",
        )
    )

    warnings = _plausibility(context, conn)
    results.append(
        _result(
            "PO-12",
            "Plausibility",
            not warnings,
            "; ".join(warnings) or "volume and duration within expected range",
            "Warning",
            warning=True,
        )
    )

    log_errors = _log_completeness(context, conn)
    results.append(
        _result(
            "PO-13",
            "Load log completeness",
            not log_errors,
            "; ".join(log_errors) or "load_batch and table logs complete",
        )
    )
    return results
