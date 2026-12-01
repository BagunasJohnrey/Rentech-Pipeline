"""Read-only mart and control-layer access for the RenTech Streamlit app."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
import psycopg
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
load_dotenv(ROOT / ".env")

BRAND = "#bf4a53"
AGING_LABELS = ["1-7 days", "8-14 days", "15-30 days", "31+ days"]


@dataclass(frozen=True)
class DashboardData:
    revenue: float
    collected: float
    outstanding: float
    past_due_balance: float
    past_due_count: int
    rentals: int
    date_from: pd.Timestamp | None
    date_to: pd.Timestamp | None
    trend: pd.DataFrame
    categories: pd.DataFrame
    top_items: pd.DataFrame
    status_mix: pd.DataFrame
    collections: pd.DataFrame
    aging: pd.DataFrame


@dataclass(frozen=True)
class EtlData:
    batches: pd.DataFrame
    table_log: pd.DataFrame
    rejections: pd.DataFrame
    load_checks: pd.DataFrame | None
    transform_checks: pd.DataFrame | None
    manifest: dict[str, Any] | None
    raw_counts: dict[str, int] | None
    watermark: str | None
    last_loaded_at: pd.Timestamp | None


def connectinfo() -> str:
    url = os.getenv("TARGET_DATABASE_URL")
    if not url:
        raise RuntimeError(
            "TARGET_DATABASE_URL is not set. Add it to the repository .env file."
        )
    return url.replace("postgresql+psycopg://", "postgresql://", 1)


def _query(
    conn: psycopg.Connection,
    sql: str,
    params: tuple[Any, ...] | None = None,
) -> pd.DataFrame:
    cursor = conn.execute(sql, params)
    columns = [column.name for column in cursor.description or []]
    return pd.DataFrame(cursor.fetchall(), columns=columns)


def _numeric(frame: pd.DataFrame, *columns: str) -> pd.DataFrame:
    for column in columns:
        frame[column] = pd.to_numeric(frame[column], errors="coerce").fillna(0.0)
    return frame


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def load_dashboard_data() -> DashboardData:
    with psycopg.connect(connectinfo(), autocommit=True, connect_timeout=10) as conn:
        facts = _query(
            conn,
            "select item_key, rental_date, status, rental_fee, payment_total, "
            "balance_due, overdue_days, is_overdue, is_returned from mart.fact_sales",
        )
        items = _query(
            conn,
            "select item_key, name, is_deleted, is_test_item from mart.dim_item",
        )
        daily = _query(
            conn,
            "select date, category, rental_count, total_rental_fee, "
            "total_payment, total_balance_due from mart.v_daily_category_sales",
        )

    facts = _numeric(
        facts, "rental_fee", "payment_total", "balance_due", "overdue_days"
    )
    facts["rental_date"] = pd.to_datetime(facts["rental_date"])
    for flag in ("is_overdue", "is_returned"):
        facts[flag] = facts[flag].fillna(False).astype(bool)

    daily = _numeric(
        daily,
        "rental_count",
        "total_rental_fee",
        "total_payment",
        "total_balance_due",
    )
    daily["date"] = pd.to_datetime(daily["date"])

    trend = (
        daily.groupby("date", as_index=False)["total_rental_fee"]
        .sum()
        .rename(columns={"total_rental_fee": "revenue"})
        .sort_values("date")
    )
    categories = (
        daily.groupby("category", as_index=False)[["total_rental_fee", "rental_count"]]
        .sum()
        .rename(columns={"total_rental_fee": "revenue", "rental_count": "rentals"})
        .sort_values("revenue", ascending=False)
    )
    collections = (
        daily.groupby("category", as_index=False)[
            ["total_payment", "total_balance_due"]
        ]
        .sum()
        .rename(columns={"total_payment": "collected", "total_balance_due": "outstanding"})
        .sort_values("collected", ascending=False)
    )
    status_mix = (
        facts["status"]
        .value_counts()
        .rename_axis("status")
        .reset_index(name="rentals")
    )

    visible = items.loc[
        ~items["is_deleted"].fillna(False).astype(bool)
        & ~items["is_test_item"].fillna(False).astype(bool)
    ]
    sold = facts.merge(visible[["item_key", "name"]], on="item_key", how="inner")
    top_items = (
        sold.groupby("name", as_index=False)
        .agg(revenue=("rental_fee", "sum"), rentals=("item_key", "size"))
        .sort_values("revenue", ascending=False)
        .head(10)
    )

    open_past_due = facts.loc[facts["is_overdue"] & ~facts["is_returned"]]
    if open_past_due.empty:
        aging = pd.DataFrame(
            {"bucket": AGING_LABELS, "rentals": 0, "balance": 0.0}
        )
    else:
        buckets = pd.cut(
            open_past_due["overdue_days"].clip(lower=1),
            bins=[0, 7, 14, 30, float("inf")],
            labels=AGING_LABELS,
            include_lowest=True,
        )
        aging = (
            open_past_due.assign(bucket=buckets)
            .groupby("bucket", observed=False)
            .agg(rentals=("item_key", "size"), balance=("balance_due", "sum"))
            .reset_index()
        )
        aging["rentals"] = aging["rentals"].astype(int)
        aging["bucket"] = aging["bucket"].astype(str)

    return DashboardData(
        revenue=float(facts["rental_fee"].sum()),
        collected=float(facts["payment_total"].sum()),
        outstanding=float(facts["balance_due"].sum()),
        past_due_balance=float(open_past_due["balance_due"].sum()),
        past_due_count=int(len(open_past_due)),
        rentals=int(len(facts)),
        date_from=trend["date"].min() if not trend.empty else None,
        date_to=trend["date"].max() if not trend.empty else None,
        trend=trend,
        categories=categories,
        top_items=top_items,
        status_mix=status_mix,
        collections=collections,
        aging=aging,
    )


def load_etl_data() -> EtlData:
    with psycopg.connect(connectinfo(), autocommit=True, connect_timeout=10) as conn:
        batches = _query(
            conn,
            "select batch_id, batch_date, status as batch_status, attempt_no, "
            "load_run_id, records_received, records_inserted, records_updated, "
            "records_unchanged, records_rejected, "
            "round(load_duration_sec, 2) as duration_sec, "
            "error_code, error_message "
            "from ctl.load_batch order by load_start_ts desc",
        )
        rejections = _query(
            conn,
            "select batch_id, source_table, check_id, reason, detected_at "
            "from ctl.load_rejection order by detected_at desc",
        )
        last_loaded_at = conn.execute(
            "select max(loaded_at) from mart.fact_sales"
        ).fetchone()[0]
        table_log = pd.DataFrame()
        if not batches.empty:
            table_log = _query(
                conn,
                "select table_name, status as table_status, records_received, "
                "records_inserted, records_updated, records_unchanged, "
                "records_rejected, round(load_duration_sec, 2) as duration_sec "
                "from ctl.load_table_log where load_run_id = %s "
                "order by load_table_id",
                (batches.iloc[0]["load_run_id"],),
            )

    count_columns = (
        "attempt_no",
        "records_received",
        "records_inserted",
        "records_updated",
        "records_unchanged",
        "records_rejected",
    )
    for column in count_columns:
        if column in batches.columns:
            batches[column] = (
                pd.to_numeric(batches[column], errors="coerce")
                .fillna(0)
                .astype("int64")
            )
        if column in table_log.columns:
            table_log[column] = (
                pd.to_numeric(table_log[column], errors="coerce")
                .fillna(0)
                .astype("int64")
            )
    batches["duration_sec"] = pd.to_numeric(
        batches["duration_sec"], errors="coerce"
    ).fillna(0.0)
    if "duration_sec" in table_log.columns:
        table_log["duration_sec"] = pd.to_numeric(
            table_log["duration_sec"], errors="coerce"
        ).fillna(0.0)

    load_checks = None
    transform_checks = None
    manifest = None
    raw_counts = None
    watermark = None

    if not batches.empty:
        latest = batches.iloc[0]
        batch_date = latest["batch_date"]

        summary = _read_json(DATA_DIR / "logs" / f"load_{batch_date}.json")
        if (
            summary
            and summary.get("load_run_id") == latest["load_run_id"]
            and summary.get("checks")
        ):
            load_checks = pd.DataFrame(summary["checks"])

        silver_dir = DATA_DIR / "transformed" / f"dt={batch_date}"
        validation = _read_json(silver_dir / "_validation.json")
        if validation and validation.get("checks"):
            transform_checks = pd.DataFrame(validation["checks"])

        full_manifest = _read_json(silver_dir / "_manifest.json")
        if full_manifest:
            keys = (
                "manifest_version",
                "transformation_run_id",
                "batch_id",
                "batch_date",
                "batch_window",
                "rules_version",
                "code_version",
                "business_timezone",
                "status",
                "started_at",
                "completed_at",
                "row_counts",
            )
            manifest = {key: full_manifest[key] for key in keys if key in full_manifest}

        counts = _read_json(DATA_DIR / "raw" / f"dt={batch_date}" / "_counts.json")
        if counts:
            raw_counts = counts

        state = _read_json(DATA_DIR / "state" / "last_run.json")
        if state:
            watermark = state.get("last_run")

    return EtlData(
        batches=batches,
        table_log=table_log,
        rejections=rejections,
        load_checks=load_checks,
        transform_checks=transform_checks,
        manifest=manifest,
        raw_counts=raw_counts,
        watermark=watermark,
        last_loaded_at=(
            pd.Timestamp(last_loaded_at) if last_loaded_at is not None else None
        ),
    )
