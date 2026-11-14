"""Stage 3 loader runner: validation, transactional load, logging, scheduler."""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import psycopg
from dotenv import load_dotenv

from .config import DEFAULT_DATA_DIR
from .load import (
    CheckResult,
    ConfigurationError,
    Handover,
    LoadContext,
    LoadRejected,
    LoadResult,
    _acquire_lock,
    _next_attempt,
    _release_lock,
    connect_target,
    execute_load,
    latest_partition,
    read_handover,
)
from .validate_load import run_postload_checks, run_preload_checks

load_dotenv()
logger = logging.getLogger("rentech.run_load")
MANILA = timezone(timedelta(hours=8), name="Asia/Manila")



def _configure_logging(data_dir: Path, run_date: date) -> Path:
    log_dir = Path(data_dir) / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"load_{run_date.isoformat()}.log"
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    for handler in list(root.handlers):
        root.removeHandler(handler)
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
    )
    for handler in (
        logging.FileHandler(log_file, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ):
        handler.setFormatter(formatter)
        root.addHandler(handler)
    return log_file


def _write_summary(data_dir: Path, result: LoadResult) -> str:
    log_dir = Path(data_dir) / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    path = log_dir / f"load_{result.run_date.isoformat()}.json"
    path.write_text(
        json.dumps(result.as_dict(), indent=2),
        encoding="utf-8",
    )
    return str(path)


def _log_checks(checks, prefix: str) -> None:
    for check in checks:
        level = logging.ERROR if check.critical_failure else logging.INFO
        logger.log(
            level,
            "%s %s %s: %s",
            prefix,
            check.check_id,
            check.status,
            check.details,
        )


def _execute_with_retries(
    args: argparse.Namespace,
    data_dir: Path,
    run_date: date,
) -> LoadResult:
    attempts = max(1, int(os.getenv("RENTECH_LOAD_MAX_ATTEMPTS", "3")))
    wait_seconds = max(
        0, int(os.getenv("RENTECH_LOAD_RETRY_WAIT_SEC", "900"))
    )
    transient_codes = {"TRANSIENT_DB_ERROR", "BUSY"}
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            result = execute_load(
                target_url=args.target_url,
                data_dir=data_dir,
                run_date=run_date,
                force_rerun=args.force_rerun,
                preload_check=run_preload_checks,
                postload_check=run_postload_checks,
            )
        except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
            last_error = exc
            if attempt >= attempts:
                raise
            logger.warning(
                "Transient connection failure (attempt %d/%d): %s; retrying in %ds",
                attempt,
                attempts,
                str(exc).splitlines()[0],
                wait_seconds,
            )
            time.sleep(wait_seconds)
            continue
        if (
            result.status == "REJECTED"
            and result.error_code in transient_codes
            and attempt < attempts
        ):
            logger.warning(
                "Transient load failure %s (attempt %d/%d); retrying in %ds",
                result.error_code,
                attempt,
                attempts,
                wait_seconds,
            )
            time.sleep(wait_seconds)
            continue
        return result
    if last_error is not None:
        raise last_error
    raise RuntimeError("load retry loop ended without a result")


def _validate_only(
    data_dir: Path,
    run_date: date,
    target_url: str | None = None,
) -> int:
    try:
        handover: Handover = read_handover(data_dir, run_date)
    except LoadRejected as exc:
        logger.error("Input rejected: %s", exc.message)
        return 1

    conn = connect_target(target_url)
    try:
        if not _acquire_lock(conn):
            logger.error("Another load holds the advisory lock.")
            return 2
        context = LoadContext(
            run_id=f"VALIDATE_{run_date:%Y%m%d}",
            batch_id=handover.batch_id,
            transformation_run_id=handover.transformation_run_id,
            run_date=run_date,
            attempt_no=_next_attempt(conn, handover.batch_id),
            force_rerun=False,
            started_at=datetime.now(timezone.utc),
            loaded_at=datetime.now(timezone.utc),
            batch_window=handover.batch_window,
        )
        try:
            checks = run_preload_checks(conn, handover, context)
        except Exception as exc:
            logger.exception("Pre-load validation failed")
            checks = [
                CheckResult(
                    "PL-01",
                    "Pre-load validation",
                    "FAIL",
                    str(exc).strip().splitlines()[0][:1000],
                )
            ]
        _log_checks(checks, "PRE")
        failed = [check for check in checks if check.critical_failure]
        logger.info(
            "Validation %s (%d/%d PASS)",
            "REJECTED" if failed else "APPROVED",
            sum(1 for check in checks if check.status == "PASS"),
            len(checks),
        )
        return 1 if failed else 0
    finally:
        _release_lock(conn)
        conn.close()


def run_once(args: argparse.Namespace) -> int:
    data_dir = Path(args.data_dir)
    run_date = args.date or latest_partition(data_dir)
    if run_date is None:
        print("No --date given and no data/transformed/dt=* partition found.")
        return 2

    log_file = _configure_logging(data_dir, run_date)
    logger.info("=== RenTech Stage 3 load dt=%s ===", run_date.isoformat())
    logger.info("Run log: %s", log_file)

    if args.validate_only:
        try:
            return _validate_only(data_dir, run_date, args.target_url)
        except ConfigurationError as exc:
            logger.error("%s", exc)
            return 2
        except Exception:
            logger.exception("Validate-only run failed")
            return 2

    try:
        result = _execute_with_retries(args, data_dir, run_date)
    except ConfigurationError as exc:
        logger.error("%s", exc)
        return 2
    except LoadRejected as exc:
        logger.error("Load rejected: %s", exc.message)
        return 1
    except Exception:
        logger.exception("Stage 3 load failed before the transaction")
        return 2

    summary = _write_summary(data_dir, result)
    _log_checks(result.checks, "CHECK")
    for table, stats in result.tables.items():
        logger.info(
            "%s: received=%d inserted=%d updated=%d unchanged=%d rejected=%d (%.3fs)",
            table,
            stats.received,
            stats.inserted,
            stats.updated,
            stats.unchanged,
            stats.rejected,
            stats.duration_sec,
        )
    logger.info(
        "=== Stage 3 %s dt=%s run_id=%s received=%d inserted=%d updated=%d "
        "unchanged=%d rejected=%d summary=%s ===",
        result.status,
        run_date.isoformat(),
        result.run_id,
        result.records_received,
        result.records_inserted,
        result.records_updated,
        result.records_unchanged,
        result.records_rejected,
        summary,
    )
    if result.status == "BUSY":
        return 2
    return 0 if result.status in {"COMPLETE", "WARNING", "SKIPPED_DUPLICATE"} else 1


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="RenTech Stage 3: Data Load Runner")
    parser.add_argument("--date", type=date.fromisoformat, help="Batch date YYYY-MM-DD")
    parser.add_argument("--data-dir", default=str(DEFAULT_DATA_DIR))
    parser.add_argument("--target-url", default=None, help="Direct target PostgreSQL URL")
    parser.add_argument("--validate-only", action="store_true")
    parser.add_argument("--force-rerun", action="store_true")
    parser.add_argument(
        "--schedule",
        action="store_true",
        help="Run daily at 01:00 Asia/Manila via APScheduler",
    )
    return parser.parse_args(argv)


def _scheduled_job(args: argparse.Namespace) -> None:
    nightly = argparse.Namespace(**vars(args))
    nightly.date = datetime.now(MANILA).date()
    try:
        run_once(nightly)
    except Exception:
        logger.exception("Scheduled Stage 3 load failed")


def run_scheduled(args: argparse.Namespace) -> None:
    from apscheduler.schedulers.blocking import BlockingScheduler

    scheduler = BlockingScheduler(timezone="Asia/Manila")
    scheduler.add_job(
        _scheduled_job,
        "cron",
        hour=1,
        minute=0,
        args=[args],
        id="rentech-nightly-load",
        replace_existing=True,
    )
    logger.info("Scheduler armed: 01:00 Asia/Manila. Press Ctrl+C to stop.")
    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        pass


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.schedule:
        data_dir = Path(args.data_dir)
        today = datetime.now(MANILA).date()
        _configure_logging(data_dir, today)
        run_scheduled(args)
        return 0
    return run_once(args)


if __name__ == "__main__":
    raise SystemExit(main())
