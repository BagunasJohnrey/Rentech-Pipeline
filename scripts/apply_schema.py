import argparse
import logging
import sys
from pathlib import Path

from dotenv import load_dotenv
from psycopg import pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.load import ConfigurationError, connect_target

logger = logging.getLogger("rentech.apply_schema")
DEFAULT_DDL_DIR = ROOT / "db" / "ddl"


def apply_file(conn, path: Path) -> None:
    logger.info("Applying %s", path.name)
    result = conn.pgconn.exec_(path.read_bytes())
    if result.status not in (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.TUPLES_OK):
        message = (result.error_message or b"").decode("utf-8", "replace")
        raise RuntimeError(f"{path.name}: {message}")


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(
        description="Apply RenTech Stage 3 mart/ctl DDL to TARGET_DATABASE_URL"
    )
    parser.add_argument(
        "--target-url",
        help="Direct target PostgreSQL URL; defaults to TARGET_DATABASE_URL",
    )
    parser.add_argument(
        "--ddl-dir",
        default=str(DEFAULT_DDL_DIR),
        help="Directory containing 001..003 SQL files",
    )
    args = parser.parse_args(argv)

    ddl_dir = Path(args.ddl_dir)
    files = sorted(ddl_dir.glob("*.sql"))
    if not files:
        logger.error("No SQL files found in %s", ddl_dir)
        return 2

    try:
        conn = connect_target(args.target_url)
    except ConfigurationError as exc:
        logger.error("%s", exc)
        return 2
    except Exception:
        logger.exception("Could not connect to the target database")
        return 2

    try:
        for path in files:
            apply_file(conn, path)
    except Exception:
        logger.exception("Schema application failed")
        return 1
    finally:
        conn.close()

    logger.info("Applied %d DDL files successfully", len(files))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
