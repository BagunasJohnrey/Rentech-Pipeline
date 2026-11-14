import tempfile
import unittest
from pathlib import Path

from pipeline.load import handover_checks, read_handover
from tests.load_test_support import (
    RUN_DATE,
    connect_test,
    integration_enabled,
    make_batch,
    reset_database,
    run_load,
    scalar,
)


class HandoverFixtureTests(unittest.TestCase):
    def test_synthetic_batch_passes_handover_contract(self):
        with tempfile.TemporaryDirectory() as tmp:
            make_batch(Path(tmp))
            handover = read_handover(Path(tmp), RUN_DATE)
            checks = handover_checks(handover, RUN_DATE)

        failures = [check for check in checks if check.status == "FAIL"]
        self.assertEqual(failures, [])
        self.assertEqual(len(checks), 7)


@unittest.skipUnless(
    integration_enabled(),
    "set RENTECH_TEST_DATABASE_URL and RENTECH_RUN_LOAD_TESTS=1",
)
class LoadIdempotencyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.conn = connect_test()

    @classmethod
    def tearDownClass(cls):
        cls.conn.close()

    def setUp(self):
        reset_database(self.conn)
        self.tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self.tmp.name)
        make_batch(self.data_dir)

    def tearDown(self):
        self.tmp.cleanup()

    def counts(self) -> dict:
        return {
            "customers": scalar(self.conn, "SELECT count(*) FROM mart.dim_customer"),
            "items": scalar(self.conn, "SELECT count(*) FROM mart.dim_item"),
            "dates": scalar(self.conn, "SELECT count(*) FROM mart.dim_date"),
            "facts": scalar(self.conn, "SELECT count(*) FROM mart.fact_sales"),
            "agg": scalar(
                self.conn, "SELECT count(*) FROM mart.agg_daily_category_sales"
            ),
            "excluded_sales": scalar(
                self.conn, "SELECT count(*) FROM mart.excluded_sales"
            ),
            "excluded_payments": scalar(
                self.conn, "SELECT count(*) FROM mart.excluded_payments"
            ),
        }

    def totals(self) -> tuple:
        row = self.conn.execute(
            "SELECT count(*), coalesce(sum(rental_fee), 0), "
            "coalesce(sum(payment_total), 0), coalesce(sum(balance_due), 0) "
            "FROM mart.fact_sales"
        ).fetchone()
        return row

    def assert_complete(self, result) -> None:
        failures = [
            f"{check.check_id} {check.status}: {check.details}"
            for check in result.pre_checks + result.post_checks
            if check.critical_failure
        ]
        self.assertEqual(result.status, "COMPLETE", failures)

    def test_duplicate_is_skipped_and_forced_rerun_is_idempotent(self):
        first = run_load(self.data_dir)
        self.assert_complete(first)
        first_counts = self.counts()
        first_totals = self.totals()

        duplicate = run_load(self.data_dir)
        self.assertEqual(duplicate.status, "SKIPPED_DUPLICATE")
        self.assertEqual(duplicate.error_code, "DUPLICATE_BATCH")
        self.assertEqual(self.counts(), first_counts)
        self.assertEqual(self.totals(), first_totals)

        skipped = scalar(
            self.conn,
            "SELECT count(*) FROM ctl.load_batch "
            "WHERE status = 'SKIPPED_DUPLICATE'",
        )
        self.assertEqual(skipped, 1)

        forced = run_load(self.data_dir, force_rerun=True)
        self.assert_complete(forced)
        self.assertEqual(self.counts(), first_counts)
        self.assertEqual(self.totals(), first_totals)
        self.assertEqual(
            scalar(
                self.conn,
                "SELECT count(*) FROM ctl.load_batch WHERE status = 'COMPLETE'",
            ),
            2,
        )

    def test_successful_batch_logs_every_table(self):
        result = run_load(self.data_dir)
        self.assert_complete(result)
        tables = {
            row[0]
            for row in self.conn.execute(
                "SELECT table_name FROM ctl.load_table_log WHERE load_batch_id = %s",
                (result.batch_id,),
            )
        }
        self.assertEqual(
            tables,
            {
                "dim_customer",
                "dim_item",
                "dim_date",
                "fact_sales",
                "agg_daily_category_sales",
                "excluded_sales",
                "excluded_payments",
            },
        )
