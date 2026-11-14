import tempfile
import unittest
from pathlib import Path

from pipeline.load import CheckResult
from tests.load_test_support import (
    connect_test,
    integration_enabled,
    make_batch,
    reset_database,
    run_load,
    scalar,
)


def forced_failure(conn, handover, context):
    return [
        CheckResult(
            "PO-99",
            "Forced post-load failure",
            "FAIL",
            "intentional failure for rollback test",
        )
    ]


@unittest.skipUnless(
    integration_enabled(),
    "set RENTECH_TEST_DATABASE_URL and RENTECH_RUN_LOAD_TESTS=1",
)
class LoadRollbackTests(unittest.TestCase):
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

    def test_post_check_failure_rolls_back_all_mart_writes(self):
        result = run_load(self.data_dir, postload_check=forced_failure)
        self.assertEqual(result.status, "REJECTED")
        self.assertEqual(result.error_code, "PO-99")

        self.assertEqual(
            scalar(self.conn, "SELECT count(*) FROM mart.fact_sales"), 0
        )
        self.assertEqual(
            scalar(self.conn, "SELECT count(*) FROM mart.agg_daily_category_sales"), 0
        )
        self.assertEqual(
            scalar(self.conn, "SELECT count(*) FROM mart.dim_customer"), 1
        )
        self.assertEqual(
            scalar(self.conn, "SELECT count(*) FROM mart.dim_item"), 1
        )
        self.assertEqual(
            scalar(self.conn, "SELECT status FROM ctl.load_batch"), "REJECTED"
        )
        self.assertGreater(
            scalar(self.conn, "SELECT count(*) FROM ctl.load_rejection"), 0
        )
        self.assertIsNotNone(result.rejection_file)
        self.assertTrue(Path(result.rejection_file).is_file())

    def test_retry_after_rollback_can_complete(self):
        failed = run_load(self.data_dir, postload_check=forced_failure)
        self.assertEqual(failed.status, "REJECTED")

        recovered = run_load(self.data_dir)
        failures = [
            f"{check.check_id} {check.status}: {check.details}"
            for check in recovered.pre_checks + recovered.post_checks
            if check.critical_failure
        ]
        self.assertEqual(recovered.status, "COMPLETE", failures)
        self.assertEqual(
            scalar(self.conn, "SELECT count(*) FROM mart.fact_sales"), 1
        )
        self.assertEqual(
            scalar(self.conn, "SELECT count(*) FROM ctl.load_batch"), 2
        )
