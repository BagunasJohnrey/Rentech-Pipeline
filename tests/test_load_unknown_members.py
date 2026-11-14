import tempfile
import unittest
from pathlib import Path

from tests.load_test_support import (
    connect_test,
    integration_enabled,
    make_batch,
    reset_database,
    run_load,
    scalar,
)


@unittest.skipUnless(
    integration_enabled(),
    "set RENTECH_TEST_DATABASE_URL and RENTECH_RUN_LOAD_TESTS=1",
)
class UnknownMemberTests(unittest.TestCase):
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

    def tearDown(self):
        self.tmp.cleanup()

    def load(self, **kwargs):
        make_batch(self.data_dir, **kwargs)
        result = run_load(self.data_dir)
        failures = [
            f"{check.check_id} {check.status}: {check.details}"
            for check in result.pre_checks + result.post_checks
            if check.critical_failure
        ]
        self.assertEqual(result.status, "COMPLETE", failures)
        return result

    def test_missing_customer_and_item_map_to_unknown_key_zero(self):
        self.load(fact_customer_key=None, fact_item_key=None)

        fact = self.conn.execute(
            "SELECT customer_key, item_key, customer_id, item_id "
            "FROM mart.fact_sales"
        ).fetchone()
        self.assertEqual(fact, (0, 0, "MISSING-C", "MISSING-I"))
        self.assertEqual(
            scalar(
                self.conn,
                "SELECT name FROM mart.dim_customer WHERE customer_key = 0",
            ),
            "UNKNOWN",
        )
        self.assertEqual(
            scalar(
                self.conn,
                "SELECT name FROM mart.dim_item WHERE item_key = 0",
            ),
            "UNKNOWN",
        )

    def test_missing_item_uses_unknown_item_but_keeps_customer(self):
        self.load(fact_customer_key=101, fact_item_key=None)

        fact = self.conn.execute(
            "SELECT customer_key, item_key FROM mart.fact_sales"
        ).fetchone()
        self.assertEqual(fact, (101, 0))
        aggregate = self.conn.execute(
            "SELECT category, rental_count, total_rental_fee "
            "FROM mart.agg_daily_category_sales"
        ).fetchone()
        self.assertEqual(aggregate, ("Other", 1, 100.0))

    def test_unknown_mapping_does_not_create_rejections(self):
        self.load(fact_customer_key=None, fact_item_key=None)
        self.assertEqual(
            scalar(self.conn, "SELECT count(*) FROM ctl.load_rejection"), 0
        )
