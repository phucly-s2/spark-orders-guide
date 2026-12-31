import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from make_data import make_rows
from spark_job import get_spark, latest_orders, read_raw, summarise


def row(state, updated_at, marketplace="market_a", price="10.10"):
    return {"marketplace_code": marketplace, "order_id": "1", "order_state": state,
            "total_price": price, "updated_at": updated_at}


class SparkJobTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark()
        cls.spark.sparkContext.setLogLevel("OFF")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def load(self, lines):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        text = "\n".join(x if isinstance(x, str) else json.dumps(x) for x in lines)
        Path(folder.name, "raw.jsonl").write_text(text)
        return read_raw(self.spark, folder.name)

    def test_keeps_the_latest_version(self):
        raw = self.load([row("SHIPPED", "2026-01-02T00:00:00"),
                         row("SHIPPING", "2026-01-01T00:00:00")])
        result = latest_orders(raw).collect()
        self.assertEqual([r.order_state for r in result], ["SHIPPED"])

    def test_same_id_in_two_marketplaces_is_two_orders(self):
        raw = self.load([row("SHIPPED", "2026-01-01T00:00:00"),
                         row("SHIPPED", "2026-01-01T00:00:00", marketplace="market_b")])
        self.assertEqual(latest_orders(raw).count(), 2)

    def test_loading_twice_changes_nothing(self):
        rows = list(make_rows(200))
        once = latest_orders(self.load(rows)).collect()
        twice = latest_orders(self.load(rows + rows)).collect()
        self.assertEqual(len(once), 200)
        self.assertEqual(sorted(once), sorted(twice))

    def test_revenue_keeps_its_cents(self):
        raw = self.load([row("SHIPPED", "2026-01-01T00:00:00", price="10.10"),
                         {**row("SHIPPED", "2026-01-01T00:00:00", price="0.20"), "order_id": "2"}])
        result = summarise(latest_orders(raw)).collect()[0]
        self.assertEqual((result.orders, result.revenue), (2, Decimal("10.30")))

    def test_broken_json_stops_the_job(self):
        with self.assertRaises(Exception):
            self.load(["{broken"]).collect()


if __name__ == "__main__":
    unittest.main()
