import unittest
from unittest.mock import patch

from wap_day2 import stock_wap
from wap_day2.stock_wap_dag import dataexpert_stock_wap


class TestStockWapDag(unittest.TestCase):
    def setUp(self):
        self.publish = dataexpert_stock_wap().get_task("publish")

    @patch.object(stock_wap, "catalog_and_target")
    def test_missing_write_result_fails_before_opening_catalog(self, catalog_and_target):
        with self.assertRaisesRegex(ValueError, "No staged snapshot .*rerun write"):
            self.publish.python_callable(None)
        catalog_and_target.assert_not_called()

    @patch.object(stock_wap, "publish")
    @patch.object(stock_wap, "catalog_and_target")
    def test_publish_only_needs_write_return_value(self, catalog_and_target, publish):
        candidate = {
            "target": "lab.tickers",
            "branch": "audit_example",
            "snapshot_id": 123,
            "base_id": 122,
            "date": "2026-01-01",
        }
        catalog = catalog_and_target.return_value[0]
        catalog_and_target.return_value = (catalog, "unused.default")

        (write_output,) = self.publish.op_args
        self.assertEqual(write_output.operator.task_id, "write")
        self.assertEqual(write_output.key, "return_value")

        self.assertIs(self.publish.python_callable(candidate), publish.return_value)
        catalog.load_table.assert_called_once_with("lab.tickers")
        publish.assert_called_once_with(catalog.load_table.return_value, candidate)

    def test_publish_requires_both_write_and_audit_success(self):
        self.assertEqual(self.publish.upstream_task_ids, {"write", "audit"})
        self.assertEqual(self.publish.trigger_rule, "all_success")
