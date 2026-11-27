"""Regression checks for parsing the Go timestamps saved in real trials."""
import importlib.util
from pathlib import Path
import unittest

path = Path(__file__).with_name("sis3-cursor-report.py")
spec = importlib.util.spec_from_file_location("cursor_report", path)
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)


class TimestampOrderTest(unittest.TestCase):
    def test_variable_go_fractional_precision(self):
        for digits in range(10):
            with self.subTest(fractional_digits=digits):
                fraction = "." + "936681234"[:digits] if digits else ""
                before = {"started_at": "2026-11-27T22:45:58" + fraction + "Z"}
                after = {"started_at": "2026-11-27T22:45:59Z"}
                self.assertEqual(report.order_of_pair(before, after), "baseline,tuple")
                self.assertEqual(report.order_of_pair(after, before), "tuple,baseline")

    def test_fractional_seconds_affect_order(self):
        before = {"started_at": "2026-11-27T22:45:58.1Z"}
        after = {"started_at": "2026-11-27T22:45:58.9Z"}
        self.assertEqual(report.order_of_pair(before, after), "baseline,tuple")


if __name__ == "__main__":
    unittest.main()
