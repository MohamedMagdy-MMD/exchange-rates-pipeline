from datetime import date
import json
import unittest
from unittest.mock import patch
from dags.de03_rates import fetch, validate


class Rates(unittest.TestCase):
    day = date(2025, 1, 7)

    def setUp(self):
        self.rows = [dict(date="2025-01-03", base="EUR", quote=q, rate=1.25)
                     for q in ("USD", "JPY", "GBP")]

    def test_sparse_week(self):
        self.assertEqual(validate(json.dumps(self.rows), self.day), 3)

    def test_reject_duplicate(self):
        with self.assertRaises(ValueError):
            validate(json.dumps(self.rows + self.rows[:1]), self.day)

    def test_missing_pair(self):
        with self.assertRaises(ValueError):
            validate(json.dumps(self.rows[:2]), self.day)

    def test_bad_rate(self):
        for rate in (0, -1, "NaN", "Infinity", None, "bad", True):
            with self.subTest(rate=rate), self.assertRaises(ValueError):
                self.rows[0]["rate"] = rate
                validate(json.dumps(self.rows), self.day)

    def test_outside_window(self):
        self.rows[0]["date"] = "2024-12-31"
        with self.assertRaises(ValueError):
            validate(json.dumps(self.rows), self.day)

    def test_wrong_base(self):
        self.rows[0]["base"] = "USD"
        with self.assertRaises(ValueError):
            validate(json.dumps(self.rows), self.day)

    def test_empty(self):
        with self.assertRaises(ValueError):
            validate("[]", self.day)

    @patch("dags.de03_rates.urlopen")
    def test_request(self, url):
        url.return_value.__enter__.return_value.read.return_value = b"[]"
        self.assertEqual(fetch(self.day), "[]")
        self.assertIn("from=2025-01-01&to=2025-01-07", url.call_args.args[0])
