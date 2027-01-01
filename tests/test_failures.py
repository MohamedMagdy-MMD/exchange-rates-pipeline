import json
from datetime import date
from unittest import TestCase
from unittest.mock import patch
from urllib.error import HTTPError

from dags.de03_rates import fetch, validate


class FailureCases(TestCase):
    day = date(2026, 1, 7)

    def test_timeout_propagates(self):
        with patch("dags.de03_rates.urlopen", side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                fetch(self.day)

    def test_http_failures(self):
        for code in (429, 500, 503):
            with self.subTest(code=code), patch("dags.de03_rates.urlopen",
                    side_effect=HTTPError("https://example.invalid", code, "error", {}, None)):
                with self.assertRaises(HTTPError):
                    fetch(self.day)

    def test_malformed_body(self):
        for body in ("{", "null", "{}", "[1]"):
            with self.subTest(body=body), self.assertRaises(ValueError):
                validate(body, self.day)

    def test_inclusive_bounds(self):
        rows = [dict(date=d, base="EUR", quote=q, rate=1)
                for d in ("2026-01-01", "2026-01-07") for q in ("GBP", "JPY", "USD")]
        self.assertEqual(validate(json.dumps(rows), self.day), 6)
        rows[-1]["date"] = "2026-01-08"
        with self.assertRaises(ValueError):
            validate(json.dumps(rows), self.day)
