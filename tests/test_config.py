"""Offline checks of the actual Compose file. No .env, Docker or network access."""
from datetime import date, datetime, timedelta, timezone
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from dags.de03_rates import warehouse_config, window_day

try:
    import yaml
except ImportError:
    yaml = None

ROOT = Path(__file__).resolve().parents[1]


@unittest.skipUnless(yaml, "Compose checks require PyYAML")
class Wiring(unittest.TestCase):
    def setUp(self):
        config = yaml.safe_load((ROOT / "compose.yaml").read_text())
        self.assertEqual(config["name"], "mmd-de03")
        self.services = config["services"]
        self.air = self.services["airflow"]
        self.env = self.air["environment"]

    def test_password_contract(self):
        value = self.services["warehouse"]["environment"]["POSTGRES_PASSWORD"]
        self.assertRegex(value, r"^\$\{FX_PASSWORD:\?[^}]+\}$")
        self.assertEqual(self.env["FX_PASSWORD"], value)

    def test_loader_matches_database(self):
        pg = self.services["warehouse"]["environment"]
        with patch.dict(os.environ, {**self.env, "FX_PASSWORD": "dummy"}, clear=True):
            conf = warehouse_config()
        self.assertEqual((conf["host"], conf["port"], conf["user"], conf["dbname"],
                          conf["password"]), ("warehouse", 5432, pg["POSTGRES_USER"],
                                              pg["POSTGRES_DB"], "dummy"))

    def test_metadata_and_dependencies(self):
        meta = self.services["metadata"]["environment"]
        self.assertRegex(meta["POSTGRES_PASSWORD"], r"^\$\{META_PASSWORD:\?")
        self.assertEqual(self.env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"],
                         f"postgresql+psycopg2://{meta['POSTGRES_USER']}:"
                         f"{meta['POSTGRES_PASSWORD']}@metadata:5432/{meta['POSTGRES_DB']}")
        for name in ("metadata", "warehouse"):
            self.assertEqual(self.air["depends_on"][name]["condition"], "service_healthy")
            self.assertIn("healthcheck", self.services[name])

    def test_standalone_and_mounts(self):
        self.assertEqual(self.air["command"], ["airflow", "standalone"])
        self.assertEqual(self.env["AIRFLOW__CORE__EXECUTOR"], "LocalExecutor")
        for folder in ("dags", "sql"):
            self.assertIn(f"./{folder}:/opt/airflow/{folder}:ro", self.air["volumes"])
        self.assertIn("127.0.0.1:55433:5432", self.services["warehouse"]["ports"])
        self.assertIn("127.0.0.1:18080:8080", self.air["ports"])


class TaskConfig(unittest.TestCase):
    def test_empty_password_rejected(self):
        with patch.dict(os.environ, {"FX_PASSWORD": ""}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "FX_PASSWORD"):
                warehouse_config()

    def test_interval_utc(self):
        end = datetime(2026, 5, 2, 1, tzinfo=timezone(timedelta(hours=3)))
        self.assertEqual(window_day({"data_interval_end": end}), date(2026, 5, 1))

    def test_manual(self):
        when = datetime(2026, 5, 2, tzinfo=timezone.utc)
        for attr in ("run_after", "start_date"):
            run = SimpleNamespace(**{attr: when})
            self.assertEqual(window_day({"dag_run": run}), when.date())

    def test_missing_timestamp(self):
        with self.assertRaises(ValueError):
            window_day({"dag_run": SimpleNamespace()})
