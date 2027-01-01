"""Run only via the disposable Docker runner."""
import json
import os
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import psycopg2
from airflow.dag_processing.dagbag import DagBag
import de03_rates as rates
from fx_health import inspect


class Pipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if os.environ.get("FX_DB") != "fx_disposable":
            raise RuntimeError("Use the isolated test runner")
        bag = DagBag(dag_folder="/opt/airflow/dags")
        if bag.import_errors:
            raise RuntimeError(bag.import_errors)
        cls.dag = bag.dags["de03_exchange_rates"]
        cls.db = psycopg2.connect(**rates.warehouse_config())
        cls.db.autocommit = True
        cls.addClassCleanup(cls.db.close)
        with cls.db.cursor() as cur:
            cur.execute((rates.SQL / "01_schema.sql").read_text())

    def setUp(self):
        self.now = datetime.now(timezone.utc)
        self.day = self.now.date()
        self.rows = [dict(date=str(self.day), base="EUR", quote=q, rate=r)
                     for q, r in zip(("GBP", "JPY", "USD"), (0.8, 150, 1.2))]
        self.execute("TRUNCATE fx.rates, fx.runs")

    def execute(self, sql):
        with self.db.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall() if cur.description else None

    def publish(self):
        return rates.load(json.dumps(self.rows), self.day, "fixture")

    def test_graph(self):
        self.assertEqual(set(self.dag.task_ids), {"extract", "check", "publish"})
        self.assertEqual(self.dag.get_task("extract").downstream_task_ids, {"check"})
        self.assertEqual(self.dag.get_task("check").downstream_task_ids, {"publish"})
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.max_active_runs, 1)
        for task in self.dag.tasks:
            self.assertEqual(task.retries, 2)
            self.assertEqual(task.retry_delay, timedelta(minutes=2))

    def test_task_recovery(self):
        extract, check, publish = [self.dag.get_task(k).python_callable
                                   for k in ("extract", "check", "publish")]
        ctx = dict(data_interval_end=self.now, run_id="retry-fixture")
        with patch.dict(extract.__globals__, get_current_context=lambda: ctx), patch(
                "de03_rates.urlopen") as request:
            response = request.return_value
            response.__enter__.return_value.read.return_value = json.dumps(self.rows).encode()
            request.side_effect = [TimeoutError(), TimeoutError(), response]
            for _ in range(2):
                with self.assertRaises(TimeoutError):
                    extract()
            self.assertEqual(self.execute("SELECT count(*) FROM fx.runs"), [(0,)])
            self.assertEqual(publish(check(extract())), dict(received=3, changed=3))
            self.assertEqual(request.call_count, 3)

    def test_replay_correction(self):
        self.assertEqual(self.publish()["changed"], 3)
        before = self.execute("SELECT quote,changed_at FROM fx.rates ORDER BY quote")
        self.assertEqual(self.publish()["changed"], 0)
        self.assertEqual(self.execute("SELECT quote,changed_at FROM fx.rates ORDER BY quote"), before)
        self.rows[-1]["rate"] = 1.3
        self.assertEqual(self.publish()["changed"], 1)
        self.assertEqual(self.execute("SELECT changed FROM fx.runs ORDER BY attempt_id"), [(3,), (0,), (1,)])
        self.assertTrue(inspect(self.db)["healthy"])

    def test_reconciliation_rollback(self):
        self.publish()
        self.execute("""CREATE FUNCTION fx.distort() RETURNS trigger LANGUAGE plpgsql AS
            $$ BEGIN NEW.rate := NEW.rate + 1; RETURN NEW; END $$;
            CREATE TRIGGER distort BEFORE UPDATE ON fx.rates FOR EACH ROW EXECUTE FUNCTION fx.distort()""")
        self.addCleanup(self.execute, "DROP TRIGGER distort ON fx.rates; DROP FUNCTION fx.distort()")
        self.rows[-1]["rate"] = 1.3
        with self.assertRaisesRegex(RuntimeError, "Reconciliation failed"):
            self.publish()
        self.assertEqual(self.execute("SELECT count(*) FROM fx.runs"), [(1,)])
        self.assertEqual(self.execute("SELECT rate=1.2 FROM fx.rates WHERE quote='USD'"), [(True,)])

    def test_health(self):
        self.assertFalse(inspect(self.db)["healthy"])
        self.publish()
        self.assertTrue(inspect(self.db)["healthy"])
        self.execute("UPDATE fx.runs SET committed_at=now()-interval '37 hours'")
        self.assertFalse(inspect(self.db)["healthy"])
        self.execute("UPDATE fx.runs SET committed_at=now(), window_end=current_date-4")
        self.assertFalse(inspect(self.db)["healthy"])
        self.execute("UPDATE fx.runs SET window_end=current_date")
        self.execute("DELETE FROM fx.rates WHERE quote='GBP'")
        result = inspect(self.db)
        self.assertEqual((result["fresh_quotes"],result["mismatches"]),(2,1))
        self.assertFalse(result["healthy"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
