"""A rate is units of quote currency per EUR."""
from datetime import date, timedelta, timezone
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

SQL = Path(__file__).resolve().parents[1] / "sql"
QUOTES = {"USD", "GBP", "JPY"}


def fetch(day):
    params = {"from": day - timedelta(days=6), "to": day, "base": "EUR",
              "quotes": ",".join(sorted(QUOTES))}
    url = "https://api.frankfurter.dev/v2/rates?" + urlencode(params)
    with urlopen(url, timeout=30) as response:
        return response.read().decode("utf-8")


def validate(body, day):
    rows = json.loads(body, parse_float=Decimal)
    if not isinstance(rows, list) or not rows:
        raise ValueError("Empty or malformed feed")
    seen = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Expected an object")
        d = date.fromisoformat(row["date"])
        if not day - timedelta(days=6) <= d <= day:
            raise ValueError("Outside requested window")
        if row["base"] != "EUR" or row["quote"] not in QUOTES:
            raise ValueError("Unexpected pair")
        try:
            rate = Decimal(str(row["rate"]))
        except InvalidOperation as exc:
            raise ValueError("Invalid rate") from exc
        if not rate.is_finite() or rate <= 0:
            raise ValueError("Invalid rate")
        key = (d, row["quote"])
        if key in seen:
            raise ValueError("Duplicate pair and day")
        seen.add(key)
    if {q for _, q in seen} != QUOTES:
        raise ValueError("Missing quote across the entire window")
    return len(rows)


def window_day(context):
    end = context.get("data_interval_end")
    if end is None:
        run = context["dag_run"]
        end = getattr(run, "run_after", None) or getattr(run, "start_date", None)
    if end is None or end.tzinfo is None:
        raise ValueError("Missing timezone-aware Airflow run timestamp")
    return end.astimezone(timezone.utc).date()


def warehouse_config():
    keys = ("FX_HOST", "FX_PORT", "FX_DB", "FX_USER", "FX_PASSWORD")
    missing = [key for key in keys if not os.getenv(key)]
    if missing:
        raise RuntimeError("Missing warehouse settings: " + ", ".join(missing))
    return dict(host=os.environ["FX_HOST"], port=int(os.environ["FX_PORT"]),
                dbname=os.environ["FX_DB"], user=os.environ["FX_USER"],
                password=os.environ["FX_PASSWORD"], connect_timeout=10)


def load(body, day, run_id):
    import psycopg2
    from contextlib import closing
    count = validate(body, day)
    with closing(psycopg2.connect(**warehouse_config())) as db:
        with db, db.cursor() as cur:
            cur.execute((SQL / "01_schema.sql").read_text())
            cur.execute("CREATE TEMP TABLE incoming ON COMMIT DROP AS SELECT * FROM "
                        "jsonb_to_recordset(%s::jsonb) AS x(date date,base text,quote text,rate numeric)", (body,))
            cur.execute((SQL / "02_merge.sql").read_text())
            changed = cur.rowcount
            cur.execute("SELECT count(*) FROM incoming i JOIN fx.rates r "
                        "ON (i.date,i.base,i.quote,i.rate)=(r.rate_date,r.base,r.quote,r.rate)")
            if cur.fetchone()[0] != count:
                raise RuntimeError("Reconciliation failed")
            cur.execute("INSERT INTO fx.runs(run_id,window_end,received,changed,payload) "
                        "VALUES (%s,%s,%s,%s,%s::jsonb)", (run_id, day, count, changed, body))
    return {"received": count, "changed": changed}
