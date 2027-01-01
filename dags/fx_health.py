"""Read-only health check, usable inside the Airflow container."""
import json
import sys

import psycopg2
from de03_rates import warehouse_config
from contextlib import closing


def inspect(db):
    with db.cursor() as cur:
        cur.execute("""
          WITH expanded AS (
            SELECT attempt_id, x.* FROM fx.runs
            CROSS JOIN LATERAL jsonb_to_recordset(payload)
              AS x(date date, base text, quote text, rate numeric)
          ), latest AS (
            SELECT DISTINCT ON (date,base,quote) date,base,quote,rate
            FROM expanded ORDER BY date,base,quote,attempt_id DESC
          ), diff AS (
            SELECT count(*) AS mismatches FROM latest x FULL JOIN fx.rates r
              ON (x.date,x.base,x.quote)=(r.rate_date,r.base,r.quote)
            WHERE x.rate IS DISTINCT FROM r.rate
          ), last_run AS (
            SELECT * FROM fx.runs ORDER BY attempt_id DESC LIMIT 1
          )
          SELECT (SELECT extract(epoch FROM now()-committed_at)/3600 FROM last_run),
            (SELECT (now() AT TIME ZONE 'UTC')::date-window_end FROM last_run),
            (SELECT count(*) FROM
               (SELECT quote FROM fx.rates WHERE base='EUR' GROUP BY quote
                HAVING max(rate_date) BETWEEN (now() AT TIME ZONE 'UTC')::date-7
                  AND (now() AT TIME ZONE 'UTC')::date) q),
            mismatches,
            (SELECT count(*) FROM fx.runs WHERE received<>jsonb_array_length(payload)
               OR changed NOT BETWEEN 0 AND received)
          FROM diff
        """)
        hours, lag, quotes, mismatches, audit_errors = cur.fetchone()
    ok = (hours is not None and 0 <= hours <= 36 and 0 <= lag <= 1
          and quotes == 3 and mismatches == 0 and audit_errors == 0)
    return dict(healthy=ok, hours_since_commit=float(hours) if hours is not None else None,
                window_lag_days=lag, fresh_quotes=quotes, mismatches=mismatches,
                audit_errors=audit_errors)


if __name__ == "__main__":
    with closing(psycopg2.connect(**warehouse_config())) as db:
        db.set_session(readonly=True)
        result = inspect(db)
    print(json.dumps(result))
    if not result["healthy"]:
        sys.exit("ALERT: check FX freshness and reconciliation")
