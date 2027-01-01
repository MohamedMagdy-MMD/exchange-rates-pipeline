CREATE SCHEMA IF NOT EXISTS fx;
CREATE TABLE IF NOT EXISTS fx.rates (
 rate_date date NOT NULL, base text NOT NULL CHECK(base='EUR'),
 quote text NOT NULL CHECK(quote IN ('GBP','USD','JPY')),
 rate numeric NOT NULL CHECK(rate>0 AND rate<'Infinity'::numeric),
 changed_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(rate_date,base,quote)
);
CREATE TABLE IF NOT EXISTS fx.runs (
 attempt_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 run_id text NOT NULL, window_end date NOT NULL, received int NOT NULL,
 changed int NOT NULL, payload jsonb NOT NULL, committed_at timestamptz DEFAULT now()
);
