SELECT quote, min(rate_date), max(rate_date), count(*) observations FROM fx.rates GROUP BY quote;
SELECT attempt_id,run_id,window_end,received,changed,committed_at FROM fx.runs ORDER BY attempt_id DESC LIMIT 10;
