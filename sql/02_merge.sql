INSERT INTO fx.rates AS r(rate_date,base,quote,rate)
SELECT date,base,quote,rate FROM incoming WHERE true
ON CONFLICT(rate_date,base,quote) DO UPDATE
SET rate=excluded.rate, changed_at=now()
WHERE r.rate IS DISTINCT FROM excluded.rate;
