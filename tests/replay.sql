\set ON_ERROR_STOP on
BEGIN;
\ir ../sql/01_schema.sql
CREATE TEMP TABLE incoming(date date,base text,quote text,rate numeric);
INSERT INTO incoming VALUES ('1900-01-01','EUR','USD',1.2);
\ir ../sql/02_merge.sql
\ir ../sql/02_merge.sql
\if :ROW_COUNT
  DO $$ BEGIN RAISE EXCEPTION 'Replay wrote a row'; END $$;
\endif
UPDATE incoming SET rate=1.3;
\ir ../sql/02_merge.sql
DO $$ BEGIN
 IF (SELECT rate FROM fx.rates WHERE rate_date='1900-01-01' AND quote='USD') IS DISTINCT FROM 1.3
 THEN RAISE EXCEPTION 'Correction failed'; END IF;
END $$;
ROLLBACK;
