# Exchange Rates Pipeline

**Mohamed Magdy · MMD**  |  Data Engineering

[![FX pipeline checks](https://github.com/MohamedMagdy-MMD/exchange-rates-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/MohamedMagdy-MMD/exchange-rates-pipeline/actions/workflows/ci.yml)
[![Latest release](https://img.shields.io/github/v/release/MohamedMagdy-MMD/exchange-rates-pipeline)](https://github.com/MohamedMagdy-MMD/exchange-rates-pipeline/releases/latest)

[Sample data](data/sample/rates.json) · [Data dictionary](data/README.md#data-dictionary) · [Reproduce the checks](data/README.md#reproduce-the-pipeline-checks)

[Engineering decisions](docs/decisions.md) · [Monitoring and recovery](docs/operations.md) · [Changelog](CHANGELOG.md) · [Contributing](CONTRIBUTING.md) · [Copyright](NOTICE.md)

![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-3.4.1-017CEE?logo=apacheairflow&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-336791?logo=postgresql&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-245F91?logo=docker&logoColor=white)
![Psycopg](https://img.shields.io/badge/Psycopg2-2.9.13-007568)
![Frankfurter](https://img.shields.io/badge/Frankfurter-API_v2-102F46)

What happens when a finance team reruns yesterday’s exchange-rate import? A retry should preserve the original rates, a correction should replace the affected value, and both events should leave an audit trail.

**Three runs received 63 observations and produced 21 unique rates.** The two manual replays wrote no additional rates. A separate SQL test verified that a corrected price updates the existing row.

| Historical DAG runs | Successful tasks | Matched observations | Replay writes | Original offline tests |
| ---: | ---: | ---: | ---: | ---: |
| **3 / 3** | **9 / 9** | **63 / 63** | **0** | **16 / 16** |

[Architecture](#system-architecture) · [Pipeline](#automated-data-pipeline) · [Quality](#data-quality-framework) · [Recovery](#idempotent-loading-and-recovery) · [Results](#final-results-and-validation) · [Run locally](#run-locally)

## Dataset

Frankfurter EUR exchange rates · [Download seven days of JSON](https://api.frankfurter.dev/v2/rates?from=2025-01-06&to=2025-01-12&base=EUR&quotes=GBP,JPY,USD) · [Daily loader](dags/de03_rates.py)

## System architecture

[Docker Compose](compose.yaml) runs Apache Airflow with LocalExecutor and two PostgreSQL services. One stores Airflow task and run states. The other stores daily rates in `fx.rates` and a record of each committed load in `fx.runs`. The Airflow run ID connects the operational history to the warehouse audit.

![Frankfurter data flows through Python tasks into the FX warehouse, separate from Airflow metadata](images/Exchange-Rates-System-Architecture.png)

## Automated data pipeline

Once enabled, the [Airflow DAG](dags/exchange_rates.py) runs daily at **18:00 UTC**. It requests USD, GBP and JPY from Frankfurter, expressed as units of each currency per euro. The window includes the run date and the previous six calendar days.

![Animated seven-day window moving forward as the pipeline extracts, checks, merges and reconciles exchange rates](images/Exchange-Rates-Automated-Data-Pipeline.gif)

Consecutive daily requests overlap by six days. This gives recent corrections another chance to enter the warehouse. Older revisions need a separate historical load. Catchup is disabled and only one DAG run can be active at a time.

## Data quality framework

The [Python validator](dags/de03_rates.py) checks the response before publishing and again before opening the database transaction. A malformed record, invalid date, nonpositive or nonfinite rate, unexpected currency pair or duplicate key rejects the batch.

![Validation rules and two test fixtures comparing a sparse week with a missing currency](images/Exchange-Rates-Data-Quality-Framework.png)

**Coverage is measured across the window.** A week with one observation for each currency on the same day passes. A week without GBP fails. The [test cases](tests/test_rates.py) capture both outcomes. A passing batch does not guarantee daily coverage.

## Idempotent loading and recovery

The loader stages the validated batch in a temporary table. The [primary key](sql/01_schema.sql) identifies a rate by date, base and quote. The [merge](sql/02_merge.sql) inserts new keys and updates existing prices only when the value differs. Replaying an identical price leaves its change timestamp intact.

![Insert, unchanged replay and corrected rate followed by reconciliation, commit or rollback](images/Exchange-Rates-Idempotent-Loading-Recovery.png)

Before committing, the loader matches every incoming key and value against the warehouse. A mismatch rolls back the transaction. Airflow can retry a failed task twice with a two-minute delay. Each successful publish records the payload and counts in the audit table, even when zero rates change.

## Final results and validation

The **31 December 2026 UTC** snapshot covers 25–31 December. One scheduled run wrote 21 rates. Two manual runs, including one after an Airflow restart, each received the same 21 observations and changed zero. Each currency had seven stored dates.

![Observed Airflow runs, daily currency coverage, reconciliation counts and test results](images/Exchange-Rates-Final-Results-Validation.png)

All 63 archived observations matched the warehouse by date, base, quote and exact value in this snapshot. The latest value for each key also matched, with no missing or extra rows. If a source correction arrives later, older payloads can legitimately differ from current rates.

The [SQL replay test](tests/replay.sql) uses a synthetic EUR/USD rate, repeats it unchanged, corrects it from 1.20 to 1.30 and rolls back. This verifies the merge logic independently of the live feed.

## Run locally

**Verify without live data.** The [current test suite](docs/operations.md) extends the original snapshot to 20 offline tests, five Airflow and PostgreSQL integration tests and a SQL replay check. The isolated runner needs no production credentials. The [warehouse monitor](dags/fx_health.py) checks freshness and compares stored prices with the most recent archived value for each key.

**Run the daily pipeline**

Use Docker Compose with Linux containers and a local Python environment. PyYAML enables all configuration checks. Run from the repository root.

```sh
python -m pip install PyYAML
python -m unittest discover -s tests -v
python setup_env.py
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

Keep the generated `.env` private and retain it across restarts. Open [Airflow locally](http://localhost:18080) as `admin`. The standalone service generates its password inside the Airflow container at `/opt/airflow/simple_auth_manager_passwords.json.generated`. Keep that file private. This setup is intended for local use.

Enable the initially paused `de03_exchange_rates` DAG. If no run starts, trigger one manually. Once the publish task succeeds, inspect the [coverage and audit queries](sql/03_verify.sql) and run the isolated replay check from a POSIX shell.

```sh
docker compose exec -T warehouse psql -U fx -d fx < sql/03_verify.sql
docker compose cp ./sql warehouse:/tmp/sql
docker compose cp ./tests warehouse:/tmp/tests
docker compose exec -T warehouse psql -U fx -d fx -f /tmp/tests/replay.sql
docker compose stop
```

The repository contains source code, tests and illustrated results. Live responses and credentials stay local.
