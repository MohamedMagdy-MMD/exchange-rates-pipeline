## v1.0.0

- Run daily EUR exchange-rate ingestion with Airflow, Python and PostgreSQL.
- Validate a rolling seven-day window and preserve the audit trail across replays.
- Check DAG import, task dependencies, simulated API failures, correction handling and transaction rollback in CI.
- Report stale data and differences between the latest archived values and stored rates.
- Document recovery and design trade-offs. This release includes no credentials or live payloads.
