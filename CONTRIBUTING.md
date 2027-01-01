# Reviewing changes

Use the [verification guide](docs/operations.md) before proposing a change. Include the Airflow, Python and database versions. Reproduce failures with synthetic values and remove credentials, real response bodies and machine-specific identifiers.

For a new currency or schedule, update validation, database constraints, monitoring expectations and fixtures together. Document the effect on previously committed runs, backfill and rollback. Review the [rights notice](NOTICE.md) before reuse.
