# Engineering decisions

| Choice | Reason | Limit |
| --- | --- | --- |
| UTC interval end and six prior calendar days | Retrying a task should use its original window. Consecutive daily windows overlap to capture recent revisions. | An older correction needs a targeted historical import. Automatic catchup is disabled. |
| All three quotes somewhere in the window | A non-publishing day should not invalidate a week. | An accepted batch can still lack a specific daily rate. Report missing dates explicitly. |
| Validate before staging and again inside the loader | Reject bad data before opening a database transaction, even when calling the loader directly. | The complete response travels between Airflow tasks. Move large payloads to protected object storage before scaling up. |
| Decimal arithmetic and PostgreSQL numeric | Preserve the submitted value for exact reconciliation. | Consumers choose display rounding separately. |
| One current row per date, base and quote | A repeated price preserves changed_at. A corrected price updates just that key. | A replay of an older payload can overwrite a newer correction. Check provenance before replaying history. |
| One audit row per committed attempt | Repeated deliveries remain visible even when no price changes. | If a worker stops after commit, a retry may create a second audit entry with the same run ID. Count distinct rate keys for coverage. |

## Deployment boundary

This Compose stack uses standalone Airflow and LocalExecutor for local development. PostgreSQL metadata and FX rates have separate services and volumes. The scheduler allows one active run for the DAG. That limit does not protect against a second independent writer.

The health check scans archived JSON and compares the last committed value by attempt order for each key. This assumes a single writer and retained audit history. Before increasing throughput, define source revision ordering, retention and a durable per-key reconciliation index.
