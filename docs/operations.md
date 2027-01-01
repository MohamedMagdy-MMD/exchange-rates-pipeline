# Verification and recovery

## Run the isolated suite

From the repository root with Python 3.12, Docker Compose and Linux containers available, run the following commands.

```sh
python -m pip install PyYAML==6.0.3
python -m unittest discover -s tests -v
docker build -t fx-test:local .
python tests/run_stack.py
```

The runner validates Compose with temporary secrets. It creates an internal Docker network and a disposable PostgreSQL 17 container with no published ports. It mounts only project code, tests and SQL read-only into the Airflow test container. The loader uses a random database password. No live API or personal warehouse is needed.

| Layer | Evidence |
| --- | --- |
| Offline | 20 Python tests cover configuration, UTC context, request parameters, HTTP errors, timeouts, malformed inputs, invalid rates and window rules. |
| Airflow and PostgreSQL | Five tests parse the DAG with Airflow 3.4.1, inspect the graph and retry settings, invoke task functions and exercise the real loader against PostgreSQL. |
| SQL | The replay script runs the merge twice, verifies a corrected price and rolls back its fixture. |

The recovery test simulates two network timeouts and a successful third call. It invokes the task functions directly. It does not wait for the scheduler or verify wall-clock retry delays. A separate test deliberately alters a staged update with a test-only trigger and checks that reconciliation rolls back the rate and audit writes.

GitHub Actions runs on main pushes, pull requests, manual dispatches, version tags and Mondays at 06:12 UTC. A failed verification blocks release publication. Hosted checks use synthetic data and cannot monitor a developer’s local database.

## Inspect the running warehouse

After the first successful load, run the following from the working Compose project. Run it independently of ingestion to detect missed deliveries.

```sh
docker compose exec -T airflow python /opt/airflow/dags/fx_health.py
```

The read-only check prints aggregate JSON and returns a nonzero exit status on failure. Suggested starting thresholds for a daily job are a commit age of 0–36 hours, a window end today or yesterday UTC, and a most recent observation for each currency no more than seven days old. These are operational defaults. A recently replayed historical window cannot pass based on commit time alone.

The monitor requires zero missing, extra or unequal rate keys compared with the latest archived values. It also checks payload lengths and bounds on changed counts. Prior revisions may legitimately differ. No external alerts or automatic local schedule are configured.

## Respond to failures

| Symptom | Action | Confirm recovery |
| --- | --- | --- |
| Timeout, HTTP 429 or server error | Allow Airflow’s two retries at two-minute intervals. Check availability before clearing the failed task. | A valid extract passes check and reaches publish. |
| Missing currency, invalid pair or duplicate | Inspect the failed validation message. Check the affected window without exposing response data in issue reports. | Re-extract after the source is corrected. |
| Rate mismatch during publish | Investigate numeric conversion and database triggers. The loader rolls back on mismatch. | Check the previous rate and audit count before retrying. |
| No recent window | Verify container health, DAG activation, UTC interval end and task states. | Confirm a current successful audit record and run the monitor again. |
| Audit discrepancy | Compare the latest archived key with fx.rates and check for concurrent writers. | Reconcile in a separate database before repairing stored rates. |
| Connection failure | Check service health, local environment and volume identity. Preserve the existing secrets. | Test the connection without printing credentials. |

If standalone login fails after recreating a container, check that the generated password file is readable by the Airflow user only. Preserve database volumes when stopping services. Never publish .env files, generated passwords or raw audit payloads.
