from datetime import date, datetime, timedelta, timezone
from airflow.sdk import dag, task, get_current_context
from de03_rates import fetch, validate, load, window_day


@dag(dag_id="de03_exchange_rates", schedule="0 18 * * *",
     start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
     catchup=False, max_active_runs=1, tags=["DE-03", "fx"],
     default_args={"retries": 2, "retry_delay": timedelta(minutes=2)})
def exchange_rates():
    @task
    def extract():
        day = window_day(get_current_context())
        return {"day": day.isoformat(), "body": fetch(day)}

    @task
    def check(batch):
        validate(batch["body"], date.fromisoformat(batch["day"]))
        return batch

    @task
    def publish(batch):
        return load(batch["body"], date.fromisoformat(batch["day"]),
                    get_current_context()["run_id"])

    publish(check(extract()))


exchange_rates()
