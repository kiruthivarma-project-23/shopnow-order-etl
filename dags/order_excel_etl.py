from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from etl import extract_batch, transform_batch, load_batch


@dag(
    dag_id="shopnow_order_excel",
    schedule="*/5 * * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Kolkata"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=20)},
)
def order_excel_etl():
    @task(show_return_value_in_logs=False)
    def extract():
        return extract_batch()

    @task(show_return_value_in_logs=False)
    def transform(batch):
        return transform_batch(batch)

    @task
    def load(batch):
        load_batch(batch)

    load(transform(extract()))


order_excel_etl()
