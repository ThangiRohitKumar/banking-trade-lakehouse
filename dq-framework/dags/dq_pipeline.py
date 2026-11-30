import os
from datetime import datetime, timedelta

import duckdb
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

from slack_alert import slack_fail_alert  # plugins/ is on sys.path

DB_PATH = "/opt/airflow/duckdb/warehouse.duckdb"  # same as dq_suites.DB_PATH
RAW_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet"
RAW_PATH = "/opt/airflow/data/raw/nyc_taxi.parquet"

default_args = {
    "owner": "rohit",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": slack_fail_alert,
}


def ingest(params, **_):
    if not os.path.exists(RAW_PATH):
        with requests.get(RAW_URL, stream=True, timeout=120) as r:
            r.raise_for_status()
            with open(RAW_PATH + ".part", "wb") as f:
                for chunk in r.iter_content(1 << 20):
                    f.write(chunk)
        os.replace(RAW_PATH + ".part", RAW_PATH)  # no half-downloaded file on failure

    with duckdb.connect(DB_PATH) as con:
        con.execute(f"""
            CREATE OR REPLACE TABLE bronze_trips AS
            SELECT tpep_pickup_datetime  AS pickup_datetime,
                   tpep_dropoff_datetime AS dropoff_datetime,
                   passenger_count, trip_distance, fare_amount, tip_amount
            FROM read_parquet('{RAW_PATH}')
        """)
        if params.get("inject_bad_rows"):
            # Failure demo: rows with NULL fare_amount break the bronze contract
            con.execute("INSERT INTO bronze_trips SELECT NULL, NULL, NULL, 1.0, NULL, 0 FROM range(1000)")
        print("bronze_trips rows:", con.execute("SELECT COUNT(*) FROM bronze_trips").fetchone()[0])


def run_checkpoint(layer: str):
    # Import inside the task: importing great_expectations takes ~15s and would blow
    # Airflow's 30s DAG-parse timeout if done at the top of this file.
    from dq_suites import run_checkpoint as run

    run(layer)


def transform_silver():
    with duckdb.connect(DB_PATH) as con:
        con.execute("""
            CREATE OR REPLACE TABLE silver_trips AS
            SELECT CAST(pickup_datetime AS TIMESTAMP)  AS pickup_datetime,
                   CAST(dropoff_datetime AS TIMESTAMP) AS dropoff_datetime,
                   CAST(passenger_count AS INTEGER)    AS passenger_count,
                   CAST(trip_distance AS DOUBLE)       AS trip_distance,
                   CAST(fare_amount AS DOUBLE)         AS fare_amount,
                   CAST(tip_amount AS DOUBLE)          AS tip_amount
            FROM bronze_trips
            WHERE fare_amount > 0 AND fare_amount <= 500
              AND trip_distance > 0 AND trip_distance <= 100
              AND passenger_count BETWEEN 1 AND 8
        """)


def aggregate_gold():
    with duckdb.connect(DB_PATH) as con:
        con.execute("""
            CREATE OR REPLACE TABLE gold_metrics AS
            SELECT DATE_TRUNC('day', pickup_datetime) AS trip_date,
                   COUNT(*)          AS total_trips,
                   AVG(fare_amount)  AS avg_fare,
                   AVG(tip_amount)   AS avg_tip,
                   SUM(fare_amount)  AS total_revenue
            FROM silver_trips
            GROUP BY 1
        """)


with DAG(
    dag_id="dq_pipeline",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # DuckDB allows one writer at a time
    params={"inject_bad_rows": False},
    tags=["data-quality"],
) as dag:
    t_ingest = PythonOperator(task_id="ingest", python_callable=ingest)
    t_ge_bronze = PythonOperator(task_id="ge_bronze", python_callable=run_checkpoint, op_kwargs={"layer": "bronze"})
    t_silver = PythonOperator(task_id="transform_silver", python_callable=transform_silver)
    t_ge_silver = PythonOperator(task_id="ge_silver", python_callable=run_checkpoint, op_kwargs={"layer": "silver"})
    t_gold = PythonOperator(task_id="aggregate_gold", python_callable=aggregate_gold)
    t_ge_gold = PythonOperator(task_id="ge_gold", python_callable=run_checkpoint, op_kwargs={"layer": "gold"})

    t_ingest >> t_ge_bronze >> t_silver >> t_ge_silver >> t_gold >> t_ge_gold
