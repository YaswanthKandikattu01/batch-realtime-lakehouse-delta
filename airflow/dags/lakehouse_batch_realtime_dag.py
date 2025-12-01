"""
Airflow DAG that orchestrates batch and real-time Delta Lakehouse jobs on Databricks.

This DAG assumes:
- You have Databricks jobs created for each script in databricks_jobs/.
- You configured a Databricks connection in Airflow (Conn ID: databricks_default)
  with host and personal access token.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="lakehouse_batch_realtime_dag",
    description="Batch + streaming Delta Lakehouse on Databricks",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="@hourly",  # adjust as needed
    catchup=False,
) as dag:

    # These job_ids must correspond to Databricks job IDs in your workspace
    bronze_stream_job = DatabricksRunNowOperator(
        task_id="run_bronze_stream_ingest",
        databricks_conn_id="databricks_default",
        job_id=1111,  # replace with real job id
    )

    silver_transform_job = DatabricksRunNowOperator(
        task_id="run_silver_transform",
        databricks_conn_id="databricks_default",
        job_id=2222,
    )

    gold_agg_job = DatabricksRunNowOperator(
        task_id="run_gold_agg_mart",
        databricks_conn_id="databricks_default",
        job_id=3333,
    )

    bronze_stream_job >> silver_transform_job >> gold_agg_job
