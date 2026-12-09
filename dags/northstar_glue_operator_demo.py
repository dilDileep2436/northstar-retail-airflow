
import pendulum
import logging

from datetime import timedelta

from airflow.sdk import dag
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator


@dag(
    dag_id="northstar_glue_operator_demo",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 7, tz="UTC"),
    catchup=False,
    tags=["northstar", "aws", "glue", "module-07"],
)
def northstar_glue_operator_demo():

    run_orders_glue = GlueJobOperator(
        task_id="run_orders_transformation",

        # Existing AWS Glue job
        job_name="northstar_orders_raw_to_curated",

        # Existing Airflow AWS connection
        aws_conn_id="northstar-aws",
        region_name="us-east-1",

        # Monitor Glue execution
        wait_for_completion=True,
        verbose=False,

        # Polling configuration
        job_poll_interval=15,

        # Stop Glue execution if the Airflow task is killed
        stop_job_run_on_kill=True,

        # Airflow task execution timeout
        execution_timeout=timedelta(minutes=45),
    )


northstar_glue_operator_demo()
