
from datetime import datetime, timedelta

from airflow.sdk import dag
from airflow.providers.amazon.aws.operators.athena import AthenaOperator


@dag(
    dag_id="northstar_athena_operator_demo",
    description="Execute Northstar Retail analytics using Athena",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["northstar", "aws", "athena", "module07"],
)
def northstar_athena_operator_demo():

    run_orders_analytics = AthenaOperator(
        task_id="run_orders_analytics",

        query="""
            SELECT
                order_status,
                COUNT(*) AS total_orders,
                SUM(total_amount) AS total_revenue
            FROM northstar_retail.orders
            GROUP BY order_status
            ORDER BY total_revenue DESC
        """,

        database="northstar_retail",
        output_location=(
            "s3://northstar-retail-poc-airflow/athena-results/"
        ),

        aws_conn_id="northstar-aws",
        region_name="us-east-1",
        workgroup="primary",

        sleep_time=15,
        max_polling_attempts=40,

        deferrable=False,
        log_query=True,

        retries=1,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=15),
    )


northstar_athena_operator_demo()
