
from datetime import datetime, timedelta

from airflow.sdk import dag, task
from airflow.exceptions import AirflowException

from airflow.providers.amazon.aws.hooks.athena import AthenaHook

import json


@dag(
    dag_id="northstar_athena_monitoring_demo",
    description="Monitor Athena execution metrics for Northstar Retail",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["northstar", "aws", "athena", "monitoring"],
)
def northstar_athena_monitoring_demo():

    @task
    def execute_and_monitor_query():

        hook = AthenaHook(
            aws_conn_id="northstar-aws",
            region_name="us-east-1",
        )

        sql = """
           SELECT
    COUNT(*) AS total_orders,
    SUM(total_amount) AS total_revenue
FROM northstar_benchmark.p_partitioned
WHERE year = '2026'
  AND month = '1'
        """

        query_execution_id = hook.run_query(
            query=sql,
            query_context={
                "Database": "northstar_benchmark",
                "Catalog": "AwsDataCatalog",
            },
            result_configuration={
                "OutputLocation":
                    "s3://northstar-retail-poc-airflow/athena-results/"
            },
            workgroup="primary",
        )

        print(f"QueryExecutionId: {query_execution_id}")

        state = hook.poll_query_status(
            query_execution_id=query_execution_id,
            max_polling_attempts=30,
            sleep_time=10,
        )

        if state != "SUCCEEDED":
            reason = hook.get_state_change_reason(
                query_execution_id=query_execution_id
            )
            raise AirflowException(
                f"Athena query failed: {state}. {reason}"
            )

        # Use the underlying boto3 Athena client.
        client = hook.get_conn()

        response = client.get_query_execution(
            QueryExecutionId=query_execution_id
        )
        # print("\n========== COMPLETE ATHENA GET_QUERY_EXECUTION RESPONSE ==========")
        # print(
        #      json.dumps(
        #           response,
        #           indent=4,
        #           default=str
        #           )
        #     )
        # print("===================================================================")

        execution = response["QueryExecution"]
        statistics = execution["Statistics"]
        status = execution["Status"]

        data_scanned = statistics.get("DataScannedInBytes", 0)
        engine_time = statistics.get(
            "EngineExecutionTimeInMillis", 0
        )
        total_time = statistics.get(
            "TotalExecutionTimeInMillis", 0
        )
        queue_time = statistics.get(
            "QueryQueueTimeInMillis", 0
        )
        planning_time = statistics.get(
            "QueryPlanningTimeInMillis", 0
        )

        data_scanned_mb = round(
            data_scanned / (1024 * 1024), 2
        )

        print(f"Query state: {status['State']}")
        print(f"Data scanned: {data_scanned_mb} MB")
        print(f"Engine execution time: {engine_time} ms")
        print(f"Total execution time: {total_time} ms")
        print(f"Queue time: {queue_time} ms")
        print(f"Planning time: {planning_time} ms")

        return {
            "query_execution_id": query_execution_id,
            "state": status["State"],
            "data_scanned_mb": data_scanned_mb,
            "engine_execution_time_ms": engine_time,
            "total_execution_time_ms": total_time,
            "queue_time_ms": queue_time,
            "planning_time_ms": planning_time,
        }

    execute_and_monitor_query()


northstar_athena_monitoring_demo()
