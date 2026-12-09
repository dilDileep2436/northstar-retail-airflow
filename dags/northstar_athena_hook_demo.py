
from datetime import datetime

from airflow.sdk import dag, task
from airflow.exceptions import AirflowException

from airflow.providers.amazon.aws.hooks.athena import AthenaHook


@dag(
    dag_id="northstar_athena_hook_demo",
    description="Execute Northstar analytics using AthenaHook",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["northstar", "aws", "athena", "module07"],
)
def northstar_athena_hook_demo():

    @task
    def execute_athena_query():

        hook = AthenaHook(
            aws_conn_id="northstar-aws",
            region_name="us-east-1",
        )

        sql = """
            SELECT
                order_status,
                COUNT(*) AS total_orders,
                SUM(total_amount) AS total_revenue
            FROM northstar_retail.orders
            GROUP BY order_status
            ORDER BY total_revenue DESC
        """

        # 1. Submit query
        query_execution_id = hook.run_query(
            query=sql,
            query_context={
                "Database": "northstar_retail",
                "Catalog": "AwsDataCatalog",
            },
            result_configuration={
                "OutputLocation":
                    "s3://northstar-retail-poc-airflow/athena-results/"
            },
            workgroup="primary",
        )

        print(f"Athena QueryExecutionId: {query_execution_id}")

        # 2. Monitor execution
        state = hook.poll_query_status(
            query_execution_id=query_execution_id,
            max_polling_attempts=30,
            sleep_time=10,
        )

        print(f"Athena query state: {state}")

        # 3. Handle unsuccessful execution
        if state != "SUCCEEDED":
            reason = hook.get_state_change_reason(
                query_execution_id=query_execution_id
            )

            raise AirflowException(
                f"Athena query did not succeed. "
                f"State: {state}. Reason: {reason}"
            )

        # 4. Retrieve query results
        response = hook.get_query_results(
            query_execution_id=query_execution_id,
            max_results=100,
        )

        rows = response.get("ResultSet", {}).get("Rows", [])

        # First row contains column headers
        data_rows = rows[1:]

        print(f"Number of result rows: {len(data_rows)}")

        for row in data_rows:
            values = [
                item.get("VarCharValue")
                for item in row.get("Data", [])
            ]
            print(values)

        # 5. Return only small metadata through XCom
        return {
            "query_execution_id": query_execution_id,
            "query_state": state,
            "result_row_count": len(data_rows),
        }

    execute_athena_query()


northstar_athena_hook_demo()
