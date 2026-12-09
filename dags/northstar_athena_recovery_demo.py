
import hashlib
from datetime import datetime, timedelta

from airflow.sdk import dag, task, get_current_context
from airflow.exceptions import AirflowException, AirflowFailException

from airflow.providers.amazon.aws.hooks.athena import AthenaHook


BUCKET = "northstar-retail-poc-airflow"


@dag(
    dag_id="northstar_athena_recovery_demo",
    description="Demonstrate retry-safe Athena execution recovery",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["northstar", "aws", "athena", "recovery"],
)
def northstar_athena_recovery_demo():

    @task(
        retries=2,
        retry_delay=timedelta(seconds=30),
    )
    def submit_athena_query():

        context = get_current_context()

        dag_id = context["dag"].dag_id
        run_id = context["dag_run"].run_id
        task_id = context["ti"].task_id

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

        query_context = {
            "Database": "northstar_retail",
            "Catalog": "AwsDataCatalog",
        }

        result_configuration = {
            "OutputLocation": f"s3://{BUCKET}/athena-results/"
        }

        workgroup = "primary"

        # Stable across retries of this task in the same DAG run.
        request_identity = f"{dag_id}|{run_id}|{task_id}|{sql}"

        client_request_token = hashlib.sha256(
            request_identity.encode("utf-8")
        ).hexdigest()

        print(f"ClientRequestToken: {client_request_token}")

        query_execution_id = hook.run_query(
            query=sql,
            query_context=query_context,
            result_configuration=result_configuration,
            client_request_token=client_request_token,
            workgroup=workgroup,
        )

        print(f"Recovered/submitted QueryExecutionId: {query_execution_id}")

        # Small metadata only: safe to pass through XCom.
        return {
            "query_execution_id": query_execution_id,
            "client_request_token": client_request_token,
        }

    @task(
        retries=2,
        retry_delay=timedelta(seconds=30),
    )
    def monitor_athena_query(submission):

        query_execution_id = submission["query_execution_id"]

        hook = AthenaHook(
            aws_conn_id="northstar-aws",
            region_name="us-east-1",
        )

        print(f"Monitoring QueryExecutionId: {query_execution_id}")

        state = hook.poll_query_status(
            query_execution_id=query_execution_id,
            max_polling_attempts=30,
            sleep_time=10,
        )

        print(f"Final observed Athena state: {state}")

        if state == "FAILED" or state == "CANCELLED":

            reason = hook.get_state_change_reason(
                query_execution_id=query_execution_id
            )

            raise AirflowFailException(
                f"Athena execution ended unsuccessfully. "
                f"State={state}. Reason={reason}"
            )

        if state != "SUCCEEDED":
            # Could still be running; allow Airflow to retry monitoring.
            raise AirflowException(
                f"Athena query has not reached a terminal success state. "
                f"Current state={state}"
            )

        return {
            "query_execution_id": query_execution_id,
            "query_state": state,
        }

    submission = submit_athena_query()
    monitor_athena_query(submission)


northstar_athena_recovery_demo()
