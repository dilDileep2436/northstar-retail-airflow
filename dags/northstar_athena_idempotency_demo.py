
import hashlib
from datetime import datetime, timedelta

from airflow.sdk import dag, task, get_current_context
from airflow.exceptions import AirflowException, AirflowFailException

from airflow.providers.amazon.aws.hooks.athena import AthenaHook


@dag(
    dag_id="northstar_athena_idempotency_demo",
    description="Demonstrate retry-safe Athena query submission",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["northstar", "aws", "athena", "idempotency"],
)
def northstar_athena_idempotency_demo():

    @task(
        retries=2,
        retry_delay=timedelta(seconds=30),
    )
    def execute_idempotent_query():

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
            "OutputLocation":
                "s3://northstar-retail-poc-airflow/athena-results/"
        }

        workgroup = "primary"

        # Generate a deterministic token for this logical request.
        request_identity = (
            f"{dag_id}|{run_id}|{task_id}|{sql}"
        )

        client_request_token = hashlib.sha256(
            request_identity.encode("utf-8")
        ).hexdigest()

        print(f"ClientRequestToken: {client_request_token}")

        # First submission
        first_query_id = hook.run_query(
            query=sql,
            query_context=query_context,
            result_configuration=result_configuration,
            client_request_token=client_request_token,
            workgroup=workgroup,
        )

        print(f"First QueryExecutionId: {first_query_id}")

        # Simulate resubmission after an uncertain outcome.
        # Same token + identical request parameters.
        second_query_id = hook.run_query(
            query=sql,
            query_context=query_context,
            result_configuration=result_configuration,
            client_request_token=client_request_token,
            workgroup=workgroup,
        )

        print(f"Second QueryExecutionId: {second_query_id}")

        # Verify duplicate submission protection.
        if first_query_id != second_query_id:
            raise AirflowFailException(
                "Idempotency verification failed: "
                "Athena returned different execution IDs."
            )

        print("IDEMPOTENCY VERIFIED: Both submissions returned the same ID.")

        # Monitor the original query.
        state = hook.poll_query_status(
            query_execution_id=first_query_id,
            max_polling_attempts=30,
            sleep_time=10,
        )

        if state != "SUCCEEDED":
            reason = hook.get_state_change_reason(
                query_execution_id=first_query_id
            )

            raise AirflowException(
                f"Athena query failed. State={state}. Reason={reason}"
            )

        # Return only small metadata through XCom.
        return {
            "query_execution_id": first_query_id,
            "client_request_token": client_request_token,
            "query_state": state,
            "duplicate_submission_prevented": True,
        }

    execute_idempotent_query()


northstar_athena_idempotency_demo()
