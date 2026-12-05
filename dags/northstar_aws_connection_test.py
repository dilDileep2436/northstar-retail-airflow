
from airflow.sdk import dag, task
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
import pendulum


@dag(
    dag_id="northstar_aws_connection_test",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 5, tz="Asia/Kolkata"),
    catchup=False,
    tags=["northstar", "module-06", "aws"],
)
def northstar_aws_connection_test():

    @task
    def verify_aws_connection():
        hook = AwsBaseHook(
            aws_conn_id="northstar-aws",
            client_type="sts",
        )

        client = hook.get_client_type()
        identity = client.get_caller_identity()

        print("AWS Account:", identity["Account"])
        print("AWS ARN:", identity["Arn"])

        expected = "assumed-role/NorthstarAirflowRole/"

        if expected not in identity["Arn"]:
            raise ValueError(
                "Unexpected AWS identity: " + identity["Arn"]
            )

        print("Northstar AWS connection verified!")

    verify_aws_connection()


northstar_aws_connection_test()
