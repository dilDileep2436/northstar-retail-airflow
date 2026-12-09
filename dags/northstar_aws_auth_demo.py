from airflow.sdk import dag,task
from datetime import datetime

from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook

@dag(
    dag_id='northstar_aws_auth_demo',
    schedule = None,
    start_date = datetime(2026,12,7),
    catchup=False,
    tags=["northstar", "aws", "sts", "module-07"],
)
def northstar_aws_auth_demo():
    @task
    def check_aws_identity():
        hook = AwsBaseHook(
            aws_conn_id='northstar-aws',
            client_type='sts'
        )
        sts = hook.get_client_type()
        identity = sts.get_caller_identity()
        print(identity['Account'])
        print(identity['Arn'])
    check_aws_identity()

northstar_aws_auth_demo()