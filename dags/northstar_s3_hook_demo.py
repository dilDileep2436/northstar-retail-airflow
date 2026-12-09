from airflow.sdk import dag,task, Variable

import logging
import pendulum

from airflow.exceptions import AirflowFailException
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

@dag(
    dag_id='northstar_s3_hook_demo',
    schedule = None,
    start_date=pendulum.datetime(2026, 12, 7, tz="UTC"),
    catchup=False,
    tags=["northstar", "aws", "s3", "module-07"],
)
def northstar_s3_hook_demo():

    @task
    def inspect_orders_s3():

        bucket_name = Variable.get("NORTHSTAR_BUCKET")

        prefix="retail/raw/orders/"
        expected_manifest = "manifest.json"

        hook = S3Hook(aws_conn_id='northstar-aws')

        keys = hook.list_keys(
        bucket_name=bucket_name,
        prefix=prefix
        ) or []

        logging.info("Total S3 objects found: %s", len(keys))
        manifest_keys = [
            key for key in keys
            if key.rsplit("/", 1)[-1] == expected_manifest
        ]
        if not manifest_keys:
            raise AirflowFailException(
                f'Excpected manifest {expected_manifest}'
                f'not dound under s3://{bucket_name}/{prefix}'
            )

        if len(manifest_keys) >1:
            raise AirflowFailException(
                f'Multiple manifestrs found: {manifest_keys}'
            )

        manifest_key = manifest_keys[0]

        logging.info('Manifest Found %s',manifest_key)
        logging.info('Total objects discovered : %s',len(keys))

        return {
            "bucket": bucket_name,
            "prefix": prefix,
            "object_count": len(keys),
            "manifest_key": manifest_key,
            "manifest_found": True,
        }
    inspect_orders_s3()
northstar_s3_hook_demo()