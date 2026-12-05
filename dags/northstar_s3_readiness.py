
from airflow.sdk import Asset, dag
import pendulum

from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor


orders_asset = Asset(
    "s3://northstar-retail-poc-airflow/retail/raw/orders/orders.csv"
)


@dag(
    dag_id="northstar_s3_readiness",
    description="Detect Northstar orders file and publish an Asset event",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 5, tz="Asia/Kolkata"),
    catchup=False,
    tags=["northstar", "module-06", "s3", "sensors", "assets"],
)
def northstar_s3_readiness():

    wait_for_orders_file = S3KeySensor(
        task_id="wait_for_orders_file",
        bucket_name="northstar-retail-poc-airflow",
        bucket_key="retail/raw/orders/orders.csv",
        aws_conn_id="northstar-aws",
        deferrable=True,
        poke_interval=30,
        timeout=300,
        retries=0,
        outlets=[orders_asset],
    )


northstar_s3_readiness()
