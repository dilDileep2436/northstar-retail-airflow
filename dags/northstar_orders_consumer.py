
from airflow.sdk import Asset, dag, task
import pendulum


orders_asset = Asset(
    "s3://northstar-retail-poc-airflow/retail/raw/orders/orders.csv"
)


@dag(
    dag_id="northstar_orders_consumer",
    description="Process orders when the Northstar orders asset is updated",
    schedule=[orders_asset],
    start_date=pendulum.datetime(2026, 12, 5, tz="Asia/Kolkata"),
    catchup=False,
    tags=["northstar", "module-06", "assets", "consumer"],
)
def northstar_orders_consumer():

    @task
    def process_orders():
        print("Northstar orders asset event received.")
        print("Starting downstream orders processing.")

    process_orders()


northstar_orders_consumer()
