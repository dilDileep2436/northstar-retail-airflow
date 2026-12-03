from airflow.sdk import dag, task
from datetime import datetime


@dag(
    dag_id="northstar_xcom_objectstorage_demo",
    description="Northstar POC - Object Storage XCom Backend",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["northstar", "xcom", "object-storage"],
)
def northstar_xcom_objectstorage_demo():

    @task
    def produce_small_metadata():
        return {
            "region": "Hyderabad",
            "record_count": 1250,
            "status": "VALID",
        }

    @task
    def produce_large_metadata():
        payload = "NORTHSTAR_RETAIL_RECORD|" * 1000

        print(f"Generated payload size: {len(payload)} characters")

        return {
            "region": "Hyderabad",
            "payload": payload,
        }

    @task
    def consume_metadata(small_metadata, large_metadata):
        print(f"Small metadata: {small_metadata}")
        print(f"Large payload length: {len(large_metadata['payload'])}")
        print(f"Large payload region: {large_metadata['region']}")

    small = produce_small_metadata()
    large = produce_large_metadata()

    consume_metadata(small, large)


northstar_xcom_objectstorage_demo()