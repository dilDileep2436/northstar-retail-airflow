
from datetime import datetime

from airflow.sdk import dag, task, get_current_context


@dag(
    dag_id="northstar_dynamic_mapping_demo",
    description="Northstar POC A - Dynamic Task Mapping",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["northstar", "poc", "dynamic-mapping"],
)
def northstar_dynamic_mapping_demo():
    @task
    def discover_region_manifests():

        manifests = [
            {
                "region": "Hyderabad",
                "manifest_ref": "s3://northstar-orders/hyderabad/manifest.json",
                "record_count": 1250,
            },
            {
                "region": "Bangalore",
                "manifest_ref": "s3://northstar-orders/bangalore/manifest.json",
                "record_count": 980,
            },
            {
                "region": "Chennai",
                "manifest_ref": "s3://northstar-orders/chennai/manifest.json",
                "record_count": 1120,
            },
            {
                "region": "Mumbai",
                "manifest_ref": "s3://northstar-orders/mumbai/manifest.json",
                "record_count": 1450,
            },
        ]

        print(f"Discovered {len(manifests)} manifests")

        return manifests

    @task
    def process_region(region_metadata):

        context = get_current_context()
        map_index = context["ti"].map_index

        print(f"Region: {region_metadata['region']}")
        print(f"Manifest: {region_metadata['manifest_ref']}")
        print(f"Record Count: {region_metadata['record_count']}")
        print(f"Map Index: {map_index}")

    process_region.expand(
        region_metadata=discover_region_manifests()
    )

northstar_dynamic_mapping_demo()