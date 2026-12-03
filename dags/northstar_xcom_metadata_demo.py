from airflow.sdk import dag,task,get_current_context
from datetime import datetime
@dag(
    dag_id='northstar_xcom_metadata_demo',
    schedule=None,
    catchup=False,
)
def northstar_xcom_metadata_demo():
    @task
    def validate_orders_delivery():
        context = get_current_context()
        dag_run = context['dag_run']
        return {
            "source" : "orders",
            "record_count" : 100,
            "status" : "VALID",
            "manifest_key" : "xyz/xyz/xyz.json",
            "current_run_id" : dag_run.run_id
        }

    @task
    def submit_glue_transformation(metadata):
        glue_metadata = {
            "glue_run_id" : "jr_synthatic_123",
            "curated_prefix" : "curated/orders/",
            "input_manifest_ref" : metadata['manifest_key'],
            "output_record_count" : metadata["record_count"]
        }
        return glue_metadata

    @task
    def verify_athena_results(glue_metadata):
        athena_metadata = {
            "table_name": "curated_orders",
            "quality_status": "PASSED",
            "verified_row_count": glue_metadata["output_record_count"],
            "rejected_row_count": 0
        }

        print('Athena Verification completed')
        print("Athena results:")
        print("Athena results", athena_metadata)
        return athena_metadata
    metadata = validate_orders_delivery()
    glue_metadata = submit_glue_transformation(metadata)
    athena_metadata = verify_athena_results(glue_metadata)
northstar_xcom_metadata_demo()