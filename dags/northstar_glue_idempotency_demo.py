from airflow.sdk import dag,task,get_current_context
from datetime import datetime, timedelta
import hashlib
import json
import os
import uuid

LEDGER_PATH = "/opt/airflow/data/glue_execution_ledger.json"

@dag(
    dag_id='northstar_glue_idempotency_demo',
    description=' POC Xcom Lifecylce Retries and Idempotency',
    schedule=None,
    start_date = datetime( 2026,12,3),
    catchup=False
)
def northstar_glue_idempotency_demo():
    @task
    def prepare_transformation_metadata():
        manifest_ref = 's3://northstar-orders/raw/orders/orders.csv'
        context = get_current_context()
        data_interval_start = context['data_interval_start']
        data_interval_end   = context['data_interval_end']
        transformation_key =  f"{manifest_ref}|{data_interval_start.isoformat()}|{data_interval_end.isoformat()}" 
        transformation_id = hashlib.sha256(transformation_key.encode()).hexdigest()

        return {
            "manifest_ref" : manifest_ref,
            "transformation_id" : transformation_id,
            "data_interval_start" :data_interval_start.isoformat(),
            "data_interval_end" : data_interval_end.isoformat()
        }
    @task(retries=1, retry_delay=timedelta(seconds=10))
    def submit_glue_job(metadata):
        transformation_id = metadata['transformation_id']
        context = get_current_context()
        try_number = context['ti'].try_number
        # Check whether ledger exists and Read
        if os.path.exists(LEDGER_PATH):
            with open(LEDGER_PATH,"r") as file:
                ledger = json.load(file)
        else:
            ledger={}

        reused = False
        # Check whether transformation already exists
        if transformation_id in ledger:
            glue_job_id = ledger[transformation_id]
            print("Exisitng Glue execution found!")
            print(f"Reusing Glue Job ID: {glue_job_id}")
            reused = True
        else:
            print("No exisitng execution found")

            # Simulate Glue submission
            glue_job_id = f"glue-job-{uuid.uuid4()}"

            print("Submitting simulated Glue job...")
            print(f"Generated Glue Job Id: {glue_job_id}")

            #save execution in ledger
            ledger[transformation_id]=glue_job_id

            with open(LEDGER_PATH,"w") as file:
                json.dump(ledger,file,indent=4)

            print("Glue execution saved in ledger")

        # raising  failure at first attempt
        if try_number == 1 and not reused:
            print("First attempt detected.")
            print("Simulating Airflow failure after Glue submission.")
            
            raise Exception("Simulated failure after saving Glue Job ID")

        # Return job metadata
        return {
             "transformation_id": transformation_id,
             "glue_job_id": glue_job_id,
             "reused":reused
        }
    @task
    def verify_glue_execution(job_metadata):

        transformation_id = job_metadata['transformation_id']
        glue_job_id = job_metadata['glue_job_id']
        reused = job_metadata["reused"]

        print(f"Transformation ID: {transformation_id}")
        print(f"Glue Job ID: {glue_job_id}")
        print(f"Existing execution reused: {reused}")
        
        if reused:
            print("SUCCESS: Existing Glue execution was reused.")
        else:
            print("Glue execution metadata received.")

    metadata = prepare_transformation_metadata()
    job_metadata = submit_glue_job(metadata)
    verify_glue_execution(job_metadata)
    
northstar_glue_idempotency_demo()