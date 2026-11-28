from airflow.sdk import DAG,task,TaskGroup

from datetime import datetime

from pathlib import Path
import csv


with DAG( 
    dag_id="retail_daily_ingestion",
    start_date=datetime(2026, 11, 27),
    schedule=None,
    catchup=False,
    tags=["northstar", "etl", "learning"],
    ) :
    
    with TaskGroup(
        group_id='validation_group'
        ) as validation:
        file_path = Path("/opt/airflow/data/orders.csv")
        # Task 1
        @task (task_id='check_source_files')
        def check_source_files():
            print('Validating Source files existance')
            if not file_path.exists():
                raise FileNotFoundError(f"Source file not found: {file_path}")
            print(f"Source file found: {file_path}")

        # Task 2
        @task(task_id='validate_schema')
        def validate_schema():
            required_columns = {
                "order_id",
                "customer_id",
                "order_date",
                "amount"
            }
            with open(file_path,"r",newline="") as file:
                reader = csv.DictReader(file)
                actual_columns = set(reader.fieldnames or [])

            missing_columns = required_columns - actual_columns   
            if missing_columns:
                raise ValueError(f'Missing required Columns: {missing_columns}')
            print(f'Validation of Schema successful . Columns: {actual_columns}')

        # Task 3
        @task(task_id='record_manifest')
        def record_manifest():
            print('Starting the Record manifestation')
            file_name = file_path.name
            file_size = file_path.stat().st_size
            with open(file_path,"r",newline="") as file:
                reader=csv.DictReader(file)
                record_count = sum(1 for row in reader)
            print(f"File name: {file_name}")
            print(f"File size: {file_size} bytes")
            print(f"Record count: {record_count}")
            print("Validation status: SUCCESS")
            return {
                "file_name": file_name,
                "file_size": file_size,
                "record_count": record_count,
                "validation_status": "SUCCESS"
            }

        manifest = record_manifest()
        check_source_files() >> validate_schema() >> manifest

    with TaskGroup(
        group_id='transformation_group'
        ) as transform:
        # Task 4
        @task(task_id='prepare_raw_data')
        def prepare_raw_data(manifest):
            print(f"Preparing file: {manifest['file_name']}")
            print(f"Record count: {manifest['record_count']}")

        # Task 5
        @task(task_id='transform_sales_data')
        def transform_sales_data(manifest):
            print(f"Transforming file: {manifest['file_name']}")
            print(f"Records to transform: {manifest['record_count']}")
            print(f"Validation status: {manifest['validation_status']}")
            input_path = Path("/opt/airflow/data/orders.csv")
            output_path = Path("/opt/airflow/output/orders_transformed.csv")
            temp_path = Path("/opt/airflow/output/orders_transformed.tmp")
            fieldnames = [
                "order_id",
                "customer_id",
                "order_date",
                "amount",
                "amount_with_tax"
            ]
            processed_count = 0
            with open(input_path,"r",newline="") as file:
                reader = csv.DictReader(file)
                with open(temp_path, "w", newline="") as target:
                    writer = csv.DictWriter(target, fieldnames=fieldnames)
                    writer.writeheader()
                    for row in reader:
                        amount = float(row['amount'])
                        row['amount_with_tax']=round(amount*1.1,2)
                        writer.writerow(row)
                        processed_count += 1

            if processed_count != manifest["record_count"]:
                raise ValueError(
                    f"Record count mismatch: expected "
                    f"{manifest['record_count']}, processed {processed_count}"
                )
            temp_path.replace(output_path)
            print("Sales transformation completed")

        prepare_raw_data(manifest) >> transform_sales_data(manifest)
    
    with TaskGroup(
        group_id='quality_group'
        ) as quality:
        # Task 6
        @task(task_id='validate_row_counts')
        def validate_row_counts():
            print('Starting the validate_row_counts')
            print('validate_row_counts completed')

        # Task 7
        @task(task_id='check_data_quality')
        def check_data_quality():
            print('Starting the check_data_quality')
            print('check_data_quality completed')
        
        validate_row_counts() >> check_data_quality()
    
    with TaskGroup(
        group_id='publication_group'
        ) as publication:
        # Task 8
        @task(task_id='publish_curated_data')
        def publish_curated_data():
            print('Starting the publish_curated_data')
            print('publish_curated_data completed')

        # Task 9
        @task(task_id='record_audit_summary')
        def record_audit_summary():
            print('Starting the record_audit_summary')
            print('record_audit_summary completed')
        publish_curated_data() >> record_audit_summary()
    
    validation >> transform >>quality >> publication 


