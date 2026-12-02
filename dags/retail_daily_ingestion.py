
from airflow.sdk import DAG, task, TaskGroup

from datetime import datetime
from pathlib import Path
import csv
import uuid


# --------------------------------------------------
# File paths
# --------------------------------------------------

SOURCE_FILE = Path("/opt/airflow/data/orders.csv")
OUTPUT_FILE = Path("/opt/airflow/output/orders_transformed.csv")


# --------------------------------------------------
# DAG definition
# --------------------------------------------------

with DAG(
    dag_id="retail_daily_ingestion",
    start_date=datetime(2026, 11, 27),
    schedule=None,
    catchup=False,
    tags=["northstar", "etl", "learning"],
):

    # ==================================================
    # TASK GROUP 1: VALIDATION
    # ==================================================

    with TaskGroup(group_id="validation_group") as validation:

        # Task 1: Check source file
        @task(task_id="check_source_files")
        def check_source_files():

            print("Checking whether source file exists")

            if not SOURCE_FILE.exists():
                raise FileNotFoundError(
                    f"Source file not found: {SOURCE_FILE}"
                )

            print(f"Source file found: {SOURCE_FILE}")

        # Task 2: Validate CSV schema
        @task(task_id="validate_schema")
        def validate_schema():

            required_columns = {
                "order_id",
                "customer_id",
                "order_date",
                "amount",
            }

            with open(SOURCE_FILE, "r", newline="") as file:
                reader = csv.DictReader(file)
                actual_columns = set(reader.fieldnames or [])

            missing_columns = required_columns - actual_columns

            if missing_columns:
                raise ValueError(
                    f"Missing required columns: {missing_columns}"
                )

            print(
                f"Schema validation successful. "
                f"Columns: {actual_columns}"
            )

        # Task 3: Create source manifest
        @task(task_id="record_manifest")
        def record_manifest():

            print("Creating source manifest")

            file_name = SOURCE_FILE.name
            file_size = SOURCE_FILE.stat().st_size

            with open(SOURCE_FILE, "r", newline="") as file:
                reader = csv.DictReader(file)
                record_count = sum(1 for row in reader)

            manifest = {
                "file_name": file_name,
                "file_size": file_size,
                "record_count": record_count,
                "validation_status": "SUCCESS",
            }

            print(f"File name: {file_name}")
            print(f"File size: {file_size} bytes")
            print(f"Record count: {record_count}")
            print("Validation status: SUCCESS")

            return manifest

        manifest = record_manifest()

        check_source_files() >> validate_schema() >> manifest

    # ==================================================
    # TASK GROUP 2: TRANSFORMATION
    # ==================================================

    with TaskGroup(group_id="transformation_group") as transform:

        # Task 4: Prepare raw data
        @task(task_id="prepare_raw_data")
        def prepare_raw_data(manifest):

            print(f"Preparing file: {manifest['file_name']}")
            print(f"Record count: {manifest['record_count']}")

            if manifest["validation_status"] != "SUCCESS":
                raise ValueError("Source validation was not successful")

            print("Raw data preparation completed")

        # Task 5: Transform sales data
        @task(task_id="transform_sales_data")
        def transform_sales_data(manifest):

            print(f"Transforming file: {manifest['file_name']}")
            print(f"Records to transform: {manifest['record_count']}")

            fieldnames = [
                "order_id",
                "customer_id",
                "order_date",
                "amount",
                "amount_with_tax",
            ]

            # Unique temporary file avoids collisions between
            # temporary files created by separate task attempts.
            temp_path = OUTPUT_FILE.with_name(
                f"{OUTPUT_FILE.stem}.{uuid.uuid4().hex}.tmp"
            )

            processed_count = 0

            try:
                with open(SOURCE_FILE, "r", newline="") as file:
                    reader = csv.DictReader(file)

                    with open(temp_path, "w", newline="") as target:
                        writer = csv.DictWriter(
                            target,
                            fieldnames=fieldnames,
                        )

                        writer.writeheader()

                        for row in reader:

                            amount = float(row["amount"])

                            row["amount_with_tax"] = round(
                                amount * 1.10, 2
                            )

                            writer.writerow(row)
                            processed_count += 1

                # Verify processed count before replacing final output
                if processed_count != manifest["record_count"]:
                    raise ValueError(
                        f"Record count mismatch: expected "
                        f"{manifest['record_count']}, "
                        f"processed {processed_count}"
                    )

                # Replace final output only after successful processing
                temp_path.replace(OUTPUT_FILE)

                print("Sales transformation completed")
                print(f"Processed records: {processed_count}")
                print(f"Output file: {OUTPUT_FILE}")

            finally:
                # Remove temporary file if processing failed
                if temp_path.exists():
                    temp_path.unlink()

            # Return only small metadata through XCom
            return {
                "output_path": str(OUTPUT_FILE),
                "processed_count": processed_count,
                "file_name": OUTPUT_FILE.name,
            }

        prepared = prepare_raw_data(manifest)
        transformed = transform_sales_data(manifest)

        prepared >> transformed

    # ==================================================
    # TASK GROUP 3: QUALITY CHECKS
    # ==================================================

    with TaskGroup(group_id="quality_group") as quality:

        # Task 6: Validate transformed row count
        @task(task_id="validate_row_counts")
        def validate_row_counts(manifest, transformed_info):

            output_path = Path(transformed_info["output_path"])

            if not output_path.exists():
                raise FileNotFoundError(
                    f"Transformed output not found: {output_path}"
                )

            with open(output_path, "r", newline="") as file:
                reader = csv.DictReader(file)
                output_count = sum(1 for row in reader)

            expected_count = manifest["record_count"]

            print(f"Expected records: {expected_count}")
            print(f"Actual records: {output_count}")

            if output_count != expected_count:
                raise ValueError(
                    f"Output row count mismatch: "
                    f"expected {expected_count}, "
                    f"found {output_count}"
                )

            print("Row count validation successful")

            return {
                "output_path": str(output_path),
                "validated_record_count": output_count,
                "row_count_status": "SUCCESS",
            }

        # Task 7: Check data quality
        @task(task_id="check_data_quality")
        def check_data_quality(row_count_result):

            output_path = Path(row_count_result["output_path"])

            checked_count = 0

            with open(output_path, "r", newline="") as file:
                reader = csv.DictReader(file)

                for row_number, row in enumerate(reader, start=1):

                    if not row["order_id"].strip():
                        raise ValueError(
                            f"Missing order_id at row {row_number}"
                        )

                    if not row["customer_id"].strip():
                        raise ValueError(
                            f"Missing customer_id at row {row_number}"
                        )

                    try:
                        amount = float(row["amount"])
                        amount_with_tax = float(row["amount_with_tax"])
                    except (ValueError, TypeError):
                        raise ValueError(
                            f"Invalid amount at row {row_number}"
                        )

                    if amount < 0 or amount_with_tax < 0:
                        raise ValueError(
                            f"Negative amount at row {row_number}"
                        )

                    checked_count += 1

            print(f"Records quality-checked: {checked_count}")
            print("Data quality checks successful")

            return {
                "quality_status": "SUCCESS",
                "checked_record_count": checked_count,
                "output_path": str(output_path),
            }

        row_count_result = validate_row_counts(
            manifest,
            transformed,
        )

        quality_result = check_data_quality(row_count_result)

        row_count_result >> quality_result

    # ==================================================
    # TASK GROUP 4: PUBLICATION
    # ==================================================

    with TaskGroup(group_id="publication_group") as publication:

        # Task 8: Mock publication
        @task(task_id="publish_curated_data")
        def publish_curated_data(quality_result):

            output_path = Path(quality_result["output_path"])

            if not output_path.exists():
                raise FileNotFoundError(
                    f"Curated output not found: {output_path}"
                )

            if quality_result["quality_status"] != "SUCCESS":
                raise ValueError(
                    "Cannot publish data that failed quality checks"
                )

            print("Mock publication started")
            print(f"Curated file ready: {output_path}")
            print("Mock publication completed")

            return {
                "publication_status": "SUCCESS",
                "published_file": output_path.name,
            }

        # Task 9: Record audit summary
        @task(task_id="record_audit_summary")
        def record_audit_summary(
            manifest,
            quality_result,
            publication_result,
        ):

            print("Recording audit summary")

            print(f"Source file: {manifest['file_name']}")
            print(f"Source records: {manifest['record_count']}")

            print(
                f"Quality status: "
                f"{quality_result['quality_status']}"
            )

            print(
                f"Published file: "
                f"{publication_result['published_file']}"
            )

            print(
                f"Publication status: "
                f"{publication_result['publication_status']}"
            )

            print("Audit summary completed")

        published = publish_curated_data(quality_result)

        audit = record_audit_summary(
            manifest,
            quality_result,
            published,
        )

        published >> audit

    # ==================================================
    # OVERALL PIPELINE DEPENDENCIES
    # ==================================================

    validation >> transform >> quality >> publication
