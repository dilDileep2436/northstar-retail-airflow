
from airflow.sdk import dag, task


@dag(
    dag_id="northstar_dependency_test",
    schedule=None,
    catchup=False,
)
def northstar_dependency_test():

    @task
    def check_s3_files():
        print("Checking S3 files")

    @task
    def validate_data():
        print("Validating data")
        raise ValueError("Data validation failed")

    @task
    def run_glue_job():
        print("Running Glue job")

    @task
    def quality_checks():
        print("Running quality checks")

    @task
    def publish_data():
        print("Publishing data")

    # Create task instances
    check = check_s3_files()
    validate = validate_data()
    glue = run_glue_job()
    quality = quality_checks()
    publish = publish_data()

    # Define sequential dependencies
    check >> validate >> glue >> quality >> publish


# Instantiate the DAG
northstar_dependency_test()
