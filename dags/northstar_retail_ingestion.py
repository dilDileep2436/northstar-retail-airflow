from airflow.sdk import dag, task, CronDataIntervalTimetable,get_current_context
import pendulum
from datetime import datetime

@dag(
    dag_id="northstar_retail_ingestion",
    start_date=pendulum.datetime(
        2026, 1, 1,
        tz="Asia/Kolkata"
    ),
    schedule=CronDataIntervalTimetable(
        "0 0 * * *",
        timezone=pendulum.timezone("Asia/Kolkata"),
    ),
    catchup=False,
    max_active_runs=1,
    tags=["northstar", "retail", "production"],
)
def northstar_retail_ingestion():
    @task
    def inspect_schedule_context():

        # Capture the actual execution timestamp
        execution_timestamp = datetime.now(timezone.utc)

        # Retrieve Airflow runtime context
        context = get_current_context()

        logical_date = context["logical_date"]
        data_interval_start = context["data_interval_start"]
        data_interval_end = context["data_interval_end"]
        run_id = context["run_id"]
        task_instance = context["task_instance"]

        # Display the discovered values
        print("========== NORTHSTAR SCHEDULE INSPECTOR ==========")

        print(f"Logical Date          : {logical_date}")
        print(f"Data Interval Start   : {data_interval_start}")
        print(f"Data Interval End     : {data_interval_end}")
        print(f"Run ID                : {run_id}")

        print(f"Task ID               : {task_instance.task_id}")
        print(f"DAG ID                : {task_instance.dag_id}")
        print(f"Try Number            : {task_instance.try_number}")
        print(f"Task State            : {task_instance.state}")

        print(f"Execution Timestamp   : {execution_timestamp.isoformat()}")

        print("==================================================")

    inspect_schedule_context()


northstar_retail_ingestion()
