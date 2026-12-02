from datetime import datetime, timezone

from airflow.sdk import dag, task, get_current_context


@dag(
    dag_id="northstar_schedule_inspector",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["northstar", "schedule-inspector"],
)
def northstar_schedule_inspector():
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


northstar_schedule_inspector()