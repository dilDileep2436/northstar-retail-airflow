
from airflow.sdk import dag, task, get_current_context


@dag(
    dag_id="northstar_context_inspector",
    schedule=None,
    catchup=False,
)
def northstar_context_inspector():

    @task
    def inspect_runtime_context():

        context = get_current_context()

        ti = context["ti"]
        dag_run = context["dag_run"]

        print("========== NORTHSTAR RUNTIME REPORT ==========")

        print(f"DAG ID: {ti.dag_id}")
        print(f"Task ID: {ti.task_id}")
        print(f"Run ID: {dag_run.run_id}")
        print(f"Try Number: {ti.try_number}")
        print(f"Map Index: {ti.map_index}")

        print(f"Logical Date: {context['logical_date']}")
        print(f"Data Interval Start: {context['data_interval_start']}")
        print(f"Data Interval End: {context['data_interval_end']}")

        print("==============================================")

    inspect_runtime_context()


northstar_context_inspector()
