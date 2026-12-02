from airflow.sdk import dag,task
import pendulum

@dag(
    dag_id='northstar_catchup_true',
    start_date = pendulum.datetime(2026,11,29,tz='Asia/Kolkata'),
    schedule= "@daily",
    catchup=True,
    max_active_runs=1
)
def northstar_catchup_true():
    @task(task_id="inspect_catchup_true")
    def inspect_catchup_true():
        current_time = pendulum.now('Asia/Kolkata')
        print('Current Time:',current_time)
    inspect_catchup_true()
northstar_catchup_true()