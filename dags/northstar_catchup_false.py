from airflow.sdk import dag,task
import pendulum

@dag(
    dag_id='northstar_catchup_false',
    start_date = pendulum.datetime(2026,11,29,tz='Asia/Kolkata'),
    schedule= "@daily",
    catchup=False,
    max_active_runs=1,
)
def northstar_catchup_false():
    @task(task_id="inspect_catchup_false")
    def inspect_catchup_false():
        current_time = pendulum.now('Asia/Kolkata')
        print('Current Time:',current_time)
    inspect_catchup_false()
northstar_catchup_false()