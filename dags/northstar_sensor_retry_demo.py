from airflow.sdk import dag
import os
import pendulum

from airflow.providers.standard.sensors.python import PythonSensor

FILE_PATH = "/opt/airflow/data/retail/raw/orders/orders.csv"
MARKER_PATH = "/opt/airflow/data/retail/raw/orders/retry_once.marker"


def simulate_transient_failure_once():
    if not os.path.exists(MARKER_PATH):
        with open(MARKER_PATH, "w") as file:
            file.write("First attempt failed")

        raise ConnectionError("Simulated temporary dependency failure")

    return True

@dag(
    dag_id='northstar_sensor_retry_demo',
    description="Airflow 3.3.1 - Sensor Retry demonstration",
    schedule= None,
    start_date=pendulum.datetime( 2026, 12, 4 ,tz='Asia/Kolkata' ),
    catchup = False,
    tags=["northstar", "module-06", "sensors","retail",'retry'],
)
def northstar_sensor_retry_demo():
    
    sensor_reschedule = PythonSensor(
        task_id='sensor_reschedule',
        python_callable = simulate_transient_failure_once,
        mode='reschedule',
        poke_interval=10,
        timeout=120,
        retries=1,
        retry_delay = pendulum.duration(seconds=15),
        soft_fail = False ,
    )
northstar_sensor_retry_demo()