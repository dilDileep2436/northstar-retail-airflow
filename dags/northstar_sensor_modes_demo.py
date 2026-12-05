from airflow.sdk import dag
import os
import pendulum

from airflow.providers.standard.sensors.python import PythonSensor

FILE_PATH = "/opt/airflow/data/retail/raw/orders/orders.csv"


def check_delivery():
    """Check whether the retail orders CSV file exists."""
    return os.path.isfile(FILE_PATH)

@dag(
    dag_id='northstar_sensor_modes_demo',
    description="Airflow 3.3.1 - Poke vs Reschedule demonstration",
    schedule= None,
    start_date=pendulum.datetime( 2026, 12, 4 ,tz='Asia/Kolkata' ),
    catchup = False,
    tags=["northstar", "module-06", "sensors","retail"],
)
def northstar_sensor_modes_demo():
    sensor_poke = PythonSensor(
        task_id='sensor_poke',
        python_callable = check_delivery,
        mode='poke',
        poke_interval=30,
        timeout=300,
        retries=0,
    )
    sensor_reschedule = PythonSensor(
        task_id='sensor_reschedule',
        python_callable = check_delivery,
        mode='reschedule',
        poke_interval=30,
        timeout=300,
        retries=0
    )
northstar_sensor_modes_demo()