from airflow.sdk import dag
import pendulum

from airflow.providers.standard.sensors.filesystem import FileSensor



@dag(
    dag_id='northstar_deferrable_sensor_demo',
    description="Airflow 3.3.1 - Sensor deferrable FileSensor demonstration",
    schedule= None,
    start_date=pendulum.datetime( 2026, 12, 4 ,tz='Asia/Kolkata' ),
    catchup = False,
    tags=["northstar", "module-06", "sensors","retail",'deferrable'],
)
def northstar_deferrable_sensor_demo():
    
    wait_for_orders_file = FileSensor(
        task_id='wait_for_orders_file',
        filepath="orders.csv",
        deferrable = True,
        poke_interval=10,
        timeout=300,
        retries=0,
    )
northstar_deferrable_sensor_demo()