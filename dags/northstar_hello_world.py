
from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator


def say_hello():
    print("Hello from Northstar Retail!")
    print("My first Airflow DAG is running successfully.")


with DAG(
    dag_id="northstar_hello_world",
    start_date=datetime(2026, 11, 26),
    schedule=None,
    catchup=False,
    tags=["northstar", "learning"],
) as dag:

    hello_task = PythonOperator(
        task_id="say_hello",
        python_callable=say_hello,
    )
