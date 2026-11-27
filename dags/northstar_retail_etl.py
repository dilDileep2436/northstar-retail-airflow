
from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

from airflow.sdk import Variable


# Task 1: Extract data
def extract_sales():
    print("Extracting retail sales data...")
    print("Sales data extracted successfully.")


# Task 2: Transform data
def transform_sales():
    print("Transforming retail sales data...")
    print("Sales data transformed successfully.")
    #raise ValueError("Simulated transformation failure!")


# Task 3: Load data
def load_sales():
    print("Loading sales data...")
    print("Sales data loaded successfully.")

# Task 4 : check env
def check_environment():
    environment = Variable.get("northstar_environment")
    print(f"Running in {environment} environment")


# Define the DAG
with DAG(
    dag_id="northstar_retail_etl",
    start_date=datetime(2026, 11, 27),
    schedule=None,
    catchup=False,
    tags=["northstar", "etl", "learning"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_sales",
        python_callable=extract_sales,
    )

    transform_task = PythonOperator(
        task_id="transform_sales",
        python_callable=transform_sales,
    )

    load_task = PythonOperator(
        task_id="load_sales",
        python_callable=load_sales,
    )

    environment_task = PythonOperator(
        task_id='check_environment',
        python_callable = check_environment
    )

    # Define execution order
    extract_task >> transform_task >> load_task >> environment_task
