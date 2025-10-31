from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

def say_hello():
    print("Hello from Airflow!")

with DAG(
    dag_id="hello_airflow",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",  # ให้รันทุกวัน
    catchup=False,
) as dag:

    task_1 = PythonOperator(
        task_id="say_hello_task",
        python_callable=say_hello,
    )
