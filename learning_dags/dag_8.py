from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime,timedelta


default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    default_args=default_args,
    dag_id = "cron_dag",
    start_date=datetime(2025,1,10),
    schedule="*/5 * * * *",
) as dag:
    task1 = BashOperator(
        task_id="task1",
        bash_command="echo This is task 1 for cron DAG"
    )
    task1
