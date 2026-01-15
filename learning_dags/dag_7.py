from datetime import datetime,timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    'owner':'Nagaraj',  
    'retries':1,
    'retry_delay':timedelta(minutes=5)
}

with DAG(
    dag_id="dag_five_",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026,1,12),
    catchup=False,
    schedule='@daily',
    tags=['example-yt']
) as dag:
    
    task1 = BashOperator(
        task_id='print_date',
        bash_command='date'
    )
    
    task2 = BashOperator(
        task_id='sleep',
        bash_command='sleep 5'
    )
    
    task3 = BashOperator(
        task_id='print_whoami',
        bash_command='whoami'
    )
    
    task1 >> task2 >> task3
