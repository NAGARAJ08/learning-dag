from datetime import datetime,timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'retires':1,
    "retry_delay":timedelta(minutes=5)
}

def greet(ti):
    fname = ti.xcom_pull(task_ids='get_name',key='fname')
    lname = ti.xcom_pull(task_ids='get_name',key='lname')
    age = ti.xcom_pull(task_ids='get_Age',key='age')
    print(f"hello ! my name is {fname} {lname} and i am {age} years old")
    
def get_Age(ti):
    ti.xcom_push(key='age',value=30)

def get_name(ti):
    ti.xcom_push(key='fname',value='Airflow User')
    ti.xcom_push(key='lname',value='DAG Four')

with DAG(
    default_args = default_args,
    dag_id="dag_one_yt_four",
    catchup = True,
    schedule=None,
    start_date=datetime(2021,10,6),
) as dag:
    
    task1 = PythonOperator(
        task_id = 'greet',
        python_callable=greet,
    )
    
    task2 = PythonOperator(
        task_id = 'get_name',
        python_callable=get_name
    )
    
    task3 = PythonOperator(
        task_id = 'get_Age',
        python_callable=get_Age
    )   

    [task2 , task3] >> task1
