from airflow.decorators import dag, task
from datetime import datetime, timedelta

default_args = {
    'retires':1,
    "retry_delay":timedelta(minutes=5)
}


@dag(dag_id="dag_one_yt_task_flow",
     default_args=default_args,start_date=datetime(2021,10,6),
     schedule=None,catchup=False)
def hello_world_dag():
    
    @task()
    def greet(fname: str, lname: str, age: int):
        print(f"hello ! my name is {fname} {lname} and i am {age} years old")
        
    @task()
    def get_Age() -> int:
        return 30

    @task()
    def get_name() -> dict:
        return {'fname': 'Airflow User', 'lname': 'Task Flow'}

    name = get_name()
    age = get_Age()
    greet(name['fname'], name['lname'], age)
    
greet_dag = hello_world_dag()
