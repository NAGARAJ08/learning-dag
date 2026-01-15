import textwrap
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.operators.bash import BashOperator

with DAG(dag_id="learning_with_docs_one",
         start_date=datetime(2022,1,1),
         schedule="0 0 * * *") as dag:
    
    hello = BashOperator(
        task_id = "hello",
        bash_command="echo airflow"
    )

    @task()
    def airflow():
        print("airflow")
        
    @task()
    def airflow_2():
        print("this is next step")
        
    @task()
    def airflow_3():
        print("this is third step")
    
    hello >> airflow() >> airflow_2() >> airflow_3()
