from airflow.sensors.base import PokeReturnValue

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.base import BaseSensorOperator


class ExampleSensor(BaseSensorOperator):
    def poke(self,context):
        print("poking for condition")
        return True
    
def dummy_task():
    print("Dummy task executed after sensor")

with DAG(
    "sensor_dag",
    default_args={"retries": 1},
    description="DAG with Sensor example",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["sensor-example"],
) as dag:

    sensort_task = ExampleSensor(
        task_id="example_sensor",
        poke_interval = 60,
        timeout = 3600,
        mode="reschedule",
    )   
    
    subsequent_task = PythonOperator(
        task_id="dummy_task",
        python_callable=dummy_task,  
    ) 
    sensort_task >> subsequent_task
    


