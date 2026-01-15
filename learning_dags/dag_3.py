import json
import pendulum

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator

with DAG(
    "tutorial_dag",
    default_args={"retries": 2},
    description="DAG tutorial",
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example"],
) as dag:
    def extract(**kwargs):
        ti = kwargs["ti"]
        data_str = '{"1001": 301.27, "1002": 433.21, "1003": 502.22}'
        ti.xcom_push("order_data",data_str)
    
    def transform(**kwargs):
        ti = kwargs["ti"]
        extract_data_str = ti.xcom_pull(task_ids="extract",key="order_data")
        order_data = json.loads(extract_data_str)
        total = 0
        for v in order_data.values():
            total+=v
        total_value = {"total_order_value": total}
        total_Val_str = json.dumps(total)
        ti.xcom_push('total_order_value',total_Val_str)
    
    def load(**kwargs):
        ti = kwargs["ti"]
        total_value_Str = ti.xcom_pull(task_ids="transform",key="total_order_value")
        total_val = json.loads(total_value_Str)
        
        print(total_val)
        
    extract_task = PythonOperator(
            task_id="extract",
            python_callable=extract,
        )
    transform_task  = PythonOperator(
        task_id = "transform",
        python_callable=transform,
    )
    load_task = PythonOperator(
        task_id="load",
        python_callable=load
    )
    
    extract_task >> transform_task >> load_task
