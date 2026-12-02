from airflow.sdk import DAG
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
import pendulum
import os

local_tz = pendulum.timezone("Asia/Kolkata")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2024, 1, 1, tz=local_tz),
}

with DAG(
    'spark-inventory-item-stock-pipeline',
    is_paused_upon_creation=False,
    default_args=default_args,
    description='Inventory Pipeline - Item Price, Consumption & Stock (ANRML)',
    schedule=None,
    catchup=False,
    max_active_runs=5,
    template_searchpath=[os.path.dirname(__file__)],
) as dag:

    submit_job = SparkKubernetesOperator(
        task_id='extract_inventory_item_stock_pipeline',
        namespace='default',
        application_file="spark_jinja_template.yaml",
        params={
            's3_endpoint': 'http://minio.default.svc.cluster.local:9000',
            'app_name': "spark-inventory-item-stock-v1",
            'application_file_s3': 's3a://dags/scripts/inventory_price_stock_medallion.py',
            # driver collects lookup maps into Python -> OOMKilled with 1g
            'driver_memory': '2048m',
            'driver_memory_overhead': '1024m',
            'executor_cores': 2,
            'executor_memory': '6144m',
            'min_executors': 1,
            'max_executors': 2,
        }
    )
