"""Triggered by master_orchestrator_pipeline_v1_*. Inventory Pipeline -> lakehouse.inventory_bronze / inventory_gold.
Large size: driver 2 cores / 4Gi, 2 executors x 2 cores / 6Gi (5g + 1g); CPU requested 1 core each."""
from airflow.sdk import DAG
import os
import pendulum

from lakehouse_spark import LakehouseSparkOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2024, 1, 1, tz=pendulum.timezone("Asia/Kolkata")),
}

with DAG(
    'spark-inventory-item-stock-pipeline',
    is_paused_upon_creation=False,
    default_args=default_args,
    description='Inventory Pipeline - Item Price, Consumption & Stock (ANRML)',
    schedule=None,
    catchup=False,
    max_active_runs=1,   # one run at a time: parallel runs MERGE/overwrite the same Iceberg tables and conflict
    tags=['lakehouse'],
    template_searchpath=[os.path.dirname(__file__)],
) as dag:
    submit_job = LakehouseSparkOperator(
        task_id='extract_inventory_item_stock_pipeline',
        pool_slots=4,   # large run: driver 2 cores / 4Gi + 2 executors x 6Gi (see lakehouse_spark.py)
        application_file="spark_lakehouse_template.yaml",
        params={
            'app_name': 'spark-inventory-item-stock-v1',
            'script': 'inventory_price_stock_medallion.py',
            'min_executors': 2,
            'max_executors': 2,
            'driver_cores': 2,
            'driver_cpu_request': 1,
            'driver_memory': '3g',
            'driver_pod_memory': '4Gi',
            'executor_cores': 2,
            'executor_cpu_request': 1,
            'executor_memory': '5g',
            'executor_memory_overhead': '1g',
        },
    )
