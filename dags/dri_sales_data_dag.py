"""Manual trigger only (as before). lakehouse.dri_db.dri_prod + NAV customers -> lakehouse.dri_db.dri_sales_db (full rebuild)."""
from airflow.sdk import DAG
import os
import pendulum

from lakehouse_spark import LakehouseSparkOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2024, 1, 1, tz="UTC"),
}

with DAG(
    'DRI-Sales-Data',
    is_paused_upon_creation=False,
    default_args=default_args,
    description='DRI sales -> lakehouse.dri_db.dri_sales_db (full rebuild)',
    schedule=None,
    catchup=False,
    max_active_runs=1,   # one run at a time: parallel runs MERGE/overwrite the same Iceberg tables and conflict
    tags=['lakehouse'],
    template_searchpath=[os.path.dirname(__file__)],
) as dag:
    submit_job = LakehouseSparkOperator(
        task_id='dri_sales_data',
        application_file="spark_lakehouse_template.yaml",
        params={
            'app_name': 'dri-sales-data',
            'script': 'dri_sales_data.py',
            'min_executors': 1,
            'max_executors': 1,
        },
    )
