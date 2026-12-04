"""Triggered by master_orchestrator_pipeline_v1_*. lakehouse.nav_raw_data.raw_data -> lakehouse.dri_db.dri_prod (full rebuild)."""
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
    'spark-dri-ingetsion-watch-v1',
    is_paused_upon_creation=False,
    default_args=default_args,
    description='DRI output + sales -> lakehouse.dri_db.dri_prod (full rebuild)',
    schedule=None,
    catchup=False,
    max_active_runs=1,   # one run at a time: parallel runs MERGE/overwrite the same Iceberg tables and conflict
    tags=['lakehouse'],
    template_searchpath=[os.path.dirname(__file__)],
) as dag:
    submit_job = LakehouseSparkOperator(
        task_id='extract_dri_data',
        application_file="spark_lakehouse_template.yaml",
        params={
            'app_name': 'spark-dri-ingestion',
            'script': 'ingest_dri_data.py',
            'min_executors': 1,
            'max_executors': 1,
        },
    )
