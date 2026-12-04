"""Triggered by master_orchestrator_pipeline_v1_*. NAV item ledger -> lakehouse.nav_raw_data.raw_data (incremental MERGE)."""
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
    'spark-nav-raw-incremental-v1',
    is_paused_upon_creation=False,
    default_args=default_args,
    description='NAV item ledger -> lakehouse.nav_raw_data.raw_data (incremental MERGE)',
    schedule=None,
    catchup=False,
    max_active_runs=1,   # one run at a time: parallel runs MERGE/overwrite the same Iceberg tables and conflict
    tags=['lakehouse'],
    template_searchpath=[os.path.dirname(__file__)],
) as dag:
    submit_job = LakehouseSparkOperator(
        task_id='extract_incremantal_data',
        application_file="spark_lakehouse_template.yaml",
        params={
            'app_name': 'spark-nav-data-raw',
            'script': 'ingest_nav_data_raw.py',
            'min_executors': 1,
            'max_executors': 1,
        },
    )
