"""Manual health check: Airflow -> Spark 4.2.1 driver pod -> executors -> Gravitino catalog lakehouse.
Read-only (spark.range count + SHOW NAMESPACES IN lakehouse)."""
from airflow.sdk import DAG
import os
import pendulum

from lakehouse_spark import LakehouseSparkOperator

with DAG(
    'airflow3-spark-smoke-test',
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    description='Read-only Spark smoke test (spark.range count + SHOW NAMESPACES IN lakehouse)',
    tags=['lakehouse'],
    template_searchpath=[os.path.dirname(__file__)],
) as dag:
    LakehouseSparkOperator(
        task_id='spark_smoke_test',
        application_file="spark_lakehouse_template.yaml",
        params={
            'app_name': 'spark-smoke-test',
            'script': 'spark_smoke_test.py',
            'min_executors': 1,
            'max_executors': 1,
        },
        retries=0,
    )
