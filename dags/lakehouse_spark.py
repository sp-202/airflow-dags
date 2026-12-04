"""
LakehouseSparkOperator: runs one Spark 4.2.1 job on the lakehouse (Iceberg, Gravitino catalog
"lakehouse"), the same way the old SparkKubernetesOperator DAGs worked: a Jinja YAML template
(application_file, rendered with the DAG's params) describes the job, the DAG only sets params.

    LakehouseSparkOperator(
        task_id="extract_incremantal_data",
        application_file="spark_lakehouse_template.yaml",
        params={"app_name": "spark-nav-data-raw", "script": "ingest_nav_data_raw.py",
                "min_executors": 1, "max_executors": 1},
    )

The rendered template is a driver pod spec; KubernetesPodOperator runs it in namespace spark-test,
streams its log into the task log and deletes it at the end (executors are owned by the driver
pod, so they go with it). All tunables and their defaults: spark_lakehouse_template.yaml.
"""
from datetime import timedelta

import yaml
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator


class LakehouseSparkOperator(KubernetesPodOperator):
    # application_file is rendered by Jinja like SparkKubernetesOperator's (file name -> file content)
    template_fields = (*KubernetesPodOperator.template_fields, "application_file")
    template_ext = (".yaml", ".yml")

    def __init__(self, *, application_file: str, **kwargs):
        self.application_file = application_file
        kwargs.setdefault("namespace", "spark-test")
        kwargs.setdefault("in_cluster", True)
        kwargs.setdefault("random_name_suffix", True)
        kwargs.setdefault("get_logs", True)
        kwargs.setdefault("log_events_on_failure", True)
        kwargs.setdefault("on_finish_action", "delete_pod")
        kwargs.setdefault("startup_timeout_seconds", 900)   # waits for room in the quota / on the node
        kwargs.setdefault("retries", 1)                     # jobs are idempotent (MERGE / overwrite)
        kwargs.setdefault("retry_delay", timedelta(minutes=5))
        super().__init__(**kwargs)

    def execute(self, context):
        # application_file now holds the rendered YAML: it becomes the base pod spec
        self.pod_template_dict = yaml.safe_load(self.application_file)
        return super().execute(context)
