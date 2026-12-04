"""Read-only smoke test for the Airflow -> Spark 4.2.1 -> Gravitino path (DAG airflow3-spark-smoke-test)."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("spark-smoke-test").getOrCreate()
n = spark.range(0, 1_000_000, numPartitions=4).count()
assert n == 1_000_000, n
spark.sql("SHOW NAMESPACES IN lakehouse").show(truncate=False)
print(f"SMOKE TEST OK: range count {n:,}")
spark.stop()
