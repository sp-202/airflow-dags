"""
NAV MIS lab report -> Iceberg, incremental (Spark 4.2.1 + Iceberg over Gravitino).

Migrated from scripts/ingest_lab_report_data.py (Delta + Hive metastore). Same logic, same table name:
  source  SQL Server [dbo].[ANRML$MIS Lab Report] (read-only, JDBC)
  target  lakehouse.nav_raw_data.lab_report_data

Watermark = MAX(sl_no) of the target; only rows with a higher [Sl_ No_] are read.
One change: MERGE matches on (sl_no, parameter), the same key the batch is deduplicated on.
The old MERGE used sl_no alone, which fails ("multiple source rows matched") in Iceberg as soon as
one sl_no with several parameters is re-read.
"""
import datetime
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, regexp_replace, trim, when
from pyspark.sql.window import Window

CATALOG = os.getenv("ICEBERG_CATALOG", "lakehouse")
TARGET_NS = f"{CATALOG}.nav_raw_data"
TARGET_TABLE = f"{TARGET_NS}.lab_report_data"
SOURCE_SQL_TABLE = "[dbo].[ANRML$MIS Lab Report]"

env = {k: os.getenv(k) for k in ("DB_HOST", "DB_NAME", "DB_USER", "DB_PASS")}
missing = [k for k, v in env.items() if not v]
if missing:
    sys.exit(f"Missing environment variables: {', '.join(missing)}")
db_port = os.getenv("DB_PORT", "1433")
jdbc_url = (f"jdbc:sqlserver://{env['DB_HOST']}:{db_port};databaseName={env['DB_NAME']};"
            "encrypt=true;trustServerCertificate=true")

run_id = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
spark = SparkSession.builder.appName(f"incremental-lab-report-{run_id}").getOrCreate()

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {TARGET_NS}")
table_exists = spark.catalog.tableExists(TARGET_TABLE)

watermark = 0
if table_exists:
    watermark = spark.sql(f"SELECT COALESCE(MAX(sl_no), 0) FROM {TARGET_TABLE}").collect()[0][0]
print(f"Target {TARGET_TABLE} exists: {table_exists}; incremental from SL_No > {watermark}")

query = f"(SELECT * FROM {SOURCE_SQL_TABLE} WHERE [Sl_ No_] > {watermark}) AS src"
df_raw = (
    spark.read.format("jdbc")
    .option("url", jdbc_url)
    .option("dbtable", query)
    .option("user", env["DB_USER"])
    .option("password", env["DB_PASS"])
    .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
    .option("fetchsize", "10000")
    .load()
    .persist()
)

new_rows = df_raw.count()
if new_rows == 0:
    print("No new lab report data found in MS SQL Server.")
    spark.stop()
    sys.exit(0)
print(f"Fetched {new_rows:,} rows from SQL Server")

# --- Column names: lower case, 'sl_ no_' -> sl_no, spaces -> _, dots removed (as before) ---
df = df_raw.toDF(*[c.lower() for c in df_raw.columns]).withColumnRenamed("sl_ no_", "sl_no")
df = df.toDF(*[c.replace(" ", "_").replace(".", "") for c in df.columns])

# --- parameter: strip all '%' (%Fe(T), Fe(T)% -> Fe(T)) ---
if "parameter" in df.columns:
    df = df.withColumn("parameter", trim(regexp_replace(col("parameter"), "%", "")))

# --- one row per (sl_no, parameter) ---
dedup = Window.partitionBy("sl_no", "parameter").orderBy(col("sl_no").desc())
df = df.withColumn("_row_num", F.row_number().over(dedup)).filter(col("_row_num") == 1).drop("_row_num")

df = (
    df.withColumn("department",
                  when(col("department").contains("Mines PIT"), "Mining").otherwise(col("department")))
    .withColumn("ingestion_timestamp", F.current_timestamp())
)

if not table_exists:
    print(f"Initial load: creating {TARGET_TABLE}")
    (
        df.writeTo(TARGET_TABLE)
        .using("iceberg")
        .tableProperty("format-version", "2")
        .tableProperty("write.parquet.compression-codec", "zstd")
        .tableProperty("comment", "NAV MIS Lab Report; incremental by sl_no, ingest_lab_report_data.py")
        .option("snapshot-property.job", "ingest_lab_report_data")
        .option("snapshot-property.run_id", run_id)
        .create()
    )
else:
    df.createOrReplaceTempView("batch_updates")
    spark.sql(f"""
        MERGE INTO {TARGET_TABLE} AS target
        USING batch_updates AS source
        ON target.sl_no = source.sl_no AND target.parameter <=> source.parameter
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

df_raw.unpersist()
print(f"{TARGET_TABLE}: {spark.table(TARGET_TABLE).count():,} rows")
spark.sql(f"SELECT committed_at, operation, snapshot_id FROM {TARGET_TABLE}.snapshots "
          "ORDER BY committed_at DESC LIMIT 3").show(truncate=False)
print("Lab report load completed successfully.")
spark.stop()
