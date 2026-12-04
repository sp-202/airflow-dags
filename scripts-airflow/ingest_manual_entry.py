"""
Manual production entries (NAV "Daily Production Details") -> Iceberg, incremental
(Spark 4.2.1 + Iceberg over Gravitino).

Migrated from scripts/ingest_manual_entry.py (Delta + Hive metastore). Same logic, same table name:
  source  SQL Server [dbo].[ANRML$Daily Production Details] (read-only, JDBC)
  target  lakehouse.nav_raw_data.manual_data

Watermark = MAX(hex_timestamp) of the target (SQL Server rowversion); only newer rows are read.
Batch is deduplicated per (Entry_No, Date) (latest rowversion), then MERGE on (Entry_No, Date).
"""
import datetime
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = os.getenv("ICEBERG_CATALOG", "lakehouse")
TARGET_NS = f"{CATALOG}.nav_raw_data"
TARGET_TABLE = f"{TARGET_NS}.manual_data"
ZERO_WATERMARK = "0x0000000000000000"

# --- SQL Server credentials (secret mssql-db-credentials) ---
env = {k: os.getenv(k) for k in ("DB_HOST", "DB_NAME", "DB_USER", "DB_PASS")}
missing = [k for k, v in env.items() if not v]
if missing:
    sys.exit(f"Missing environment variables: {', '.join(missing)}")
db_port = os.getenv("DB_PORT", "1433")
jdbc_url = (f"jdbc:sqlserver://{env['DB_HOST']}:{db_port};databaseName={env['DB_NAME']};"
            "encrypt=true;trustServerCertificate=true")

run_id = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
spark = SparkSession.builder.appName(f"incremental-manual-entry-nav-{run_id}").getOrCreate()

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {TARGET_NS}")
table_exists = spark.catalog.tableExists(TARGET_TABLE)

# --- Watermark ---
watermark = ZERO_WATERMARK
if table_exists:
    last_hex = spark.sql(f"SELECT MAX(hex_timestamp) FROM {TARGET_TABLE}").collect()[0][0]
    if last_hex:
        watermark = f"0x{last_hex}"
print(f"Target {TARGET_TABLE} exists: {table_exists}; watermark {watermark}")

# --- Incremental read (the rowversion is compared in SQL Server) ---
query = f"""(
    SELECT *, CAST([timestamp] AS VARBINARY(8)) AS bin_ts
    FROM [dbo].[ANRML$Daily Production Details]
    WHERE [timestamp] > {watermark}
) AS src"""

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
    print("No new updates found.")
    spark.stop()
    sys.exit(0)
print(f"Fetched {new_rows:,} changed rows from SQL Server")

# --- Clean names, transform, dedupe (as before) ---
df = df_raw.toDF(*[c.replace(" ", "_") for c in df_raw.columns])
df = (
    df.withColumn("hex_timestamp", F.hex(F.col("bin_ts")))
    .withColumn(
        "department_name",
        F.when(F.col("Department") == 1, "Beneficiation")
        .when(F.col("Department") == 2, "Pellet")
        .when(F.col("Department") == 3, "DRI")
        .when(F.col("Department") == 4, "Power")
        .otherwise("Other"),
    )
)
# Key = (Entry_No, Date), the same as the MERGE: Entry_No repeats across dates. (The old script
# deduped on Entry_No alone, which on a full load kept only ~1 row per Entry_No.)
latest_first = Window.partitionBy("Entry_No", "Date").orderBy(F.col("hex_timestamp").desc())
df_final = (
    df.withColumn("row_rank", F.row_number().over(latest_first))
    .filter(F.col("row_rank") == 1)
    .drop("row_rank", "timestamp", "bin_ts")
)

# --- Write ---
if not table_exists:
    print(f"Initial load: creating {TARGET_TABLE}")
    (
        df_final.writeTo(TARGET_TABLE)
        .using("iceberg")
        .tableProperty("format-version", "2")
        .tableProperty("write.parquet.compression-codec", "zstd")
        .tableProperty("comment", "NAV Daily Production Details (manual entries); incremental by rowversion, ingest_manual_entry.py")
        .option("snapshot-property.job", "ingest_manual_entry")
        .option("snapshot-property.run_id", run_id)
        .create()
    )
else:
    df_final.createOrReplaceTempView("batch_updates")
    print(f"Merging {df_final.count():,} deduplicated records...")
    spark.sql(f"""
        MERGE INTO {TARGET_TABLE} AS target
        USING batch_updates AS source
        ON target.Entry_No = source.Entry_No AND target.Date = source.Date
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

df_raw.unpersist()
print(f"{TARGET_TABLE}: {spark.table(TARGET_TABLE).count():,} rows")
spark.sql(f"SELECT committed_at, operation, snapshot_id FROM {TARGET_TABLE}.snapshots "
          "ORDER BY committed_at DESC LIMIT 3").show(truncate=False)
print("ETL Job Completed Successfully.")
spark.stop()
