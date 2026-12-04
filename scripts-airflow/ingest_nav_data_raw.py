"""NAV raw ingestion (Item Ledger Entry) -> Iceberg table lakehouse.nav_raw_data.raw_data

Spark 4.2.1 + Apache Gravitino (Iceberg REST catalog) version of scripts/ingest_nav_data_raw.py
(Spark 4.0.1 + Hive Metastore + Delta). Same source query, same columns, same incremental logic:

  1. watermark = MAX(entry_no) in the target table (0 if the table does not exist yet)
  2. read [ANRML$Item Ledger Entry] rows with entry_no > watermark from SQL Server (JDBC)
  3. UTC -> WAT (Africa/Lagos) on date columns that carry a real time of day this run
  4. join item and process-center dimensions, decode entry_type
  5. first run: create the Iceberg table; later runs: MERGE on entry_no

Differences from the Delta version:
  - catalog `lakehouse` (Gravitino, Iceberg REST; same name in Gravitino and StarRocks), no Hive Metastore and no S3 path: Gravitino owns the
    table location (prod MinIO bucket gravitino-warehouse) and vends S3 credentials to Spark
  - the JDBC result is read ONCE and cached (the old script re-ran the SQL Server query for each
    time-of-day check, the count and the write: 5 reads)
  - the first (full) load reads SQL Server in parallel ranges of entry_no
  - the table is partitioned by month(posting_date); readers need no change
  - commits carry spark.app.id (and job / run_id on the initial load) for change tracking

Environment (secret mssql-db-credentials): DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASS.
Spark settings (catalog, S3, event logs, executors) come from spark-defaults.conf of the
platform (k8s-platform-v2/03-apps/spark-test/spark-connect.yaml, ConfigMap spark-test-defaults).
"""
import datetime
import os
import sys

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast, col, when

JOB = "nav_raw_data"
CATALOG = os.getenv("ICEBERG_CATALOG", "lakehouse")
NAMESPACE = f"{CATALOG}.nav_raw_data"
TABLE = f"{NAMESPACE}.raw_data"

# Business timezone (SQL Server stores UTC, business runs on WAT = UTC+1).
WAT_TZ = "Africa/Lagos"
# Date/time columns that MAY need UTC -> WAT. In NAV/BC these are usually date-only fields
# (always 00:00:00); shifting a bare midnight across the boundary moves it to the previous day.
# So each run checks the data and converts a column only if it carries a real time of day.
TIMESTAMP_COLS = ["posting_date", "document_date", "expiration_date"]

FULL_LOAD_PARTITIONS = int(os.getenv("FULL_LOAD_PARTITIONS", "8"))


# --- 1. credentials -------------------------------------------------------------------------
def env(name, default=None):
    value = os.getenv(name, default)
    if not value:
        sys.exit(f"CRITICAL: environment variable {name} is missing")
    return value


db_host, db_port, db_name = env("DB_HOST"), env("DB_PORT", "1433"), env("DB_NAME")
db_user, db_pass = env("DB_USER"), env("DB_PASS")

jdbc_url = (
    f"jdbc:sqlserver://{db_host}:{db_port};databaseName={db_name};"
    "encrypt=true;trustServerCertificate=true"
)
jdbc_props = {
    "user": db_user,
    "password": db_pass,
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    "fetchsize": "10000",
}

# --- 2. session -----------------------------------------------------------------------------
run_id = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
spark = SparkSession.builder.appName(f"nav-raw-data-{run_id}").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", WAT_TZ)

# Snapshot properties on the initial-load commit (job, run). Every commit (also MERGE) records
# spark.app.id in its summary, which ties it to this run's Spark app and History Server entry.
COMMIT_TAGS = {"snapshot-property.job": JOB, "snapshot-property.run_id": run_id}

print(f"run_id={run_id} target={TABLE}")
print(f"Connecting to {db_host} as user {db_user} on database {db_name}")  # never the password

# --- 3. target table + watermark ------------------------------------------------------------
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
table_exists = spark.catalog.tableExists(TABLE)

if table_exists:
    last_entry_no = spark.sql(f"SELECT MAX(entry_no) FROM {TABLE}").first()[0] or 0
    print(f"Target table exists, incremental MERGE. Watermark entry_no={last_entry_no}")
else:
    last_entry_no = 0
    print("Target table does not exist, full initial load.")

# --- 4. source: incremental ledger (fact) ---------------------------------------------------
ledger_select = """
    SELECT
        ile.[Entry No_]                AS entry_no,
        ile.[Item No_]                 AS item_no,
        ile.[Posting Date]             AS posting_date,
        ile.[Entry Type]               AS entry_type,
        ile.[Source No_]               AS source_no,
        ile.[Document No_]             AS document_no,
        ile.[Description]              AS description,
        ile.[Location Code]            AS location_code,
        ile.[Quantity]                 AS quantity,
        ile.[Remaining Quantity]       AS remaining_quantity,
        ile.[Invoiced Quantity]        AS invoiced_quantity,
        ile.[Global Dimension 1 Code]  AS department,
        ile.[Global Dimension 2 Code]  AS process_center_code,
        ile.[Document Date]            AS document_date,
        ile.[External Document No_]    AS external_doc_no,
        ile.[Document Type]            AS document_type,
        ile.[Document Line No_]        AS document_line_no,
        ile.[Dimension Set ID]         AS dimension_set_id,
        ile.[Qty_ per Unit of Measure] AS qty_per_uom,
        ile.[Unit of Measure Code]     AS uom_code,
        ile.[Purpose]                  AS purpose,
        ile.[Supplier Name]            AS supplier_name,
        ile.[Gen Prod_ Posting Group]  AS gen_prod_posting_group,
        ile.[Vehicle No_]              AS vehicle_no,
        ile.[Project Approval Name]    AS project_approval_name,
        ile.[Capital Repairs]          AS is_capital_repair,
        ile.[Exp_ Date]                AS expiration_date,
        ile.[Trip No_]                 AS trip_no,
        ile.[Inventory Posting Group]  AS inventory_posting_group,
        ile.[User ID]                  AS user_id,
        ile.[Item Type]                AS item_type,
        ile.[Requisition Batch Name]   AS requisition_batch_name,
        ile.[Part Number]              AS part_number,
        ile.[Biometric Id]             AS biometric_id,
        prh.[Order No_]                AS purchase_order_no
    FROM [dbo].[ANRML$Item Ledger Entry] ile
    LEFT JOIN [dbo].[ANRML$Purch_ Rcpt_ Header] prh
        ON prh.[No_] = ile.[Document No_]
"""
ledger_query = f"({ledger_select} WHERE ile.[Entry No_] > {last_entry_no}) t"

if table_exists:
    # Incremental batch: small, one JDBC connection is enough.
    ledger_df = spark.read.jdbc(url=jdbc_url, table=ledger_query, properties=jdbc_props)
else:
    # Full load: split the entry_no range so executors read SQL Server in parallel.
    bounds = spark.read.jdbc(
        url=jdbc_url,
        table="(SELECT MIN([Entry No_]) AS lo, MAX([Entry No_]) AS hi "
              "FROM [dbo].[ANRML$Item Ledger Entry]) b",
        properties=jdbc_props,
    ).first()
    lo, hi = int(bounds["lo"] or 0), int(bounds["hi"] or 0)
    print(f"Full load: entry_no {lo}..{hi} in {FULL_LOAD_PARTITIONS} parallel JDBC reads")
    ledger_df = spark.read.jdbc(
        url=jdbc_url, table=ledger_query, column="entry_no",
        lowerBound=lo, upperBound=hi + 1, numPartitions=FULL_LOAD_PARTITIONS,
        properties=jdbc_props,
    )

# Read SQL Server once; the checks, the count and the write all reuse this. The full load is
# cached on local disk (not memory), so a small executor is enough for it.
ledger_df = ledger_df.persist(StorageLevel.MEMORY_AND_DISK if table_exists else StorageLevel.DISK_ONLY)

# --- 5. UTC -> WAT, only on columns with a real time of day this run (one pass) --------------
present = [c for c in TIMESTAMP_COLS if c in ledger_df.columns]
time_flags = ledger_df.agg(*[
    F.max(
        ((F.hour(col(c)) != 0) | (F.minute(col(c)) != 0) | (F.second(col(c)) != 0)).cast("int")
    ).alias(c)
    for c in present
]).first()

for c in present:
    if time_flags[c]:
        ledger_df = ledger_df.withColumn(c, F.from_utc_timestamp(col(c).cast("timestamp"), WAT_TZ))
        print(f"  '{c}': has time-of-day values -> converted UTC -> WAT")
    else:
        print(f"  '{c}': date-only (all midnight or empty) -> left as-is")

# --- 6. dimensions --------------------------------------------------------------------------
item_df = spark.read.jdbc(
    url=jdbc_url,
    table="""(
        SELECT [Base Unit of Measure] AS uom,
               [No_]                  AS item_no,
               [Description]          AS item_description
        FROM [dbo].[ANRML$Item]) t""",
    properties=jdbc_props,
)
process_center_df = spark.read.jdbc(
    url=jdbc_url,
    table="""(
        SELECT [Code]                      AS process_center_code,
               [Name]                      AS department_process_center,
               [Shortcut Dimension 1 Code] AS department_name
        FROM [dbo].[ANRML$Dimension Value]
        WHERE [Dimension Code] IN ('PROCESS CENTER')) t""",
    properties=jdbc_props,
)

# --- 7. fact + dimensions (same columns as the Delta table) ---------------------------------
final_df = (
    ledger_df
    .join(broadcast(item_df), on="item_no", how="left")
    .join(broadcast(process_center_df), on="process_center_code", how="left")
    .withColumn(
        "entry_type_desc",
        when(col("entry_type") == 0, "Purchase")
        .when(col("entry_type") == 1, "Sale")
        .when(col("entry_type") == 2, "Positive Adjmt")
        .when(col("entry_type") == 3, "Negative Adjmt")
        .when(col("entry_type") == 4, "Transfer")
        .when(col("entry_type") == 5, "Consumption")
        .when(col("entry_type") == 6, "Output")
        .when(col("entry_type") == 8, "Assembly Consumption")
        .when(col("entry_type") == 9, "Assembly Output")
        .otherwise("Unknown"),
    )
)

# --- 8. write -------------------------------------------------------------------------------
row_count = ledger_df.count()

if row_count == 0:
    print("No new records in SQL Server. Nothing to write.")
elif not table_exists:
    print(f"Full initial load: {row_count:,} rows -> {TABLE}")
    writer = (
        final_df.writeTo(TABLE)
        .using("iceberg")
        .partitionedBy(F.months("posting_date"))
        .tableProperty("format-version", "2")
        .tableProperty("write.parquet.compression-codec", "zstd")
        .tableProperty("write.distribution-mode", "hash")
        .tableProperty("comment", "NAV Item Ledger Entry + item/process-center dims (bronze)")
    )
    for k, v in COMMIT_TAGS.items():
        writer = writer.option(k, v)
    writer.create()
    print(f"Initial load complete: {row_count:,} rows written to {TABLE}")
else:
    final_df.createOrReplaceTempView("incremental_batch")
    # Iceberg MERGE (row-level, copy-on-write).
    spark.sql(f"""
        MERGE INTO {TABLE} AS target
        USING incremental_batch AS updates
        ON target.entry_no = updates.entry_no
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"Merge complete: {row_count:,} records upserted into {TABLE}")

ledger_df.unpersist()

# --- 9. what changed (change tracking) ------------------------------------------------------
if row_count:
    spark.sql(f"""
        SELECT committed_at, snapshot_id, operation, summary['spark.app.id'] AS spark_app,
               summary['added-records']   AS added,
               summary['deleted-records'] AS deleted,
               summary['total-records']   AS total
        FROM {TABLE}.snapshots ORDER BY committed_at DESC LIMIT 3
    """).show(truncate=False)

print("Timezone stored : WAT (Africa/Lagos)")
print("Incremental load completed successfully.")
spark.stop()
