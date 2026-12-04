"""
DRI production/sales extract (Spark 4.2.1 + Iceberg over Gravitino).

Migrated from scripts/ingest_dri_data.py (Delta + Hive metastore). Same logic, same table names:
  source  lakehouse.nav_raw_data.raw_data   (built by ingest_nav_data_raw.py)
  target  lakehouse.dri_db.dri_prod         (full rebuild every run, as before)

The catalog comes from spark-defaults (spark.sql.catalog.lakehouse, Gravitino Iceberg REST);
no S3 paths or keys here: Gravitino owns the table location and vends credentials.
"""
import datetime
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

CATALOG = os.getenv("ICEBERG_CATALOG", "lakehouse")
SOURCE_TABLE = f"{CATALOG}.nav_raw_data.raw_data"
TARGET_NS = f"{CATALOG}.dri_db"
TARGET_TABLE = f"{TARGET_NS}.dri_prod"

DRI_ITEMS = ["FGDRIGRDG1104", "FGDRIFNDF1101", "FGDRIGRDG1101", "FGDRIGRDG1102"]
LUMP_DESCRIPTIONS = ["DRI Lump(A-Grade- Fe(M)-80%)", "DRI Lump(B-Grade-<80%)", "Iron-ore Lumps"]
KILNS = {"40GU0100": "Kiln 1", "40GU0200": "Kiln 2", "40GU1100": "Kiln 3", "40GU1200": "Kiln 4"}

run_id = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
spark = SparkSession.builder.appName(f"dri-daily-data-{run_id}").getOrCreate()

print(f"Reading {SOURCE_TABLE}")
raw = spark.table(SOURCE_TABLE)

kiln = col("process_center_code")
kiln_expr = None
for code, name in KILNS.items():
    kiln_expr = when(kiln == code, name) if kiln_expr is None else kiln_expr.when(kiln == code, name)

dri_output = (
    raw
    .filter(col("item_no").isin(DRI_ITEMS))
    .filter(col("entry_type_desc").isin("Output", "Sale"))
    .withColumn("quantity_mt", col("quantity") / 1000)
    .withColumn(
        "product_name",
        when(col("item_description").isin(LUMP_DESCRIPTIONS), "DRI Lumps")
        .when(col("item_description") == "Iron-Ore Fines", "DRI Fines")
        .otherwise(col("item_description")),
    )
    # overwrite the code with the kiln name (as before)
    .withColumn("process_center_code", kiln_expr.otherwise(kiln))
)

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {TARGET_NS}")

# Full rebuild: one atomic Iceberg commit (readers see the old or the new table, never half).
(
    dri_output.writeTo(TARGET_TABLE)
    .using("iceberg")
    .tableProperty("format-version", "2")
    .tableProperty("write.parquet.compression-codec", "zstd")
    .tableProperty("comment", "DRI output + sales (4 DRI items) from nav_raw_data.raw_data; full rebuild by ingest_dri_data.py")
    .option("snapshot-property.job", "ingest_dri_data")
    .option("snapshot-property.run_id", run_id)
    .createOrReplace()
)

rows = spark.table(TARGET_TABLE).count()
print(f"Wrote {rows:,} rows to {TARGET_TABLE}")
spark.sql(f"SELECT committed_at, operation, snapshot_id FROM {TARGET_TABLE}.snapshots "
          "ORDER BY committed_at DESC LIMIT 3").show(truncate=False)
print("DRI Ingestion Job Completed Successfully.")
spark.stop()
