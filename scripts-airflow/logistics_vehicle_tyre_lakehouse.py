# =============================================================================
# Logistics masters -> lakehouse (Spark 4.2 + Iceberg + Gravitino)
# Replaces the write cells of koyla-report.ipynb and logistics_tyre.ipynb (old stack: Delta / Hive).
#
# Targets (Iceberg, full rebuild each run, one atomic commit per table):
#   lakehouse.koyla.koyla_vehicles    1 row per Koyla truck (EXPLORATION db, "Koyla Energy Limited$Vehicle Master")
#   lakehouse.koyla.koyla_limit       1 row per body type: minimum / maximum payload ("...$Vehicle Body Type")
#   lakehouse.logistics.tyre_module   1 row per tyre history entry (ANRML db, "ANRML$Tyre History" + "ANRML$MAKE")
#
# Table and column names are the same as the old Delta tables, so the Superset datasets only change
# `delta_test.` to `lakehouse.` (datasets 144-147, 168, 169: Logistics Tyre Module + Logistics Operational).
#
# Same logic as the notebooks, plus:
#   - credentials from env only (no password or token in code)
#   - only the needed columns are read from SQL Server
#   - MAKE is de-duplicated per make code, so the join can never multiply tyre rows
#   - checks before writing: data not empty, key unique, row count unchanged by the joins;
#     a failed check raises (Airflow task fails) and the existing table is left as it is
#
# Usage:
#   spark-submit logistics_vehicle_tyre_lakehouse.py                     # all tables
#   spark-submit logistics_vehicle_tyre_lakehouse.py tyre_module         # or: koyla_vehicles koyla_limit tyre_module
#   k8s-platform-v2/03-apps/spark-jobs/run-batch.sh <path>/logistics_vehicle_tyre_lakehouse.py logistics-masters
#   Airflow: dags/logistics_data_dag.py, task extract_vehicle_tyre_masters (after the vehicle master)
#
# Env: DB_HOST, DB_PORT (1433), DB_USER, DB_PASS                     (secret mssql-db-credentials)
#      ANRML_DB_NAME (default: DB_NAME, else ANRML)  KOYLA_DB_NAME (default EXPLORATION)
#      ICEBERG_CATALOG (default lakehouse)  WRITE_TO_LAKEHOUSE (1/0, default 1; 0 = compute + check only)
# =============================================================================

import datetime
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# -----------------------------------------------------------------------------
# 1. SAFE CREDENTIAL LOADING
# -----------------------------------------------------------------------------
def get_env_var(name, default=None):
    value = os.getenv(name, default)
    if value is None:
        print(f"CRITICAL: Environment variable {name} is MISSING!")
        return ""
    return value


db_host = get_env_var("DB_HOST")
db_port = get_env_var("DB_PORT", "1433")
db_user = get_env_var("DB_USER")
db_pass = get_env_var("DB_PASS")
anrml_db = os.getenv("ANRML_DB_NAME") or os.getenv("DB_NAME") or "ANRML"
koyla_db = os.getenv("KOYLA_DB_NAME", "EXPLORATION")

CATALOG = os.getenv("ICEBERG_CATALOG", "lakehouse")
WRITE = os.getenv("WRITE_TO_LAKEHOUSE", "1") == "1"
RUN_ID = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
JOB = "logistics_vehicle_tyre_lakehouse"


# -----------------------------------------------------------------------------
# 2. JDBC CONFIGURATION (one URL per SQL Server database)
# -----------------------------------------------------------------------------
def jdbc_url(database):
    return (f"jdbc:sqlserver://{db_host}:{db_port};"
            f"databaseName={database};"
            "encrypt=true;"
            "trustServerCertificate=true")


jdbc_props = {
    "user": db_user,
    "password": db_pass,
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
}

spark = SparkSession.builder.appName(f"logistics-masters-{RUN_ID}").getOrCreate()
# keep SQL Server datetime values exactly as stored (no shift), same as the old koyla notebook
spark.conf.set("spark.sql.session.timeZone", "UTC")


def read_sql(database, sql):
    return spark.read.jdbc(url=jdbc_url(database), table=f"({sql}) t", properties=jdbc_props)


# -----------------------------------------------------------------------------
# 3. CHECKS + WRITE
# -----------------------------------------------------------------------------
def check(df: DataFrame, name, key=None, expected_rows=None):
    n = df.count()
    if n == 0:
        raise RuntimeError(f"{name}: 0 rows from SQL Server - not writing, existing table kept")
    if key:
        dup = df.groupBy(key).count().filter("count > 1").count()
        if dup:
            raise RuntimeError(f"{name}: {dup} duplicate values of {key}")
    if expected_rows is not None and n != expected_rows:
        raise RuntimeError(f"{name}: {n} rows after joins, expected {expected_rows} (a join multiplied rows)")
    print(f"  {name}: {n:,} rows, checks OK", flush=True)
    return n


def write_table(df: DataFrame, schema, table):
    full = f"{CATALOG}.{schema}.{table}"
    if not WRITE:
        print(f"  WRITE_TO_LAKEHOUSE=0 -> not writing {full}", flush=True)
        return
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{schema}")
    (df.writeTo(full).using("iceberg")
       .tableProperty("format-version", "2")
       .tableProperty("write.parquet.compression-codec", "zstd")
       .option("snapshot-property.job", JOB)
       .option("snapshot-property.run_id", RUN_ID)
       .createOrReplace())
    print(f"  written {full}", flush=True)


# -----------------------------------------------------------------------------
# 4. TABLES
# -----------------------------------------------------------------------------
def koyla_vehicles():
    """Koyla truck master (from koyla-report.ipynb). Engine type 1 = Diesel, 2 = CNG."""
    df = read_sql(koyla_db, """
        SELECT [Vehicle No], [Vehicle Model No], [Body Type], [Make Code], [Make Name], [Engine Type]
        FROM [dbo].[Koyla Energy Limited$Vehicle Master]""")
    df = df.select(
        F.col("Vehicle No").alias("vehicle_no"),
        F.col("Vehicle Model No").alias("vehicle_model_no"),
        F.col("Body Type").alias("body_type"),
        F.col("Make Code").alias("make_code"),
        F.col("Make Name").alias("make_name"),
        F.when(F.col("Engine Type") == 1, "Diesel")
         .when(F.col("Engine Type") == 2, "CNG")
         .otherwise("Unknown")
         .alias("engine_type"),
    )
    check(df, "koyla_vehicles", key="vehicle_no")
    write_table(df, "koyla", "koyla_vehicles")


def koyla_limit():
    """Payload limits per body type (from koyla-report.ipynb)."""
    df = read_sql(koyla_db, """
        SELECT [Body Type], [Minimum Payload], [Maximum Payload]
        FROM [dbo].[Koyla Energy Limited$Vehicle Body Type]""")
    df = df.select(
        F.col("Body Type").alias("body_type"),
        F.col("Minimum Payload").alias("minimum_payload"),
        F.col("Maximum Payload").alias("maximum_payload"),
    )
    check(df, "koyla_limit", key="body_type")
    write_table(df, "koyla", "koyla_limit")


def tyre_module():
    """Tyre history with make name and fuel type (from logistics_tyre.ipynb)."""
    hist = read_sql(anrml_db, """
        SELECT [Entry No_], [Tyre Serial No_], [Truck No_], [Tyre Make Code], [Tyre No_],
               [Fitted Kms], [Fitted Tyre Depth], [Fitted Date], [Changed KMS], [Reason For Change],
               [Change Date], [Change Depth], [Depth Consumed], [Total Running KMS], [Reuseable],
               [Tyre Allocation Type], [Item No_], [Active], [Old Tyre for change], [New Tyre For Change],
               [Closed], [Handover To store], [Hanover DateTime], [Received BY]
        FROM [dbo].[ANRML$Tyre History]""")
    hist = hist.select(
        F.col("Entry No_").alias("entry_no"),
        F.col("Tyre Serial No_").alias("tyre_serial_no"),
        F.col("Truck No_").alias("truck_no"),
        F.col("Tyre Make Code").alias("tyre_make_code"),
        F.col("Tyre No_").alias("tyre_no"),
        F.round(F.col("Fitted Kms"), 2).alias("fitted_kms"),
        F.round(F.col("Fitted Tyre Depth"), 2).alias("fitted_tyre_depth"),
        F.col("Fitted Date").alias("fitted_date"),
        F.round(F.col("Changed KMS"), 2).alias("changed_kms"),
        F.col("Reason For Change").alias("reason_for_change"),
        F.col("Change Date").alias("change_date"),
        F.round(F.col("Change Depth"), 2).alias("change_depth"),
        F.round(F.col("Depth Consumed"), 2).alias("depth_consumed"),
        F.round(F.col("Total Running KMS"), 2).alias("total_running_kms"),
        F.col("Reuseable").alias("reusable"),
        F.col("Tyre Allocation Type").alias("tyre_allocation_type"),
        F.col("Item No_").alias("item_no"),
        F.col("Active").alias("active"),
        F.col("Old Tyre for change").alias("old_tyre_for_change"),
        F.col("New Tyre For Change").alias("new_tyre_for_change"),
        F.col("Closed").alias("closed"),
        F.col("Handover To store").alias("handover_to_store"),
        F.col("Hanover DateTime").alias("handover_datetime"),
        F.col("Received BY").alias("received_by"),
    )
    n_hist = check(hist, "tyre history", key="entry_no")

    # one name per make code, so the left join keeps exactly one row per tyre entry
    make = read_sql(anrml_db, "SELECT [Make Code], [Make Name] FROM [dbo].[ANRML$MAKE]")
    make = (make.select(F.col("Make Code").alias("tyre_make_code"), F.col("Make Name").alias("make_name"))
                .withColumn("_rn", F.row_number().over(
                    Window.partitionBy("tyre_make_code").orderBy(F.col("make_name").asc_nulls_last())))
                .filter("_rn = 1").drop("_rn"))

    df = hist.join(make, on="tyre_make_code", how="left").select(
        "entry_no", "tyre_serial_no", "truck_no",
        "tyre_make_code", "make_name",
        "tyre_no", "fitted_kms", "fitted_tyre_depth", "fitted_date",
        "changed_kms", "reason_for_change", "change_date", "change_depth",
        "depth_consumed", "total_running_kms", "reusable", "tyre_allocation_type",
        "item_no", "active", "old_tyre_for_change", "new_tyre_for_change",
        "closed", "handover_to_store", "handover_datetime", "received_by",
    ).withColumn("fuel_type", F.when(F.col("truck_no").endswith("CNG"), "CNG").otherwise("DIESEL"))

    check(df, "tyre_module", key="entry_no", expected_rows=n_hist)
    write_table(df, "logistics", "tyre_module")


STEPS = {"koyla_vehicles": koyla_vehicles, "koyla_limit": koyla_limit, "tyre_module": tyre_module}


def main():
    names = sys.argv[1:] or list(STEPS)
    unknown = [n for n in names if n not in STEPS]
    if unknown:
        raise SystemExit(f"unknown step(s) {unknown}; choose from {list(STEPS)}")
    print(f"Run {RUN_ID} | catalog={CATALOG} | write={WRITE} | steps={names}", flush=True)
    try:
        for name in names:
            print(f"[{name}]", flush=True)
            STEPS[name]()
    finally:
        spark.stop()
    print("done", flush=True)


if __name__ == "__main__":
    main()
