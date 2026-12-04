# =============================================================================
# Logistics vendor / driver dimension -> lakehouse (Spark 4.2 + Iceberg + Gravitino)
#
# Adds what logistics.raw_data / active_trips / vehicle_master do not carry, for
# vendor-wise and driver-wise performance (Superset "Logistics Command Center"):
#
#   lakehouse.logistics.trip_vendor_driver  one row per logistics trip (open + closed):
#       driver vendor tagged on the trip in NAV (filled from Aug-2026), driver
#       employee no, clean driver name / phone, 2nd driver. Join on trip_no.
#   lakehouse.logistics.truck_vendor        one row per truck: its CURRENT vendor
#       (ANRML$Vehicle Master."Driver Vendor") + body / engine / blocked.
#   lakehouse.logistics.driver_vendor       vendor code -> name, trucks and trips.
#
# Full rebuild every run (small: ~118k / 175 / 3 rows), one commit per table.
# No vendor is inferred for trips before NAV started tagging it: driver employee
# no prefixes (CHT/HST/HVG/NSW) do not map 1:1 to vendors (checked 2026-12-04).
#
# Source: SQL Server ANRML (read-only): RGP_NRGP Header, Vehicle Master, Vendor.
# Times: NAV stores UTC; converted to WAT (Africa/Lagos) like logistics_data.py.
#
# Run (until the Airflow DAG is switched):
#   k8s-platform-v2/03-apps/spark-test/run-batch.sh <path>/logistics_vendor_driver.py logistics-vendor
#   Airflow: after logistics_data / logistics_vehicle_data in the logistics DAG (every 3 h).
# Env: DB_HOST, DB_PORT (1433), DB_NAME (ANRML), DB_USER, DB_PASS   (secret mssql-db-credentials)
#      ICEBERG_CATALOG (default lakehouse)
#      WRITE_TO_LAKEHOUSE (1/0, default 1; 0 = read, build and check only, no writes)
# =============================================================================
import datetime
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def get_env_var(name, default=None):
    value = os.getenv(name, default)
    if value is None:
        print(f"CRITICAL: Environment variable {name} is MISSING!")
        return ""
    return value


db_host = get_env_var("DB_HOST")
db_port = get_env_var("DB_PORT", "1433")
db_name = get_env_var("DB_NAME", "ANRML")
db_user = get_env_var("DB_USER")
db_pass = get_env_var("DB_PASS")

CATALOG = os.getenv("ICEBERG_CATALOG", "lakehouse")
WRITE = os.getenv("WRITE_TO_LAKEHOUSE", "1") == "1"
SCHEMA = f"{CATALOG}.logistics"
T_TRIP = f"{SCHEMA}.trip_vendor_driver"
T_TRUCK = f"{SCHEMA}.truck_vendor"
T_VENDOR = f"{SCHEMA}.driver_vendor"
WAT_TZ = "Africa/Lagos"

jdbc_url = (f"jdbc:sqlserver://{db_host}:{db_port};databaseName={db_name};"
            "encrypt=true;trustServerCertificate=true")
jdbc_props = {"user": db_user, "password": db_pass,
              "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver", "fetchsize": "10000"}

run_id = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
spark = SparkSession.builder.appName(f"logistics-vendor-driver-{run_id}").getOrCreate()
print(f"Connecting to {db_host} db {db_name} as {db_user}; write={WRITE}; run_id={run_id}")


def read(query):
    return spark.read.jdbc(url=jdbc_url, table=f"({query}) q", properties=jdbc_props)


def wat(col):
    """UTC -> WAT; NAV's empty date (1753-01-01) becomes NULL."""
    c = F.col(col).cast("timestamp")
    return F.when(c > F.lit("1900-01-02").cast("timestamp"), F.from_utc_timestamp(c, WAT_TZ))


def clean_name(col):
    """'Usman Ahmad-08163344461' -> 'USMAN AHMAD' (upper, single spaces, phone removed)."""
    no_phone = F.regexp_replace(F.col(col), r"[\s\-_/]*\+?[0-9][0-9\s]{6,}$", "")
    return F.upper(F.trim(F.regexp_replace(no_phone, r"\s+", " ")))


def phone(col):
    return F.nullif(F.regexp_extract(F.col(col), r"(\+?[0-9]{10,13})", 1), F.lit(""))


def blank_to_null(col):
    return F.nullif(F.trim(F.col(col)), F.lit(""))


# -----------------------------------------------------------------------------
# 1. READ (only the columns needed)
# -----------------------------------------------------------------------------
vendors = read("""
    SELECT [No_] AS vendor_code, LTRIM(RTRIM([Name])) AS vendor_name
    FROM [dbo].[ANRML$Vendor]
    WHERE [No_] IN (SELECT DISTINCT [Driver Vendor] FROM [dbo].[ANRML$RGP_NRGP Header] WHERE [Driver Vendor] <> ''
                    UNION SELECT DISTINCT [Driver Vendor] FROM [dbo].[ANRML$Vehicle Master] WHERE [Driver Vendor] <> '')
""").cache()

trips_src = read("""
    SELECT [Trip No], [Vehicle No_], [Driver Vendor], [Driver 1 Emp_ No_], [Driver 2 Emp_ No_],
           [Driver Name], [Driver No_], [Driver Name 2], [Trip Start Time], [Trip Closing Time],
           [Trip Close], [Trip Clossing Type], [Final Clossing Approval], [Status]
    FROM [dbo].[ANRML$RGP_NRGP Header]
    WHERE [Type] = 1 AND [Logistic Operation] = 1 AND [Trip No] <> ''
""")

trucks_src = read("""
    SELECT [Vehicle No], [Driver Vendor], [Body Type], [Engine Type], [Blocked], [Reason of Availability]
    FROM [dbo].[ANRML$Vehicle Master]
""")

# -----------------------------------------------------------------------------
# 2. BUILD
# -----------------------------------------------------------------------------
v_lookup = vendors.select(F.col("vendor_code").alias("_vc"), F.col("vendor_name").alias("_vn"))
now = F.current_timestamp()

trip = (
    trips_src.select(
        F.col("Trip No").alias("trip_no"),
        F.col("Vehicle No_").alias("vehicle_no"),
        wat("Trip Start Time").alias("trip_start_time"),
        wat("Trip Closing Time").alias("trip_closing_time"),
        F.when((F.col("Trip Close") == 1) & (F.col("Trip Clossing Type") == 0) & (F.col("Final Clossing Approval") == 1),
               F.lit("Closed (approved)"))
         .when(F.col("Trip Close") == 1, F.lit("Closed (not approved)"))
         .otherwise(F.lit("Open")).alias("trip_state"),
        blank_to_null("Driver Vendor").alias("driver_vendor"),
        blank_to_null("Driver 1 Emp_ No_").alias("driver_emp_no"),
        blank_to_null("Driver No_").alias("driver_no"),
        F.col("Driver Name").alias("driver_name_nav"),
        clean_name("Driver Name").alias("driver_name"),
        phone("Driver Name").alias("driver_phone"),
        blank_to_null("Driver 2 Emp_ No_").alias("driver_2_emp_no"),
        F.nullif(clean_name("Driver Name 2"), F.lit("")).alias("driver_2_name"),
    )
    .dropDuplicates(["trip_no"])
    .join(v_lookup, F.col("driver_vendor") == F.col("_vc"), "left")
    .withColumn("driver_vendor_name",
                F.when(F.col("driver_vendor").isNull(), F.lit("Not tagged (before Aug-26)"))
                 .otherwise(F.coalesce(F.col("_vn"), F.col("driver_vendor"))))
    .withColumn("vendor_tagged", F.col("driver_vendor").isNotNull())
    # stable driver key: employee no when NAV has it (from Sep-25), else the cleaned name
    .withColumn("driver_key", F.coalesce(F.col("driver_emp_no"), F.nullif(F.col("driver_name"), F.lit("")), F.lit("UNKNOWN")))
    .withColumn("_run_id", F.lit(run_id)).withColumn("_ingested_at", now)
    .drop("_vc", "_vn")
)

truck = (
    trucks_src.select(
        F.col("Vehicle No").alias("vehicle_no"),
        blank_to_null("Driver Vendor").alias("current_vendor"),
        F.coalesce(blank_to_null("Body Type"), F.lit("Unknown")).alias("body_type"),
        F.col("Engine Type").cast("int").alias("engine_type"),
        F.when(F.col("Vehicle No").like("%_CNG"), F.lit("CNG")).otherwise(F.lit("Diesel")).alias("fuel_type"),
        F.col("Blocked").cast("int").alias("blocked"),
        blank_to_null("Reason of Availability").alias("availability_note"),
    )
    .join(v_lookup, F.col("current_vendor") == F.col("_vc"), "left")
    .withColumn("current_vendor_name", F.coalesce(F.col("_vn"), F.col("current_vendor"), F.lit("No vendor")))
    .withColumn("_run_id", F.lit(run_id)).withColumn("_ingested_at", now)
    .drop("_vc", "_vn")
)

trucks_now = truck.groupBy("current_vendor").agg(F.count("*").alias("trucks_now"),
                                                 F.sum("blocked").alias("blocked_trucks_now"))
trips_by_v = (trip.filter(F.col("trip_state") == "Closed (approved)").groupBy("driver_vendor")
              .agg(F.count("*").alias("closed_trips"), F.min("trip_closing_time").alias("first_tagged_trip"),
                   F.max("trip_closing_time").alias("last_tagged_trip")))
vendor = (
    vendors.join(trucks_now, vendors.vendor_code == trucks_now.current_vendor, "left").drop("current_vendor")
    .join(trips_by_v, vendors.vendor_code == trips_by_v.driver_vendor, "left").drop("driver_vendor")
    .fillna({"trucks_now": 0, "blocked_trucks_now": 0, "closed_trips": 0})
    .withColumn("_run_id", F.lit(run_id)).withColumn("_ingested_at", now)
)

# -----------------------------------------------------------------------------
# 3. CHECKS (fail before writing)
# -----------------------------------------------------------------------------
trip = trip.cache()
n_src = trips_src.count()
n_trip = trip.count()
n_dist = trip.select("trip_no").distinct().count()
closed = trip.filter(F.col("trip_state") == "Closed (approved)").count()
open_ = trip.filter(F.col("trip_state") == "Open").count()
tagged_recent = trip.filter((F.col("trip_state") == "Closed (approved)")
                            & (F.col("trip_closing_time") >= F.lit("2026-09-01").cast("timestamp")))
n_recent = tagged_recent.count()
n_recent_tagged = tagged_recent.filter(F.col("vendor_tagged")).count()
unnamed_vendor = trip.filter(F.col("vendor_tagged") & (F.col("driver_vendor_name") == F.col("driver_vendor"))).count()
n_truck = truck.count()
n_truck_dist = truck.select("vehicle_no").distinct().count()

print(f"CHECK source trips {n_src:,} | table rows {n_trip:,} | distinct trip_no {n_dist:,}")
print(f"CHECK closed+approved {closed:,} | open {open_:,}")
print(f"CHECK vendor tagged on closed trips since Sep-26: {n_recent_tagged:,} of {n_recent:,}")
print(f"CHECK tagged trips whose vendor code has no name: {unnamed_vendor:,}")
print(f"CHECK trucks {n_truck:,} (distinct {n_truck_dist:,})")
vendor.select("vendor_code", "vendor_name", "trucks_now", "blocked_trucks_now", "closed_trips",
              "first_tagged_trip", "last_tagged_trip").show(truncate=False)

errors = []
if n_trip != n_dist:
    errors.append("trip_no not unique")
if n_trip == 0 or closed == 0:
    errors.append("no trips read")
if n_recent and n_recent_tagged / n_recent < 0.95:
    errors.append(f"vendor tagged on only {n_recent_tagged}/{n_recent} closed trips since Sep-26")
if n_truck != n_truck_dist or n_truck == 0:
    errors.append("vehicle_no not unique / empty")
if errors:
    print("❌ CHECKS FAILED:", "; ".join(errors))
    spark.stop()
    sys.exit(1)
print("✅ checks passed")

# -----------------------------------------------------------------------------
# 4. WRITE (one atomic commit per table, tagged with job + run_id)
# -----------------------------------------------------------------------------
if not WRITE:
    print("WRITE_TO_LAKEHOUSE=0 -> nothing written.")
    spark.stop()
    sys.exit(0)

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SCHEMA}")
for df, table in [(trip, T_TRIP), (truck, T_TRUCK), (vendor, T_VENDOR)]:
    (df.writeTo(table).using("iceberg")
       .tableProperty("format-version", "2")
       .tableProperty("write.parquet.compression-codec", "zstd")
       .option("snapshot-property.job", "logistics_vendor_driver")
       .option("snapshot-property.run_id", run_id)
       .createOrReplace())
    print(f"✅ {table}: {spark.table(table).count():,} rows")

spark.stop()
