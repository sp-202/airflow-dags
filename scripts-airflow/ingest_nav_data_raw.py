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

Heavy equipment / vehicle (added 2026-12-10):
  NAV keeps the heavy-equipment code an IR is raised for as a dimension, not as a ledger column
  (ILE [Vehicle No_] is empty for issues). G/L Setup: Shortcut Dimension 7 = HEAVYEQE,
  Shortcut Dimension 8 = VEHICLE. Shortcut dims 3-8 are not stored on the ILE, so they are read
  from [Dimension Set Entry] by Dimension Set ID -> columns heavy_equipment_code/_name,
  vehicle_code/_name.
  - Schema evolution: columns the table lacks are added with ALTER TABLE ADD COLUMNS before the
    MERGE, and every batch is aligned to the table schema (by name, target types, NULL for columns
    the batch does not have). A type change that could lose data stops the job.
  - Backfill: a Dimension Set ID always means the same dimension combination in NAV, so old rows
    are filled in place by one MERGE on dimension_set_id (only rows whose values differ are
    touched). It runs once (table property nav.dims.backfill=<version>) or when
    BACKFILL_DIMENSIONS=1. Undo: CALL lakehouse.system.rollback_to_snapshot(...) to the snapshot
    before it. No reload from SQL Server and nothing deleted on MinIO.

Project approval + corrected rows (added 2026-12-14):
  - Dimension PROJECTAPPROVAL (G/L Setup Shortcut Dimension 4) -> project_approval_dim_code/_name.
    ILE [Project Approval Name] (column project_approval_name) is a different field, always empty.
  - NAV edits posted ledger rows in place ("Correct Dimensions" moves an issue to another
    department / process center / dimension set; applications change Remaining Quantity). The
    entry_no watermark never re-read those (Nov-2026: 19 diesel issues, 2,265 L, still under MINING
    in the lakehouse after NAV moved them to PROJECT). The SQL Server rowversion [timestamp] is now
    stored as row_version; each run reads entry_no > MAX(entry_no) OR rowversion > MAX(row_version)
    and the MERGE updates the changed rows. The watermark is MIN_ACTIVE_ROWVERSION()-1 taken
    before the read (table property nav.rowversion.watermark), so edits made during a run are not lost.
  - Full resync: while the table has no row_version yet (or RESYNC_ALL=1) every ledger row is
    re-read (parallel by entry_no) and merged once. It replaces the dimension backfill in that run.
    The snapshot before the merge is printed as the rollback target.
  - Check: entry_no must be unique in the batch.

Environment (secret mssql-db-credentials): DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASS.
Optional: WRITE_TO_LAKEHOUSE (1/0, default 1; 0 = read, build and check only, no writes)
          BACKFILL_DIMENSIONS (auto/1/0, default auto = only if not done yet for DIMS_VERSION)
          RESYNC_ALL (auto/1/0, default auto = full re-read only while row_version is missing)
Spark settings (catalog, S3, event logs, executors) come from spark-defaults.conf of the
platform (k8s-platform-v2/03-apps/spark/spark-connect.yaml, ConfigMap spark-defaults).
"""
import datetime
import os
import sys

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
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
WRITE = os.getenv("WRITE_TO_LAKEHOUSE", "1") == "1"
BACKFILL_MODE = os.getenv("BACKFILL_DIMENSIONS", "auto").lower()
# Re-read every ledger row once (auto = only while the table has no row_version yet).
RESYNC_MODE = os.getenv("RESYNC_ALL", "auto").lower()

# NAV dimension code -> column prefix. G/L Setup: Shortcut Dimension 4 / 7 / 8.
# (ILE [Project Approval Name] is a separate, always-empty field; the project approval an issue is
#  booked against lives in dimension PROJECTAPPROVAL -> project_approval_dim_code/_name.)
EXTRA_DIMS = {"HEAVYEQE": "heavy_equipment", "VEHICLE": "vehicle", "PROJECTAPPROVAL": "project_approval_dim"}
DIM_COLS = [f"{p}_{s}" for p in EXTRA_DIMS.values() for s in ("code", "name")]
# Bump when EXTRA_DIMS changes, so the next run backfills the old rows again.
DIMS_VERSION = "1:" + ",".join(sorted(EXTRA_DIMS))
BACKFILL_PROP = "nav.dims.backfill"
# SQL Server rowversion captured before the last successful read: the next run re-reads rows changed after it.
ROWVERSION_PROP = "nav.rowversion.watermark"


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

last_row_version = None
if table_exists:
    last_entry_no = spark.sql(f"SELECT MAX(entry_no) FROM {TABLE}").first()[0] or 0
    if "row_version" in spark.table(TABLE).columns:
        _props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {TABLE}").collect()}
        last_row_version = (int(_props[ROWVERSION_PROP]) if _props.get(ROWVERSION_PROP)
                            else spark.sql(f"SELECT MAX(row_version) FROM {TABLE}").first()[0])
    print(f"Target table exists, incremental MERGE. Watermark entry_no={last_entry_no}, "
          f"row_version={last_row_version}")
else:
    last_entry_no = 0
    print("Target table does not exist, full initial load.")

# NAV edits posted ledger rows in place (Correct Dimensions moves an issue to another department /
# process center / project; applications change Remaining Quantity). The entry_no watermark never
# sees those, so the SQL Server rowversion ([timestamp]) is kept as row_version and rows changed
# since the last run are re-read too. Until the table has row_version, every row is re-read once.
resync_all = table_exists and (RESYNC_MODE == "1" or (RESYNC_MODE == "auto" and last_row_version is None))
if resync_all:
    print("Resync: re-reading every ledger row once (no row_version in the table yet, or RESYNC_ALL=1)")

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
        prh.[Order No_]                AS purchase_order_no,
        CAST(ile.[timestamp] AS BIGINT) AS row_version
    FROM [dbo].[ANRML$Item Ledger Entry] ile
    LEFT JOIN [dbo].[ANRML$Purch_ Rcpt_ Header] prh
        ON prh.[No_] = ile.[Document No_]
"""
if resync_all or not table_exists:
    ledger_query = f"({ledger_select}) t"
elif last_row_version is not None:
    ledger_query = (f"({ledger_select} WHERE ile.[Entry No_] > {last_entry_no} "
                    f"OR CAST(ile.[timestamp] AS BIGINT) > {int(last_row_version)}) t")
else:  # RESYNC_ALL=0 on a table without row_version: new entries only (old behaviour)
    ledger_query = f"({ledger_select} WHERE ile.[Entry No_] > {last_entry_no}) t"

# Rowversion low-water mark BEFORE the read: everything committed up to it is in this batch; a row
# changed while the job runs gets a higher rowversion and is picked up by the next run.
read_row_version = int(spark.read.jdbc(
    url=jdbc_url, table="(SELECT CAST(MIN_ACTIVE_ROWVERSION() AS BIGINT) - 1 AS rv) v", properties=jdbc_props,
).first()["rv"])
print(f"Rowversion watermark for this run: {read_row_version}")

if table_exists and not resync_all:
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
ledger_df = ledger_df.persist(StorageLevel.MEMORY_AND_DISK if table_exists and not resync_all
                              else StorageLevel.DISK_ONLY)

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


# Heavy equipment / vehicle dimensions (Shortcut Dim 7 / 8), one row per Dimension Set ID.
# Small (tens of thousands of rows): read in full every run, reused by the batch and the backfill.
dim_pivot = ",\n".join(
    f"""        MAX(CASE WHEN dse.[Dimension Code] = '{code}' THEN dse.[Dimension Value Code] END) AS {prefix}_code,
        MAX(CASE WHEN dse.[Dimension Code] = '{code}' THEN NULLIF(LTRIM(RTRIM(dv.[Name])), '') END) AS {prefix}_name"""
    for code, prefix in EXTRA_DIMS.items()
)
dim_codes = ", ".join(f"'{c}'" for c in EXTRA_DIMS)
dims_df = spark.read.jdbc(
    url=jdbc_url,
    table=f"""(
        SELECT dse.[Dimension Set ID] AS dimension_set_id,
{dim_pivot}
        FROM [dbo].[ANRML$Dimension Set Entry] dse
        LEFT JOIN [dbo].[ANRML$Dimension Value] dv
            ON dv.[Dimension Code] = dse.[Dimension Code] AND dv.[Code] = dse.[Dimension Value Code]
        WHERE dse.[Dimension Code] IN ({dim_codes})
        GROUP BY dse.[Dimension Set ID]) d""",
    properties=jdbc_props,
).persist(StorageLevel.MEMORY_AND_DISK)

# --- 7. fact + dimensions -------------------------------------------------------------------
final_df = (
    ledger_df
    .join(broadcast(item_df), on="item_no", how="left")
    .join(broadcast(process_center_df), on="process_center_code", how="left")
    .join(broadcast(dims_df), on="dimension_set_id", how="left")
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

# --- 8. checks (exit 1 without writing if one fails) ----------------------------------------
row_count = ledger_df.count()
dims_rows = dims_df.count()
dims_sets = dims_df.select("dimension_set_id").distinct().count()
failed = []
if dims_rows != dims_sets:
    failed.append(f"dimension rows not unique per dimension_set_id ({dims_rows} rows, {dims_sets} ids)")
final_count = final_df.count() if row_count else 0
distinct_entries = ledger_df.select("entry_no").distinct().count() if row_count else 0
if distinct_entries != row_count:
    failed.append(f"entry_no not unique in the batch ({row_count:,} rows, {distinct_entries:,} entry_no)")
if final_count != row_count:
    failed.append(f"joins changed the row count ({row_count:,} ledger rows -> {final_count:,})")
print(f"Batch: {row_count:,} ledger rows; dimension sets with {'/'.join(EXTRA_DIMS)}: {dims_sets:,}")
if row_count:
    cov = final_df.agg(*[F.count(c).alias(c) for c in DIM_COLS if c.endswith("_code")]).first().asDict()
    print("  batch rows with a dimension code: " + ", ".join(f"{k}={v:,}" for k, v in cov.items()))
if failed:
    for f in failed:
        print(f"CHECK FAILED: {f}")
    sys.exit(1)


# --- 9. schema evolution helpers ------------------------------------------------------------
INTEGRAL = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)


def safe_cast(src, tgt):
    """True if casting a src column to the table's tgt type cannot lose data."""
    if src == tgt or isinstance(tgt, T.StringType):
        return True
    if isinstance(src, INTEGRAL) and isinstance(tgt, (T.LongType, T.DoubleType, T.DecimalType)):
        return not isinstance(tgt, T.DecimalType) or tgt.precision - tgt.scale >= 19
    if isinstance(src, INTEGRAL) and isinstance(tgt, INTEGRAL):
        return INTEGRAL.index(type(tgt)) >= INTEGRAL.index(type(src))
    if isinstance(src, T.DecimalType) and isinstance(tgt, T.DecimalType):
        return tgt.scale >= src.scale and tgt.precision - tgt.scale >= src.precision - src.scale
    return False


def schema_plan(src_schema, tgt_schema):
    tgt = {f.name: f.dataType for f in tgt_schema}
    src_names = {f.name for f in src_schema}
    add = [f for f in src_schema if f.name not in tgt]
    missing = [n for n in tgt if n not in src_names]
    casts = [(f.name, f.dataType, tgt[f.name]) for f in src_schema if f.name in tgt and f.dataType != tgt[f.name]]
    unsafe = [c for c in casts if not safe_cast(c[1], c[2])]
    return add, missing, casts, unsafe


def align(df, tgt_schema):
    """The batch in the table's column order and types; NULL for columns the batch does not have."""
    return df.select([
        (col(f.name).cast(f.dataType) if f.name in df.columns else F.lit(None).cast(f.dataType)).alias(f.name)
        for f in tgt_schema
    ])


def table_props():
    return {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {TABLE}").collect()}


def last_snapshot():
    r = spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1").first()
    return r[0] if r else None


DIFF_COND = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in DIM_COLS)


# --- 10. write ------------------------------------------------------------------------------
if not table_exists:
    if not WRITE:
        print(f"WRITE_TO_LAKEHOUSE=0 -> would create {TABLE} with {row_count:,} rows. Nothing written.")
    elif row_count == 0:
        print("No records in SQL Server. Nothing to write.")
    else:
        print(f"Full initial load: {row_count:,} rows -> {TABLE}")
        writer = (
            final_df.writeTo(TABLE)
            .using("iceberg")
            .partitionedBy(F.months("posting_date"))
            .tableProperty("format-version", "2")
            .tableProperty("write.parquet.compression-codec", "zstd")
            .tableProperty("write.distribution-mode", "hash")
            .tableProperty("comment", "NAV Item Ledger Entry + item/process-center/heavy-equipment/vehicle/project-approval dims (bronze)")
            .tableProperty(BACKFILL_PROP, DIMS_VERSION)  # rows are complete, no backfill needed
            .tableProperty(ROWVERSION_PROP, str(read_row_version))
        )
        for k, v in COMMIT_TAGS.items():
            writer = writer.option(k, v)
        writer.create()
        print(f"Initial load complete: {row_count:,} rows written to {TABLE}")
else:
    # 10a. schema divergence: the batch may have columns the table lacks (new ones) and the table
    # may have columns the batch lacks (kept, filled with NULL for new rows).
    add, missing, casts, unsafe = schema_plan(final_df.schema, spark.table(TABLE).schema)
    for f in add:
        print(f"  schema: new column {f.name} {f.dataType.simpleString()} -> ADD COLUMN")
    for n in missing:
        print(f"  schema: table column {n} not in the batch -> NULL for new rows")
    for n, s, t in casts:
        print(f"  schema: {n} {s.simpleString()} -> table type {t.simpleString()}{'' if safe_cast(s, t) else '  (UNSAFE)'}")
    if unsafe:
        print("CHECK FAILED: type change(s) that could lose data; change the table on purpose first. Nothing written.")
        sys.exit(1)

    props = table_props()
    do_backfill = BACKFILL_MODE == "1" or (BACKFILL_MODE == "auto" and props.get(BACKFILL_PROP) != DIMS_VERSION)
    if resync_all and do_backfill:
        # every row is re-read with its current dimensions below, a separate backfill would rewrite twice
        print(f"Backfill folded into the resync ({BACKFILL_PROP} -> {DIMS_VERSION} after the merge)")
        do_backfill = False
        mark_dims_after_merge = True
    else:
        mark_dims_after_merge = False
    dims_df.createOrReplaceTempView("nav_dims")
    if do_backfill:
        if add:  # columns not there yet: every row with a matching dimension set gets filled
            todo = spark.sql(f"SELECT COUNT(*) FROM {TABLE} t JOIN nav_dims s "
                             f"ON t.dimension_set_id = s.dimension_set_id").first()[0]
        else:
            todo = spark.sql(f"SELECT COUNT(*) FROM {TABLE} t JOIN nav_dims s "
                             f"ON t.dimension_set_id = s.dimension_set_id AND ({DIFF_COND})").first()[0]
        print(f"Backfill ({BACKFILL_MODE}, {BACKFILL_PROP}={props.get(BACKFILL_PROP)} -> {DIMS_VERSION}): "
              f"{todo:,} existing rows to fill")
    else:
        print(f"Backfill skipped ({BACKFILL_MODE}, {BACKFILL_PROP}={props.get(BACKFILL_PROP)})")

    if not WRITE:
        print("WRITE_TO_LAKEHOUSE=0 -> checks only. Nothing written.")
    else:
        if add:
            cols = ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in add)
            spark.sql(f"ALTER TABLE {TABLE} ADD COLUMNS ({cols})")
            spark.sql(f"REFRESH TABLE {TABLE}")
            print(f"Added columns: {cols}")

        # 10b. backfill old rows in place (one commit; only rows whose values differ are touched)
        if do_backfill:
            before = last_snapshot()
            print(f"Backfill: snapshot before = {before} (rollback target)")
            sets = ", ".join(f"{c} = s.{c}" for c in DIM_COLS)
            spark.sql(f"""
                MERGE INTO {TABLE} AS t
                USING nav_dims AS s
                ON t.dimension_set_id = s.dimension_set_id AND ({DIFF_COND})
                WHEN MATCHED THEN UPDATE SET {sets}
            """)
            left = spark.sql(f"SELECT COUNT(*) FROM {TABLE} t JOIN nav_dims s "
                             f"ON t.dimension_set_id = s.dimension_set_id AND ({DIFF_COND})").first()[0]
            if left:
                print(f"CHECK FAILED: {left:,} rows still differ after the backfill. "
                      f"Roll back with CALL {CATALOG}.system.rollback_to_snapshot('nav_raw_data.raw_data', {before})")
                sys.exit(1)
            spark.sql(f"ALTER TABLE {TABLE} SET TBLPROPERTIES ('{BACKFILL_PROP}' = '{DIMS_VERSION}')")
            print("Backfill complete, all rows match the NAV dimension sets.")

        # 10c. incremental batch
        if row_count == 0:
            print("No new records in SQL Server. Nothing to merge.")
        else:
            if resync_all:
                before = last_snapshot()
                print(f"Resync: snapshot before = {before} (rollback: CALL "
                      f"{CATALOG}.system.rollback_to_snapshot('nav_raw_data.raw_data', {before}))")
            align(final_df, spark.table(TABLE).schema).createOrReplaceTempView("incremental_batch")
            # Iceberg MERGE (row-level, copy-on-write). The batch now has exactly the table's columns.
            spark.sql(f"""
                MERGE INTO {TABLE} AS target
                USING incremental_batch AS updates
                ON target.entry_no = updates.entry_no
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)
            print(f"Merge complete: {row_count:,} records upserted into {TABLE}")
            if mark_dims_after_merge:
                spark.sql(f"ALTER TABLE {TABLE} SET TBLPROPERTIES ('{BACKFILL_PROP}' = '{DIMS_VERSION}')")
        spark.sql(f"ALTER TABLE {TABLE} SET TBLPROPERTIES ('{ROWVERSION_PROP}' = '{read_row_version}')")

ledger_df.unpersist()
dims_df.unpersist()

# --- 11. what changed (change tracking) -----------------------------------------------------
if WRITE and spark.catalog.tableExists(TABLE):
    spark.sql(f"""
        SELECT committed_at, snapshot_id, operation, summary['spark.app.id'] AS spark_app,
               summary['added-records']   AS added,
               summary['deleted-records'] AS deleted,
               summary['total-records']   AS total
        FROM {TABLE}.snapshots ORDER BY committed_at DESC LIMIT 4
    """).show(truncate=False)

print("Timezone stored : WAT (Africa/Lagos)")
print("Incremental load completed successfully." if WRITE else "Check run finished (nothing written).")
spark.stop()
