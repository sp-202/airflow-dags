# MIGRATED to Spark 4.2.1 + Iceberg (Gravitino catalog "lakehouse") from scripts/inventory_price_stock_medallion.py.
# Only the namespaces (lakehouse.inventory_bronze / lakehouse.inventory_gold) and the two write helpers
# (save, save_stock_snapshot) changed; every query and transformation is identical to the old script.
# =============================================================================
# Inventory Pipeline - Item Price, Consumption & Stock (ANRML)   (Airflow-triggered, spark-submit)
# Daily FULL rebuild: SQL Server (NAV, SELECT only) -> Delta bronze / gold -> validation.
# Read by StarRocks / Superset dashboard 43 "Inventory - Item Price, Consumption & Stock (ANRML)".
#
# Targets (Delta):
#   inventory_bronze.*                              raw query snapshots + run_info (as-of date, ledger watermarks)
#   inventory_gold.purchase_price_history           1 row per purchase receipt ledger entry (MRN line)
#   inventory_gold.vendor_item_price_summary        1 row per item x vendor
#   inventory_gold.dept_item_consumption_monthly    1 row per item x department x month
#   inventory_gold.dept_item_consumption_pattern    1 row per item x department (as of run date)
#   inventory_gold.item_stock_position              1 row per item: stock = SUM(ledger qty), all locations
#   inventory_gold.stock_open_lots                  open item ledger entries (lot-wise stock) with vendor & cost
#   inventory_gold.stock_value_monthly              1 row per department x item category x month
#   inventory_gold.stock_snapshot_daily             1 row per snapshot date x item (APPENDED daily)
#   inventory_gold.item_dept_price_change / price_index_monthly / vendor_price_monthly /
#   dept_item_vendor_* / dept_item_rate_summary / dept_item_purchase_profile   (price-change & vendor pages)
#
# Business rules:
#   - Unit price  = Cost Amount (Actual) / Invoiced Quantity (base UoM); Cost Amount (Actual) = SUM of the
#     entry's Value Entries = invoice cost + item charges (freight). Excluded from price statistics (kept with
#     receipt_status): undo-receipt pairs, purchase returns, not yet invoiced, charges pending, price <= NGN 1.
#   - Consumption = store issues (IR) - issue returns + production consumption (write-offs tracked separately).
#     Department of consumption = ledger Department Code.
#   - Stock = SUM(Item Ledger Entry.Quantity) per item over ALL entry types and ALL locations (no warehouse
#     logic). Department of stock = item's main consumer in the last 12 months, else last purchase department.
#
# Daily run:
#   - full rebuild every run (costs, invoices and freight keep changing for weeks after posting)
#   - one consistent ERP snapshot per run: every query stops at the Item Ledger / Value Entry numbers captured
#     at the start, so validation is exact while NAV keeps posting
#   - every window (last 12 months, ageing, charges pending) uses the run's as-of date (Africa/Lagos)
#   - stock_snapshot_daily keeps history; re-running the same day replaces that day only
#   - any failed validation check raises -> the Airflow task fails
#
# Usage:
#   spark-submit inventory_price_stock_pipeline.py            # full daily run
#   spark-submit inventory_price_stock_pipeline.py gold       # optional: bronze | gold | <gold table> | snapshot | validate
#
# Env: DB_HOST, DB_PORT (1433), DB_NAME, DB_USER, DB_PASS, WRITE_TO_DELTA (1/0, default 1)
# =============================================================================

import os
import sys
import time
import datetime
from zoneinfo import ZoneInfo
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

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
db_name = get_env_var("DB_NAME")
db_user = get_env_var("DB_USER")
db_pass = get_env_var("DB_PASS")

# -----------------------------------------------------------------------------
# 2. JDBC CONFIGURATION
# -----------------------------------------------------------------------------
jdbc_url = (
    f"jdbc:sqlserver://{db_host}:{db_port};"
    f"databaseName={db_name};"
    "encrypt=true;"
    "trustServerCertificate=true"
)

jdbc_props = {
    "user": db_user,
    "password": db_pass,
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    "fetchsize": "10000",
}

# -----------------------------------------------------------------------------
# 3. SPARK SESSION
# -----------------------------------------------------------------------------
run_id = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
RUN_ID = run_id

spark = SparkSession.builder \
    .appName(f"inventory-price-stock-{run_id}") \
    .getOrCreate()

spark.conf.set("spark.sql.session.timeZone", "Africa/Lagos")   # WAT = UTC+1
spark.conf.set("spark.sql.shuffle.partitions", "16")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

print(f"Connecting to {db_host} as user: {db_user} on database: {db_name}")

# -----------------------------------------------------------------------------
# 4. TARGET TABLE CONFIG + RUN CONTEXT
# -----------------------------------------------------------------------------
CATALOG = os.getenv("ICEBERG_CATALOG", "lakehouse")
BRONZE, GOLD = f"{CATALOG}.inventory_bronze", f"{CATALOG}.inventory_gold"
SNAPSHOT_TABLE = "stock_snapshot_daily"
WRITE_TO_DELTA = os.getenv("WRITE_TO_DELTA", "1") == "1"

# as-of date (Lagos) + Item Ledger / Value Entry watermarks, set at the start of the run (capture_run_context)
# so every query of the run sees ONE consistent ERP snapshot
RUN = {"as_of": datetime.datetime.now(ZoneInfo("Africa/Lagos")).date().isoformat(), "ile_max": None, "ve_max": None}


def today():
    """The run's as-of date (Lagos) as a Spark date; used instead of current_date() everywhere."""
    return F.to_date(F.lit(RUN["as_of"]))


def sdiv(a, b):
    """Safe division for ANSI mode: NULL when the divisor is 0 or NULL, never a DIVIDE_BY_ZERO error.
    Every column division in this job goes through here (divisions by a fixed number like / 12 do not need it).
    NULL is what the formulas expect for 'no quantity / no base price', e.g. unit price of an uninvoiced receipt."""
    a = a if isinstance(a, Column) else F.lit(a)
    b = b if isinstance(b, Column) else F.lit(b)
    return F.try_divide(a, b)


# -----------------------------------------------------------------------------
# 5. HELPERS - step logging, SQL Server read, Delta write
# -----------------------------------------------------------------------------
def step(label, fn):
    """Run one step and log its duration and result."""
    t0 = time.time()
    out = fn()
    print(f"[ok] {label} ({time.time() - t0:.0f}s) -> {out}", flush=True)
    return out


def read_nav(sql: str) -> DataFrame:
    """Read a SELECT from SQL Server. Watermark tokens __ILE_MAX__ / __VE_MAX__ / __AS_OF__ are filled in first."""
    assert sql.lstrip().upper().startswith("SELECT"), "SQL Server access must be a SELECT"
    if "__ILE_MAX__" in sql or "__VE_MAX__" in sql:
        assert RUN["ile_max"] and RUN["ve_max"], "watermark not set"
    sql = (sql.replace("__ILE_MAX__", str(RUN["ile_max"])).replace("__VE_MAX__", str(RUN["ve_max"]))
              .replace("__AS_OF__", RUN["as_of"]))
    return spark.read.jdbc(url=jdbc_url, table=f"({sql}) t",
                           properties={**jdbc_props, "preferTimestampNTZ": "true"})


def save(df: DataFrame, full: str, files: int = 2) -> int:
    """Full rebuild of one table as a single atomic Iceberg commit (createOrReplace keeps the table's
    history and swaps the schema when the columns changed; readers never see a half-written table)."""
    if not WRITE_TO_DELTA:
        return df.count()
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {full.rsplit('.', 1)[0]}")
    (df.coalesce(files).writeTo(full).using("iceberg")
       .tableProperty("format-version", "2")
       .tableProperty("write.parquet.compression-codec", "zstd")
       .option("snapshot-property.job", "inventory_price_stock_medallion")
       .option("snapshot-property.run_id", RUN_ID)
       .createOrReplace())
    return spark.read.table(full).count()


tbl = lambda name: spark.read.table(name)  # noqa: E731

# -----------------------------------------------------------------------------
# 6. SQL SERVER QUERIES (bronze sources)
# -----------------------------------------------------------------------------
# ledger tables cut at the run's entry-no watermark (NAV keeps posting while the job runs)
ILE = "(SELECT * FROM [dbo].[ANRML$Item Ledger Entry] WHERE [Entry No_] <= __ILE_MAX__)"
VE = "(SELECT * FROM [dbo].[ANRML$Value Entry] WHERE [Entry No_] <= __VE_MAX__)"

Q_RECEIPTS = f"""
SELECT e.[Entry No_] AS entry_no, CAST(e.[Posting Date] AS date) AS posting_date, e.[Item No_] AS item_no,
       e.[Source No_] AS vendor_no, ISNULL(v.[Name], '') AS vendor_name, e.[Document No_] AS mrn_no,
       ISNULL(NULLIF(rl.[Order No_], ''), ISNULL(rh.[Order No_], '')) AS po_no,
       e.[Location Code] AS location_code, e.[Department Code] AS department_code,
       CAST(e.[Quantity] AS float) AS quantity, CAST(e.[Invoiced Quantity] AS float) AS invoiced_qty,
       CAST(ISNULL(ve.cost_amount_actual, 0) AS float) AS cost_amount_actual,
       CAST(ISNULL(ve.cost_amount_expected, 0) AS float) AS cost_amount_expected,
       CAST(ISNULL(ve.invoice_cost_actual, 0) AS float) AS invoice_cost_actual,
       CAST(ISNULL(ve.charge_cost, 0) AS float) AS charge_cost,
       CAST(rl.[Direct Unit Cost] AS float) AS po_unit_cost, rl.[Unit of Measure Code] AS purch_uom,
       CAST(rl.[Qty_ per Unit of Measure] AS float) AS purch_qty_per_uom,
       CAST(e.[Correction] AS int) AS is_correction,                       -- the "Undo Receipt" entry itself
       CASE WHEN rv.rev IS NOT NULL THEN 1 ELSE 0 END AS is_reversed     -- original line that was undone
FROM {ILE} e
-- Item Ledger Entry "Cost Amount (Actual)" is a NAV FlowField (not stored in SQL) = SUM(Value Entry.Cost Amount (Actual))
LEFT JOIN (SELECT [Item Ledger Entry No_] AS ile_no,
                  SUM([Cost Amount (Actual)]) AS cost_amount_actual,
                  SUM([Cost Amount (Expected)]) AS cost_amount_expected,
                  SUM(CASE WHEN [Item Charge No_] = '' THEN [Cost Amount (Actual)] ELSE 0 END) AS invoice_cost_actual,
                  SUM(CASE WHEN [Item Charge No_] <> '' THEN [Cost Amount (Actual)] ELSE 0 END) AS charge_cost
           FROM {VE} x WHERE [Item Ledger Entry Type] = 0 GROUP BY [Item Ledger Entry No_]) ve ON ve.ile_no = e.[Entry No_]
LEFT JOIN [dbo].[ANRML$Vendor] v ON v.[No_] = e.[Source No_]
LEFT JOIN [dbo].[ANRML$Purch_ Rcpt_ Line] rl ON rl.[Document No_] = e.[Document No_] AND rl.[Line No_] = e.[Document Line No_]
LEFT JOIN [dbo].[ANRML$Purch_ Rcpt_ Header] rh ON rh.[No_] = e.[Document No_]
LEFT JOIN (SELECT DISTINCT [Applies-to Entry] AS rev FROM {ILE} c
           WHERE [Entry Type] = 0 AND [Correction] = 1) rv ON rv.rev = e.[Entry No_]
WHERE e.[Entry Type] = 0 AND e.[Source Type] = 2
"""

MOVE_TYPE = """CASE WHEN e.[Entry Type] = 5 THEN 'Production Consumption'
     WHEN e.[Entry Type] = 3 AND e.[Document No_] LIKE 'IR%' THEN 'Store Issue'
     WHEN e.[Entry Type] = 2 AND e.[Document No_] LIKE 'IR%' THEN 'Issue Return'
     WHEN e.[Entry Type] = 3 AND e.[Document No_] LIKE 'STOCK%' THEN 'Write-off'
     ELSE 'Stock Adjustment' END"""

Q_ISSUES = f"""
SELECT e.[Item No_] AS item_no, e.[Department Code] AS department_code,
       DATEFROMPARTS(YEAR(e.[Posting Date]), MONTH(e.[Posting Date]), 1) AS month_start,
       {MOVE_TYPE} AS movement_type,
       CAST(SUM(-e.[Quantity]) AS float) AS qty_out, CAST(SUM(-ISNULL(ve.cost, 0)) AS float) AS value_out,
       COUNT(*) AS lines, COUNT(DISTINCT e.[Document No_]) AS docs
FROM {ILE} e
LEFT JOIN (SELECT [Item Ledger Entry No_] AS ile_no, SUM([Cost Amount (Actual)] + [Cost Amount (Expected)]) AS cost
           FROM {VE} x WHERE [Item Ledger Entry Type] IN (2, 3, 5) GROUP BY [Item Ledger Entry No_]) ve ON ve.ile_no = e.[Entry No_]
WHERE e.[Entry Type] IN (2, 3, 5)
GROUP BY e.[Item No_], e.[Department Code], DATEFROMPARTS(YEAR(e.[Posting Date]), MONTH(e.[Posting Date]), 1), {MOVE_TYPE}
"""


def _age_bucket(lo, hi):
    cond = f"DATEDIFF(day, e.[Posting Date], CAST('__AS_OF__' AS date)) BETWEEN {lo} AND {hi}"
    return (f"CAST(SUM(CASE WHEN e.[Positive] = 1 AND e.[Open] = 1 AND {cond} "
            f"THEN e.[Remaining Quantity] * ISNULL(ve.cost, 0) / NULLIF(e.[Quantity], 0) ELSE 0 END) AS float)")


# Stock = SUM(Item Ledger Entry.Quantity) per ITEM over all entry types and all locations (no warehouse logic).
ENTRY_TYPES = [(0, "qty_purchase"), (1, "qty_sale"), (2, "qty_positive_adj"), (3, "qty_negative_adj"),
               (4, "qty_transfer"), (5, "qty_consumption"), (6, "qty_output")]
Q_STOCK = f"""
SELECT e.[Item No_] AS item_no,
       {", ".join(f"CAST(SUM(CASE WHEN e.[Entry Type] = {t} THEN e.[Quantity] ELSE 0 END) AS float) AS {c}" for t, c in ENTRY_TYPES)},
       CAST(SUM(CASE WHEN e.[Entry Type] NOT IN (0, 1, 2, 3, 4, 5, 6) THEN e.[Quantity] ELSE 0 END) AS float) AS qty_other,
       CAST(SUM(e.[Quantity]) AS float) AS stock_qty, CAST(SUM(ISNULL(ve.cost, 0)) AS float) AS stock_value,
       CAST(SUM(CASE WHEN e.[Positive] = 1 AND e.[Open] = 1 THEN e.[Remaining Quantity] ELSE 0 END) AS float) AS open_receipt_qty,
       {_age_bucket(0, 90)} AS value_age_0_90d, {_age_bucket(91, 180)} AS value_age_91_180d,
       {_age_bucket(181, 365)} AS value_age_181_365d, {_age_bucket(366, 730)} AS value_age_1_2y,
       {_age_bucket(731, 100000)} AS value_age_over_2y,
       CAST(MIN(CASE WHEN e.[Positive] = 1 AND e.[Open] = 1 THEN e.[Posting Date] END) AS date) AS oldest_open_receipt_date,
       CAST(MAX(CASE WHEN e.[Entry Type] = 0 AND e.[Quantity] > 0 THEN e.[Posting Date] END) AS date) AS last_purchase_date,
       CAST(MAX(CASE WHEN e.[Quantity] > 0 AND e.[Entry Type] <> 4 THEN e.[Posting Date] END) AS date) AS last_inward_date,
       CAST(MAX(CASE WHEN e.[Entry Type] IN (3, 5) AND e.[Quantity] < 0 THEN e.[Posting Date] END) AS date) AS last_issue_date,
       CAST(MAX(CASE WHEN e.[Quantity] < 0 AND e.[Entry Type] <> 4 THEN e.[Posting Date] END) AS date) AS last_outward_date
FROM {ILE} e
LEFT JOIN (SELECT [Item Ledger Entry No_] AS ile_no, SUM([Cost Amount (Actual)] + [Cost Amount (Expected)]) AS cost
           FROM {VE} x GROUP BY [Item Ledger Entry No_]) ve ON ve.ile_no = e.[Entry No_]
GROUP BY e.[Item No_]
HAVING ABS(SUM(e.[Quantity])) > 0.0001 OR ABS(SUM(ISNULL(ve.cost, 0))) > 1
"""

# item x month: qty change (item ledger) and value change (value entries) -> month-end stock per item
Q_STOCK_ITEM_MONTHLY = f"""
SELECT COALESCE(q.item_no, v.item_no) AS item_no, COALESCE(q.month_start, v.month_start) AS month_start,
       CAST(ISNULL(q.qty_change, 0) AS float) AS qty_change, CAST(ISNULL(v.value_change, 0) AS float) AS value_change,
       CAST(ISNULL(v.purchase_value, 0) AS float) AS purchase_value, CAST(ISNULL(v.issue_value, 0) AS float) AS issue_value
FROM (SELECT [Item No_] AS item_no, DATEFROMPARTS(YEAR([Posting Date]), MONTH([Posting Date]), 1) AS month_start,
             SUM([Quantity]) AS qty_change
      FROM {ILE} e GROUP BY [Item No_], DATEFROMPARTS(YEAR([Posting Date]), MONTH([Posting Date]), 1)) q
FULL OUTER JOIN
     (SELECT [Item No_] AS item_no, DATEFROMPARTS(YEAR([Posting Date]), MONTH([Posting Date]), 1) AS month_start,
             SUM([Cost Amount (Actual)] + [Cost Amount (Expected)]) AS value_change,
             SUM(CASE WHEN [Item Ledger Entry Type] = 0 THEN [Cost Amount (Actual)] + [Cost Amount (Expected)] ELSE 0 END) AS purchase_value,
             SUM(CASE WHEN [Item Ledger Entry Type] IN (3, 5) THEN -([Cost Amount (Actual)] + [Cost Amount (Expected)]) ELSE 0 END) AS issue_value
      FROM {VE} x GROUP BY [Item No_], DATEFROMPARTS(YEAR([Posting Date]), MONTH([Posting Date]), 1)) v
  ON v.item_no = q.item_no AND v.month_start = q.month_start
"""

# open item ledger entries = the stock lot by lot (sum of Remaining Quantity of open entries = SUM(Quantity) of the item)
Q_OPEN_ENTRIES = f"""
SELECT e.[Entry No_] AS entry_no, e.[Item No_] AS item_no, CAST(e.[Posting Date] AS date) AS posting_date,
       e.[Entry Type] AS entry_type, e.[Document No_] AS document_no, e.[Department Code] AS department_code,
       CAST(e.[Quantity] AS float) AS quantity, CAST(e.[Remaining Quantity] AS float) AS remaining_qty,
       CAST(ISNULL(ve.cost_actual, 0) AS float) AS cost_amount_actual, CAST(ISNULL(ve.cost_expected, 0) AS float) AS cost_amount_expected
FROM {ILE} e
LEFT JOIN (SELECT [Item Ledger Entry No_] AS ile_no, SUM([Cost Amount (Actual)]) AS cost_actual, SUM([Cost Amount (Expected)]) AS cost_expected
           FROM {VE} x GROUP BY [Item Ledger Entry No_]) ve ON ve.ile_no = e.[Entry No_]
WHERE e.[Open] = 1 AND e.[Remaining Quantity] <> 0
"""

# transfer receipt entry -> the inbound entry it was transferred from (Item Application Entry); followed in Spark
Q_TRANSFER_LINKS = """
SELECT a.[Item Ledger Entry No_] AS entry_no, MIN(a.[Transferred-from Entry No_]) AS from_entry_no
FROM [dbo].[ANRML$Item Application Entry] a
WHERE a.[Transferred-from Entry No_] <> 0 AND a.[Item Ledger Entry No_] <= __ILE_MAX__
GROUP BY a.[Item Ledger Entry No_]
"""

# origin candidates: every inbound (positive) entry that is not a transfer, with its vendor
Q_INBOUND_ORIGIN = f"""
SELECT e.[Entry No_] AS entry_no, e.[Entry Type] AS entry_type, CAST(e.[Posting Date] AS date) AS posting_date,
       e.[Document No_] AS document_no, CASE WHEN e.[Source Type] = 2 THEN e.[Source No_] ELSE '' END AS vendor_no,
       ISNULL(v.[Name], '') AS vendor_name
FROM {ILE} e LEFT JOIN [dbo].[ANRML$Vendor] v ON e.[Source Type] = 2 AND v.[No_] = e.[Source No_]
WHERE e.[Positive] = 1 AND e.[Entry Type] <> 4
"""

Q_ITEMS = """
SELECT i.[No_] AS item_no, i.[Description] AS item_name, i.[Base Unit of Measure] AS uom,
       i.[Item Category Code] AS item_category_code, ISNULL(c.[Description], '') AS item_category_desc,
       i.[Inventory Posting Group] AS inventory_posting_group, CAST(i.[Blocked] AS int) AS item_blocked
FROM [dbo].[ANRML$Item] i LEFT JOIN [dbo].[ANRML$Item Category] c ON c.[Code] = i.[Item Category Code]
"""

Q_LOCATIONS = "SELECT [Code] AS location_code, [Name] AS location_name FROM [dbo].[ANRML$Location]"

# --------------------------------------------------------------------- warehouse -> department / group
# (code prefix, owning department, location group); first match wins. Built from the 98 ANRML locations.
LOCATION_RULES = [
    ("WH/01/01", "MAIN STORE (GUNJENI)", "Stores Warehouse"), ("CS/01/01", "CENTRAL STORE", "Stores Warehouse"),
    ("WH/01/02", "JOB WORK", "Other"), ("WH/01/03", "JOB WORK", "Other"), ("WH/01/04", "NRGP", "Other"),
    ("WH/01/05", "FINISHED GOODS", "Process / Yard"), ("WH/01/06", "BRICK PLANT", "Process / Yard"),
    ("WH/01/07", "BRICK PLANT", "Process / Yard"), ("WH/01/08", "PROJECT", "Process / Yard"),
    ("WH/01/09", "PROJECT", "Process / Yard"), ("WH/01/10", "LOGISTICS", "Stores Warehouse"),
    ("WH/01/11", "MINING", "Stores Warehouse"), ("WH/01/12", "BENEFICIATION", "Stores Warehouse"),
    ("WH/01/13", "PELLET", "Stores Warehouse"), ("WH/01/14", "DRI", "Stores Warehouse"),
    ("WH/01/15", "POWER PLANT", "Stores Warehouse"), ("WH/01/16", "SHEC", "Stores Warehouse"),
    ("WH/01/17", "CSD", "Stores Warehouse"), ("WH/01/18", "IT", "Stores Warehouse"),
    ("WH/01/19", "LABORATORY", "Stores Warehouse"), ("WH/01/20", "MINING", "Process / Yard"),
    ("WH/01/21", "MINING", "Process / Yard"), ("WH/01/22", "MINING", "Process / Yard"),
    ("WH/01/23", "MINING", "Process / Yard"), ("WH/01/24", "UTILITY", "Stores Warehouse"),
    ("WH/01/25", "LOGISTICS", "Stores Warehouse"), ("WH/01/26", "ADMIN", "Stores Warehouse"),
    ("WH/01/27", "PROJECT", "Stores Warehouse"), ("WH/01/28", "PROJECT", "Stores Warehouse"),
    ("WH/01/29", "PROJECT", "Stores Warehouse"), ("WH/01/30", "SECURITY", "Stores Warehouse"),
    ("WH/01/31", "EXPLOSIVE", "Stores Warehouse"), ("WH/01/32", "EXPLOSIVE", "Process / Yard"),
    ("WH/01/33", "EXPLOSIVE", "Process / Yard"), ("WH/01/34", "EXPLOSIVE", "Process / Yard"),
    ("WH/01/35", "AFL", "Other"), ("WH/01/36", "GRANITECRUSHER", "Process / Yard"),
    ("WH/01/37", "GRANITECRUSHER", "Stores Warehouse"), ("WH/01/38", "ADMIN", "Stores Warehouse"),
    ("WH/01/40", "ADMIN", "Stores Warehouse"), ("WH/02/01", "PROJECT", "Stores Warehouse"),
    ("WH/02/02", "POWER PLANT", "Stores Warehouse"), ("WH/02/03", "BENEFICIATION", "Stores Warehouse"),
    ("WH/03/01", "MURO MINE", "Stores Warehouse"), ("WH/03/02", "MURO MINE", "Process / Yard"),
    ("WH/04/01", "MONOZITE", "Stores Warehouse"), ("WH/DRI P", "POWER PLANT", "Process / Yard"),
    ("K1/", "DRI", "Process / Yard"), ("K2/", "DRI", "Process / Yard"), ("K3/", "DRI", "Process / Yard"),
    ("K4/", "DRI", "Process / Yard"), ("DRC/", "DRI", "Process / Yard"), ("DBD/", "DRI", "Process / Yard"),
    ("DDS/", "DRI", "Process / Yard"), ("DSB/", "DRI", "Process / Yard"), ("DS/", "DRI", "Process / Yard"),
    ("FG/DRI", "DRI", "Process / Yard"), ("KEL/", "DRI", "Process / Yard"),
    ("HOP/", "MINING", "Process / Yard"), ("SOS/", "MINING", "Process / Yard"), ("OVERBURDEN", "MINING", "Process / Yard"),
    ("BLND/", "MINING", "Process / Yard"), ("BEN/", "MINING", "Process / Yard"),
    ("BCS/", "BENEFICIATION", "Process / Yard"), ("BST/", "BENEFICIATION", "Process / Yard"),
    ("TS/", "BENEFICIATION", "Process / Yard"), ("ST/", "BENEFICIATION", "Process / Yard"),
    ("BS/", "PELLET", "Process / Yard"), ("BDS/", "PELLET", "Process / Yard"), ("PBS/", "PELLET", "Process / Yard"),
    ("PCF/", "PELLET", "Process / Yard"), ("PCS/", "PELLET", "Process / Yard"), ("PDS/", "PELLET", "Process / Yard"),
    ("PFY/", "PELLET", "Process / Yard"), ("PSY/", "PELLET", "Process / Yard"),
    ("ACT/", "LOGISTICS", "Tyre Pool"), ("SCRP/", "LOGISTICS", "Tyre Pool"), ("TR-INTRAN", "LOGISTICS", "In Transit"),
    ("GSY/", "GRANITECRUSHER", "Process / Yard"),
    ("IN-TRANS", "IN TRANSIT", "In Transit"), ("MIN-TRAN", "MINING", "In Transit"),
    ("MUMIN-TRAN", "MURO MINE", "In Transit"), ("SOKOTOTRAN", "IN TRANSIT", "In Transit"),
    ("FG/01/01", "FINISHED GOODS", "Process / Yard"), ("SRIL/", "SALES", "Other"), ("ABJ/SL", "SALES", "Other"),
    ("WRITEOFF", "WRITE-OFF", "Other"), ("EXPIRED", "WRITE-OFF", "Other"),
]


def map_location(code: str):
    for pfx, dept, grp in LOCATION_RULES:
        if code.startswith(pfx):
            return dept, grp
    return "OTHER", "Other"


# ----------------------------------------------------------------------------- BRONZE
BRONZE_SOURCES = {
    "items": (Q_ITEMS, 2), "locations": (Q_LOCATIONS, 1), "purchase_receipts": (Q_RECEIPTS, 2),
    "issues_monthly": (Q_ISSUES, 2), "stock_item": (Q_STOCK, 2), "stock_item_monthly": (Q_STOCK_ITEM_MONTHLY, 2),
    "stock_open_entries": (Q_OPEN_ENTRIES, 2), "transfer_links": (Q_TRANSFER_LINKS, 2), "inbound_origin": (Q_INBOUND_ORIGIN, 2),
}


def load_bronze(name, sql, files):
    df = read_nav(sql).withColumn("_run_id", F.lit(RUN_ID)).withColumn("_ingested_at", F.current_timestamp())
    return save(df, f"{BRONZE}.{name}", files)


# ----------------------------------------------------------------------------- dimensions
def dim_items() -> DataFrame:
    return (tbl(f"{BRONZE}.items")
            .withColumn("item_category_code", F.coalesce(F.nullif(F.trim("item_category_code"), F.lit("")), F.lit("NA")))
            .withColumn("item_category", F.when(F.col("item_category_desc") != "",
                                                F.concat_ws(" - ", "item_category_code", "item_category_desc"))
                        .otherwise(F.when(F.col("item_category_code") == "NA", "Uncategorised")
                                   .otherwise(F.col("item_category_code"))))
            .withColumn("item_label", F.concat_ws(" | ", "item_no", "item_name"))
            .select("item_no", "item_name", "item_label", "uom", "item_category_code", "item_category",
                    "inventory_posting_group", "item_blocked"))


def dim_locations() -> DataFrame:
    rows = [(r["location_code"], r["location_name"] or r["location_code"], *map_location(r["location_code"]))
            for r in tbl(f"{BRONZE}.locations").collect()]
    return spark.createDataFrame(rows, "location_code string, location_name string, "
                                       "warehouse_department string, location_group string")


def norm_dept(c):
    return F.coalesce(F.nullif(F.upper(F.trim(c)), F.lit("")), F.lit("UNASSIGNED"))


# ----------------------------------------------------------------------------- GOLD 1: price history
def build_price_history() -> DataFrame:
    r = (tbl(f"{BRONZE}.purchase_receipts").drop("_run_id", "_ingested_at")
         .join(dim_items(), "item_no", "left").join(dim_locations(), "location_code", "left")
         .withColumn("department", norm_dept("department_code"))
         .withColumn("vendor_label", F.concat_ws(" | ", "vendor_no", "vendor_name"))
         .withColumn("supply_channel", F.when(F.col("po_no").startswith("LPO"), "Local")
                     .when(F.coalesce(F.col("po_no"), F.lit("")) == "", "No PO").otherwise("Import"))
         .withColumn("is_correction", F.col("is_correction") == 1)
         .withColumn("is_reversed", F.col("is_reversed") == 1)
         .withColumn("is_return", (F.col("quantity") < 0) & ~F.col("is_correction"))
         # unit price = ILE Cost Amount (Actual) / Invoiced Qty  (actual cost incl. freight & other item charges)
         .withColumn("unit_price", F.when(F.col("invoiced_qty") != 0, sdiv(F.col("cost_amount_actual"), F.col("invoiced_qty"))))
         .withColumn("invoice_unit_price", F.when(F.col("invoiced_qty") != 0,
                                                  sdiv(F.col("invoice_cost_actual"), F.col("invoiced_qty"))))
         .withColumn("charge_pct_of_price", F.when(F.col("invoice_cost_actual") > 0,
                                                   sdiv(100 * F.col("charge_cost"), F.col("invoice_cost_actual")))))
    # freight / item charges are posted weeks after the invoice: if this vendor's receipts of the item normally carry
    # charges (> 2% of invoice value) and a receipt of the last 120 days has none yet, its cost is not complete.
    wv = Window.partitionBy("item_no", "vendor_no")
    r = (r.withColumn("_vendor_charge_ratio", sdiv(F.sum("charge_cost").over(wv), F.sum("invoice_cost_actual").over(wv)))
          .withColumn("receipt_status",
                      F.when(F.col("is_correction"), "Undo entry")
                       .when(F.col("is_reversed"), "Reversed (undo receipt)")
                       .when(F.col("is_return"), "Purchase return")
                       .when(F.col("invoiced_qty") <= 0, "Not yet invoiced")
                       .when((F.col("_vendor_charge_ratio") > 0.02) & (F.col("charge_cost") == 0)
                             & (F.col("posting_date") > F.date_sub(today(), 120)), "Charges pending")
                       .otherwise("Received"))
          .drop("_vendor_charge_ratio")
         .withColumn("po_unit_price_base", F.when(F.col("purch_qty_per_uom") > 0,
                                                  sdiv(F.col("po_unit_cost"), F.col("purch_qty_per_uom"))))
         .withColumn("flag_placeholder_price", (F.col("receipt_status") == "Received") & (F.coalesce(F.col("unit_price"), F.lit(0)) <= 1))
         .withColumn("flag_not_fully_invoiced", F.col("invoiced_qty") < F.col("quantity"))
         .withColumn("price_valid", (F.col("receipt_status") == "Received") & (F.col("unit_price") > 1))
         .withColumn("year", F.year("posting_date"))
         .withColumn("year_month", F.date_format("posting_date", "yyyy-MM")))

    v = r.filter("price_valid")
    o = ["posting_date", "entry_no"]
    w_item = Window.partitionBy("item_no").orderBy(*o)
    w_item_all = w_item.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    w_iv = Window.partitionBy("item_no", "vendor_no").orderBy(*o)
    v = (v.withColumn("prev_unit_price_item", F.lag("unit_price").over(w_item))
          .withColumn("prev_vendor_item", F.lag("vendor_name").over(w_item))
          .withColumn("prev_date_item", F.lag("posting_date").over(w_item))
          .withColumn("prev_unit_price_vendor", F.lag("unit_price").over(w_iv))
          .withColumn("prev_date_vendor", F.lag("posting_date").over(w_iv))
          .withColumn("first_unit_price_item", F.first("unit_price").over(w_item_all))
          .withColumn("latest_unit_price_item", F.last("unit_price").over(w_item_all))
          .withColumn("purchase_seq_item", F.row_number().over(w_item))
          .withColumn("purchase_seq_vendor", F.row_number().over(w_iv)))
    pct = lambda a, b: F.when(F.col(b) > 0, sdiv(100 * (F.col(a) - F.col(b)), F.col(b)))  # noqa: E731
    v = (v.withColumn("price_change_vs_prev_pct", pct("unit_price", "prev_unit_price_item"))
          .withColumn("price_change_vs_vendor_prev_pct", pct("unit_price", "prev_unit_price_vendor"))
          .withColumn("price_index_vs_first", F.when(F.col("first_unit_price_item") > 0,
                                                     sdiv(100 * F.col("unit_price"), F.col("first_unit_price_item"))))
          .withColumn("days_since_vendor_prev", F.datediff("posting_date", "prev_date_vendor"))
          .withColumn("price_movement", F.when(F.col("prev_unit_price_vendor").isNull(), "First purchase from vendor")
                      .when(F.col("price_change_vs_vendor_prev_pct") > 5, "Increase (>5%)")
                      .when(F.col("price_change_vs_vendor_prev_pct") < -5, "Decrease (>5%)")
                      .otherwise("Same (±5%)")))
    extra = [c for c in v.columns if c not in r.columns]
    rest = r.filter("NOT price_valid")
    for c in extra:
        rest = rest.withColumn(c, F.lit(None).cast(dict(v.dtypes)[c]))
    out = v.unionByName(rest.select(v.columns))
    return out.withColumn("_refreshed_at", F.current_timestamp())


# ----------------------------------------------------------------------------- GOLD 2: vendor x item summary
def build_vendor_summary() -> DataFrame:
    h = tbl(f"{GOLD}.purchase_price_history").filter("price_valid")
    key = F.struct("posting_date", "entry_no")
    asof = today()
    last12 = F.col("posting_date") > F.add_months(asof, -12)
    prev12 = (F.col("posting_date") > F.add_months(asof, -24)) & ~last12
    s = (h.groupBy("item_no", "vendor_no")
          .agg(F.first("item_name").alias("item_name"), F.first("item_label").alias("item_label"),
               F.first("uom").alias("uom"), F.first("item_category").alias("item_category"),
               F.max("vendor_name").alias("vendor_name"), F.max("vendor_label").alias("vendor_label"),
               F.min("posting_date").alias("first_purchase_date"), F.max("posting_date").alias("last_purchase_date"),
               F.count("*").alias("receipts"), F.countDistinct("po_no").alias("po_count"),
               F.sum("invoiced_qty").alias("total_qty"), F.sum("cost_amount_actual").alias("total_value"),
               F.sum("invoice_cost_actual").alias("total_invoice_value"),
               F.min("unit_price").alias("min_unit_price"), F.max("unit_price").alias("max_unit_price"),
               F.min_by("unit_price", key).alias("first_unit_price"), F.max_by("unit_price", key).alias("last_unit_price"),
               F.max_by("invoice_unit_price", key).alias("last_invoice_unit_price"),
               F.max_by("supply_channel", key).alias("last_supply_channel"), F.max_by("po_no", key).alias("last_po_no"),
               F.max_by("department", key).alias("last_department"),
               F.sum(F.when(last12, F.col("cost_amount_actual"))).alias("value_last_12m"),
               F.sum(F.when(last12, F.col("invoiced_qty"))).alias("qty_last_12m"),
               F.sum(F.when(prev12, F.col("cost_amount_actual"))).alias("value_prev_12m"),
               F.sum(F.when(prev12, F.col("invoiced_qty"))).alias("qty_prev_12m"))
          .withColumn("wavg_unit_price", sdiv(F.col("total_value"), F.col("total_qty")))
          .withColumn("wavg_price_last_12m", sdiv(F.col("value_last_12m"), F.col("qty_last_12m")))
          .withColumn("wavg_price_prev_12m", sdiv(F.col("value_prev_12m"), F.col("qty_prev_12m")))
          .withColumn("price_yoy_pct", sdiv(100 * (F.col("wavg_price_last_12m") - F.col("wavg_price_prev_12m")), F.col("wavg_price_prev_12m")))
          .withColumn("price_change_pct", sdiv(100 * (F.col("last_unit_price") - F.col("first_unit_price")), F.col("first_unit_price")))
          .withColumn("price_change_abs", F.col("last_unit_price") - F.col("first_unit_price"))
          .withColumn("years_span", F.datediff("last_purchase_date", "first_purchase_date") / 365.25)
          .withColumn("cagr_pct", F.when((F.col("years_span") >= 1) & (F.col("first_unit_price") > 0),
                                         100 * (F.pow(sdiv(F.col("last_unit_price"), F.col("first_unit_price")),
                                                      sdiv(1, F.col("years_span"))) - 1)))
          .withColumn("price_spread_pct", sdiv(100 * (F.col("max_unit_price") - F.col("min_unit_price")), F.col("min_unit_price")))
          .withColumn("price_trend", F.when(F.col("receipts") == 1, "Single purchase")
                      .when(F.col("price_change_pct") >= 10, "Increased (≥10%)")
                      .when(F.col("price_change_pct") <= -10, "Decreased (≥10%)")
                      .otherwise("Stable (±10%)")))
    # --- current price = weighted avg of the vendor's purchases in the 30 days up to its last purchase
    #     (one truck's freight varies a lot, so a single receipt is too noisy)
    cur = (h.join(s.select("item_no", "vendor_no", "last_purchase_date"), ["item_no", "vendor_no"])
            .filter(F.col("posting_date") > F.date_sub("last_purchase_date", 30))
            .groupBy("item_no", "vendor_no")
            .agg((sdiv(F.sum("cost_amount_actual"), F.sum("invoiced_qty"))).alias("current_price")))
    s = s.join(cur, ["item_no", "vendor_no"], "left")
    # --- benchmark = cheapest current price among vendors whose last purchase is within +-45 days of this one
    #     (diesel jumped 60% in Apr-2026: a wider window compares March prices with June prices)
    recent = F.col("last_purchase_date") > F.add_months(asof, -24)
    o = s.select("item_no", F.col("vendor_no").alias("o_vendor"), F.col("last_purchase_date").alias("o_date"),
                 F.col("current_price").alias("o_price"))
    peers = (s.select("item_no", "vendor_no", "last_purchase_date").join(o, "item_no")
              .filter(F.abs(F.datediff("o_date", "last_purchase_date")) <= 45)
              .groupBy("item_no", "vendor_no")
              .agg(F.min("o_price").alias("best_recent_price_item"),
                   F.min_by("o_vendor", "o_price").alias("_best_vendor_no"),
                   F.count("*").alias("vendors_compared")))
    names = s.select("item_no", F.col("vendor_no").alias("_best_vendor_no"), F.col("vendor_name").alias("cheapest_vendor"))
    # --- extra paid (last 12 months) = for every month: qty from this vendor x (its month price - cheapest vendor's
    #     price for the item in the SAME month); only months where 2+ vendors supplied and the gap is < 5x
    vm = (h.filter(last12).groupBy("item_no", "vendor_no", F.trunc("posting_date", "MM").alias("m"))
           .agg(F.sum("invoiced_qty").alias("q"), (sdiv(F.sum("cost_amount_actual"), F.sum("invoiced_qty"))).alias("p")))
    wm = Window.partitionBy("item_no", "m")
    extra = (vm.withColumn("pmin", F.min("p").over(wm)).withColumn("nv", F.count("*").over(wm))
               .filter((F.col("nv") > 1) & (F.col("p") > F.col("pmin")) & (F.col("p") <= 6 * F.col("pmin")))
               .groupBy("item_no", "vendor_no")
               .agg(F.sum(F.col("q") * (F.col("p") - F.col("pmin"))).alias("extra_cost_vs_best_12m")))
    w_item = Window.partitionBy("item_no")
    s = (s.withColumn("vendors_for_item", F.count("*").over(w_item))
          .join(peers, ["item_no", "vendor_no"], "left")
          .join(names, ["item_no", "_best_vendor_no"], "left").drop("_best_vendor_no")
          .join(extra, ["item_no", "vendor_no"], "left")
          .withColumn("best_recent_price_item", F.when(recent & (F.col("vendors_compared") > 1),
                                                       F.col("best_recent_price_item")))
          .withColumn("cheapest_vendor", F.when(F.col("best_recent_price_item").isNotNull(), F.col("cheapest_vendor")))
          .withColumn("gap_vs_best_price_pct", F.when(F.col("best_recent_price_item") > 0,
                      sdiv(100 * (F.col("current_price") - F.col("best_recent_price_item")), F.col("best_recent_price_item"))))
          # > 5x the cheapest is almost always a UoM / pack-size entry mistake (e.g. 500 g posted as 500 kg)
          .withColumn("price_check", F.when(F.col("gap_vs_best_price_pct") > 500, "Check UoM / price")
                      .when(F.col("gap_vs_best_price_pct").isNotNull(), "OK"))
          .withColumn("vendor_price_rank", F.when(F.col("best_recent_price_item").isNotNull(), F.dense_rank().over(
              Window.partitionBy("item_no", F.col("best_recent_price_item").isNotNull()).orderBy("current_price"))))
          .withColumn("is_cheapest_recent_vendor", F.col("gap_vs_best_price_pct") <= 0.0001))
    return s.withColumn("_refreshed_at", F.current_timestamp())


# ----------------------------------------------------------------------------- GOLD 3: monthly consumption
def build_consumption_monthly() -> DataFrame:
    b = tbl(f"{BRONZE}.issues_monthly").withColumn("department", norm_dept("department_code"))

    def q(t, c="qty_out"):
        return F.sum(F.when(F.col("movement_type") == t, F.col(c)).otherwise(0))

    cons = F.col("movement_type").isin("Store Issue", "Issue Return", "Production Consumption")
    m = (b.groupBy("item_no", "department", "month_start")
          .agg(F.sum(F.when(cons, F.col("qty_out")).otherwise(0)).alias("consumed_qty"),
               F.sum(F.when(cons, F.col("value_out")).otherwise(0)).alias("consumed_value"),
               q("Store Issue").alias("store_issue_qty"), (-q("Issue Return")).alias("issue_return_qty"),
               q("Production Consumption").alias("production_consumption_qty"),
               q("Write-off").alias("writeoff_qty"), q("Write-off", "value_out").alias("writeoff_value"),
               q("Stock Adjustment").alias("adjustment_out_qty"),
               F.sum(F.when(F.col("movement_type") == "Store Issue", F.col("docs")).otherwise(0)).alias("issue_docs")))
    m = m.withColumn("month_idx", F.year("month_start") * 12 + F.month("month_start"))
    w = lambda n: Window.partitionBy("item_no", "department").orderBy("month_idx").rangeBetween(-(n - 1), 0)  # noqa: E731
    m = (m.withColumn("rolling_3m_avg_qty", F.sum("consumed_qty").over(w(3)) / 3)
          .withColumn("rolling_6m_avg_qty", F.sum("consumed_qty").over(w(6)) / 6)
          .withColumn("rolling_12m_avg_qty", F.sum("consumed_qty").over(w(12)) / 12)
          .withColumn("rolling_6m_avg_value", F.sum("consumed_value").over(w(6)) / 6)
          .withColumn("prev_month_qty", F.coalesce(F.sum("consumed_qty").over(
              Window.partitionBy("item_no", "department").orderBy("month_idx").rangeBetween(-1, -1)), F.lit(0.0)))
          .withColumn("prior_6m_avg_qty", F.coalesce(F.sum("consumed_qty").over(
              Window.partitionBy("item_no", "department").orderBy("month_idx").rangeBetween(-6, -1)), F.lit(0.0)) / 6)
          .withColumn("vs_prior_6m_avg_pct", F.when(F.col("prior_6m_avg_qty") > 0,
                      sdiv(100 * (F.col("consumed_qty") - F.col("prior_6m_avg_qty")), F.col("prior_6m_avg_qty"))))
          .withColumn("consumption_flag", F.when(F.col("prior_6m_avg_qty") <= 0, "New / restarted")
                      .when(F.col("consumed_qty") > 2 * F.col("prior_6m_avg_qty"), "Spike (>2x 6m avg)")
                      .when(F.col("consumed_qty") < 0.5 * F.col("prior_6m_avg_qty"), "Drop (<0.5x 6m avg)")
                      .otherwise("Normal"))
          .withColumn("consumed_unit_cost", F.when(F.col("consumed_qty") > 0, sdiv(F.col("consumed_value"), F.col("consumed_qty"))))
          .withColumn("year", F.year("month_start")).withColumn("year_month", F.date_format("month_start", "yyyy-MM")))
    return (m.join(dim_items(), "item_no", "left").drop("month_idx")
             .withColumn("_refreshed_at", F.current_timestamp()))


# ----------------------------------------------------------------------------- GOLD 4: stock report
def item_department() -> DataFrame:
    """Department of an item's stock (stock itself is item-wise, all locations): the department that consumed most of
    it in the last 12 months; if none, the department of its last purchase receipt; else UNASSIGNED."""
    cur = F.trunc(today(), "MM")
    c = (tbl(f"{GOLD}.dept_item_consumption_monthly")
         .filter((F.col("month_start") >= F.add_months(cur, -12)) & (F.col("department") != "UNASSIGNED"))
         .groupBy("item_no", "department").agg(F.sum("consumed_qty").alias("_q")).filter("_q > 0")
         .groupBy("item_no").agg(F.max_by("department", "_q").alias("_d1")))
    p = (tbl(f"{GOLD}.purchase_price_history").filter(F.col("department") != "UNASSIGNED")
         .groupBy("item_no").agg(F.max_by("department", "posting_date").alias("_d2")))
    return (c.join(p, "item_no", "full")
             .select("item_no", F.coalesce("_d1", "_d2", F.lit("UNASSIGNED")).alias("department"),
                     F.when(F.col("_d1").isNotNull(), "Main consumer (12m)").otherwise("Last purchase").alias("department_basis")))


def build_stock_position() -> DataFrame:
    """1 row per ITEM: stock = SUM(Quantity) of all its item ledger entries (all entry types, all locations),
    split by entry type so the stock can be traced; value = SUM of all its value entries."""
    s = (tbl(f"{BRONZE}.stock_item").drop("_run_id", "_ingested_at")
         .join(dim_items(), "item_no", "left").join(item_department(), "item_no", "left")
         .withColumn("department", F.coalesce("department", F.lit("UNASSIGNED")))
         .withColumn("department_basis", F.coalesce("department_basis", F.lit("No consumption / purchase"))))
    # item-level consumption (all departments), last 6 complete months
    cur = F.trunc(today(), "MM")
    c6 = (tbl(f"{GOLD}.dept_item_consumption_monthly")
          .filter((F.col("month_start") >= F.add_months(cur, -6)) & (F.col("month_start") < cur))
          .groupBy("item_no").agg((F.sum("consumed_qty") / 6).alias("item_avg_monthly_consumption_6m")))
    s = (s.join(c6, "item_no", "left")
          .withColumn("avg_unit_cost", F.when(F.col("stock_qty") > 0, sdiv(F.col("stock_value"), F.col("stock_qty"))))
          .withColumn("days_since_last_issue", F.datediff(today(), "last_issue_date"))
          .withColumn("days_since_last_outward", F.datediff(today(), "last_outward_date"))
          .withColumn("days_since_last_inward", F.datediff(today(), "last_inward_date"))
          .withColumn("stock_age_days", F.datediff(today(), "oldest_open_receipt_date"))
          .withColumn("idle_days", F.coalesce("days_since_last_outward", "days_since_last_inward"))
          .withColumn("movement_status",
                      F.when(F.col("stock_qty") <= 0, "Zero / negative")
                       .when(F.col("idle_days") > 730, "Dead (>2y no movement)")
                       .when(F.col("idle_days") > 365, "Non-moving (1-2y)")
                       .when(F.col("idle_days") > 180, "Slow-moving (6-12m)")
                       .otherwise("Active (≤6m)"))
          .withColumn("months_of_cover_item", F.when(F.col("item_avg_monthly_consumption_6m") > 0,
                      sdiv(F.greatest(F.col("stock_qty"), F.lit(0.0)), F.col("item_avg_monthly_consumption_6m"))))
          .withColumn("cover_status",
                      F.when(F.coalesce("item_avg_monthly_consumption_6m", F.lit(0.0)) <= 0, "No consumption (6m)")
                       .when(F.col("stock_qty") <= 0, "Stock-out")
                       .when(F.col("months_of_cover_item") < 1, "< 1 month (reorder)")
                       .when(F.col("months_of_cover_item") < 3, "1-3 months")
                       .when(F.col("months_of_cover_item") <= 6, "3-6 months")
                       .otherwise("> 6 months (overstock)")))
    return s.withColumn("_refreshed_at", F.current_timestamp())


ENTRY_TYPE_NAME = {0: "Purchase", 1: "Sale", 2: "Positive adjustment", 3: "Negative adjustment", 4: "Transfer",
                   5: "Consumption", 6: "Output"}


def _entry_type_label(c):
    e = None
    for k, v in ENTRY_TYPE_NAME.items():
        e = F.when(F.col(c) == k, v) if e is None else e.when(F.col(c) == k, v)
    return e.otherwise("Other")


def build_stock_open_lots() -> DataFrame:
    """Stock lot by lot = open item ledger entries (Remaining Quantity <> 0); their sum per item = stock qty.
    Value = remaining qty x the entry's own cost (its value entries: Cost Amount (Actual) + (Expected) / qty).
    Transfers are followed back (Item Application Entry 'Transferred-from') to the ORIGINAL inbound entry ->
    origin type, vendor, PO and purchase price (Cost Amount (Actual) / invoiced qty, the same rule as the price pages)."""
    o = tbl(f"{BRONZE}.stock_open_entries").drop("_run_id", "_ingested_at")
    links = tbl(f"{BRONZE}.transfer_links").select(F.col("entry_no").alias("_cur"), "from_entry_no")
    # follow transfer -> transferred-from entry until there is no link any more (max 15 hops).
    # Done in plain Python on the driver: ~170k links are just integer pairs (a few MB), so no Spark
    # cache / checkpoint / repeated jobs are needed (those can exhaust executor or driver memory on k8s).
    link_map = {int(r[0]): int(r[1]) for r in links.select("_cur", "from_entry_no").collect()}
    pairs, max_hops = [], 0
    for r in o.select("entry_no").collect():
        cur, hops = int(r[0]), 0
        while hops < 15 and cur in link_map:
            cur, hops = link_map[cur], hops + 1
        pairs.append((int(r[0]), cur))
        max_hops = max(max_hops, hops)
    t = spark.createDataFrame(pairs, "entry_no int, _cur int")
    print(f"  [lots] {len(pairs):,} open entries traced, longest transfer chain {max_hops} hop(s)", flush=True)
    org = tbl(f"{BRONZE}.inbound_origin").select(
        F.col("entry_no").alias("_cur"), F.col("entry_type").alias("_ot"), F.col("posting_date").alias("origin_date"),
        F.col("document_no").alias("origin_document_no"), "vendor_no", "vendor_name")
    ph = tbl(f"{GOLD}.purchase_price_history").select(
        F.col("entry_no").alias("_cur"), "po_no", F.col("unit_price").alias("purchase_unit_price"),
        F.col("receipt_status").alias("purchase_receipt_status"))
    asof = today()
    lots = (o.join(t, "entry_no").join(org, "_cur", "left").join(ph, "_cur", "left")
              .withColumnRenamed("_cur", "origin_entry_no")
              .withColumn("entry_type_name", _entry_type_label("entry_type"))
              .withColumn("origin_type", F.when(F.col("_ot").isNull(), "Unknown (link missing)").otherwise(_entry_type_label("_ot")))
              .withColumn("vendor_name", F.when(F.col("vendor_name") != "", F.trim("vendor_name"))
                          .otherwise(F.concat(F.lit("(no vendor - "), F.lower("origin_type"), F.lit(")"))))
              .withColumn("unit_cost", F.when(F.col("quantity") != 0,
                          sdiv(F.col("cost_amount_actual") + F.col("cost_amount_expected"), F.col("quantity"))))
              .withColumn("remaining_value", F.col("remaining_qty") * F.coalesce("unit_cost", F.lit(0.0)))
              .withColumn("lot_age_days", F.datediff(asof, F.coalesce("origin_date", "posting_date")))
              .withColumn("lot_age_bucket", F.when(F.col("lot_age_days") <= 90, "1. 0-90 days")
                          .when(F.col("lot_age_days") <= 180, "2. 91-180 days").when(F.col("lot_age_days") <= 365, "3. 6-12 months")
                          .when(F.col("lot_age_days") <= 730, "4. 1-2 years").otherwise("5. > 2 years"))
              .drop("_ot")
              .join(dim_items(), "item_no", "left").join(item_department(), "item_no", "left")
              .withColumn("department", F.coalesce("department", F.lit("UNASSIGNED"))))
    return lots.withColumn("_refreshed_at", F.current_timestamp())


# ----------------------------------------------------------------------------- GOLD 5: consumption pattern
def build_consumption_pattern() -> DataFrame:
    m = tbl(f"{GOLD}.dept_item_consumption_monthly")
    cur = F.trunc(today(), "MM")
    in_m = lambda a, b: (F.col("month_start") >= F.add_months(cur, -a)) & (F.col("month_start") < F.add_months(cur, -b))  # noqa: E731
    l12, l6, l3, p12 = in_m(12, 0), in_m(6, 0), in_m(3, 0), in_m(24, 12)
    z = F.lit(0.0)
    p = (m.groupBy("item_no", "department")
          .agg(F.sum(F.when(l12, F.col("consumed_qty")).otherwise(z)).alias("qty_12m"),
               F.sum(F.when(l12, F.col("consumed_value")).otherwise(z)).alias("value_12m"),
               F.sum(F.when(l12, F.col("consumed_qty") ** 2).otherwise(z)).alias("_sumsq_12m"),
               F.sum(F.when(l12 & (F.col("consumed_qty") > 0), 1).otherwise(0)).alias("months_active_12m"),
               F.sum(F.when(l6, F.col("consumed_qty")).otherwise(z)).alias("qty_6m"),
               F.sum(F.when(l3, F.col("consumed_qty")).otherwise(z)).alias("qty_3m"),
               F.sum(F.when(p12, F.col("consumed_qty")).otherwise(z)).alias("qty_prev_12m"),
               F.sum(F.when(p12, F.col("consumed_value")).otherwise(z)).alias("value_prev_12m"),
               F.sum(F.when(F.col("month_start") == cur, F.col("consumed_qty")).otherwise(z)).alias("qty_mtd"),
               F.sum("consumed_qty").alias("qty_all_time"), F.sum("consumed_value").alias("value_all_time"),
               F.min(F.when(F.col("consumed_qty") > 0, F.col("month_start"))).alias("first_issue_month"),
               F.max(F.when(F.col("consumed_qty") > 0, F.col("month_start"))).alias("last_issue_month"),
               F.sum(F.when(l12, F.col("writeoff_value")).otherwise(z)).alias("writeoff_value_12m"))
          .withColumn("avg_monthly_qty_12m", F.col("qty_12m") / 12)
          .withColumn("avg_monthly_qty_6m", F.col("qty_6m") / 6)
          .withColumn("avg_monthly_qty_3m", F.col("qty_3m") / 3)
          .withColumn("avg_monthly_value_12m", F.col("value_12m") / 12)
          .withColumn("std_monthly_qty_12m", F.sqrt(F.greatest(F.col("_sumsq_12m") / 12 - F.col("avg_monthly_qty_12m") ** 2, z)))
          .withColumn("cv_12m", F.when(F.col("avg_monthly_qty_12m") > 0,
                                       sdiv(F.col("std_monthly_qty_12m"), F.col("avg_monthly_qty_12m"))))
          .withColumn("consumption_pattern",
                      F.when((F.col("months_active_12m") >= 10) & (F.col("cv_12m") < 0.5), "Regular - steady")
                       .when(F.col("months_active_12m") >= 10, "Regular - fluctuating")
                       .when(F.col("months_active_12m") >= 6, "Frequent")
                       .when(F.col("months_active_12m") >= 3, "Intermittent")
                       .when(F.col("months_active_12m") >= 1, "Rare (1-2 months)")
                       .otherwise("No issue in last 12m"))
          .withColumn("trend_3m_vs_12m_pct", F.when(F.col("avg_monthly_qty_12m") > 0,
                      sdiv(100 * (F.col("avg_monthly_qty_3m") - F.col("avg_monthly_qty_12m")), F.col("avg_monthly_qty_12m"))))
          .withColumn("consumption_trend", F.when(F.col("months_active_12m") < 3, "n/a (too few months)")
                      .when(F.col("trend_3m_vs_12m_pct") > 25, "Rising")
                      .when(F.col("trend_3m_vs_12m_pct") < -25, "Falling").otherwise("Stable"))
          .withColumn("qty_yoy_pct", F.when(F.col("qty_prev_12m") > 0,
                      sdiv(100 * (F.col("qty_12m") - F.col("qty_prev_12m")), F.col("qty_prev_12m"))))
          .drop("_sumsq_12m"))
    # ABC by 12m consumption value inside each department
    w = Window.partitionBy("department").orderBy(F.desc("value_12m"), "item_no")
    p = (p.withColumn("_cum", F.sum("value_12m").over(w.rowsBetween(Window.unboundedPreceding, 0)))
          .withColumn("_tot", F.sum("value_12m").over(Window.partitionBy("department")))
          .withColumn("abc_class", F.when(F.col("value_12m") <= 0, "-")
                      .when(sdiv(F.col("_cum"), F.col("_tot")) <= 0.8, "A").when(sdiv(F.col("_cum"), F.col("_tot")) <= 0.95, "B")
                      .otherwise("C"))
          .withColumn("share_of_dept_value_12m_pct", F.when(F.col("_tot") > 0, sdiv(100 * F.col("value_12m"), F.col("_tot"))))
          .drop("_cum", "_tot"))
    # stock is item-wise (item ledger, all locations) -> cover = item stock / item's 6m avg use in ALL departments
    st = tbl(f"{GOLD}.item_stock_position").select(
        "item_no", F.col("stock_qty").alias("item_stock_qty"), F.col("stock_value").alias("item_stock_value"),
        "item_avg_monthly_consumption_6m", F.col("months_of_cover_item").alias("months_of_cover"), "cover_status")
    # latest purchase price of the item -> what last 12m consumption would cost at today's price
    # latest unit price (Cost Amount (Actual) / invoiced qty, receipts with charges still pending excluded) vs the
    # item's weighted average unit price of the last 12 months.
    h = tbl(f"{GOLD}.purchase_price_history").filter("price_valid")
    in12 = F.col("posting_date") > F.add_months(today(), -12)
    # latest price = weighted avg of the item's buys in the 30 days up to its last purchase (one truck is too noisy)
    h = h.withColumn("_last", F.max("posting_date").over(Window.partitionBy("item_no")))
    in30 = F.col("posting_date") > F.date_sub("_last", 30)
    lp = (h.groupBy("item_no")
           .agg((sdiv(F.sum(F.when(in30, F.col("cost_amount_actual"))), F.sum(F.when(in30, F.col("invoiced_qty")))))
                .alias("latest_purchase_price"),
                F.max("posting_date").alias("latest_purchase_date"),
                (sdiv(F.sum(F.when(in12, F.col("cost_amount_actual"))), F.sum(F.when(in12, F.col("invoiced_qty")))))
                .alias("wavg_purchase_price_12m")))
    p = (p.join(st, "item_no", "left").join(lp, "item_no", "left")
          .join(dim_items(), "item_no", "left")
          .withColumn("item_stock_qty", F.coalesce("item_stock_qty", z))
          .withColumn("cover_status", F.when(F.coalesce("item_avg_monthly_consumption_6m", z) <= 0, "No consumption (6m)")
                      .otherwise(F.coalesce("cover_status", F.lit("Stock-out"))))
          .withColumn("price_change_latest_vs_12m_pct", F.when(F.col("wavg_purchase_price_12m") > 0,
                      sdiv(100 * (F.col("latest_purchase_price") - F.col("wavg_purchase_price_12m")), F.col("wavg_purchase_price_12m"))))
          # extra (+) / saving (-) per year if the department keeps consuming at the latest purchase price
          .withColumn("price_impact_12m", F.col("qty_12m") * (F.col("latest_purchase_price") - F.col("wavg_purchase_price_12m")))
          .withColumn("as_of_date", today()))
    return p.withColumn("_refreshed_at", F.current_timestamp())


# ----------------------------------------------------------------------------- GOLD 6: monthly stock value
def build_stock_value_monthly() -> DataFrame:
    """Month-end stock value per department (item's stock department) x item category, from every value entry
    of the item (all locations): closing = running sum of the monthly value change."""
    di = dim_items().select("item_no", "item_category_code", "item_category")
    mv = (tbl(f"{BRONZE}.stock_item_monthly").join(di, "item_no", "left").join(item_department(), "item_no", "left")
          .withColumn("department", F.coalesce("department", F.lit("UNASSIGNED")))
          .withColumn("item_category", F.coalesce("item_category", F.lit("Uncategorised")))
          .groupBy("department", "item_category", "month_start")
          .agg(F.sum("value_change").alias("value_change"), F.sum("purchase_value").alias("purchase_value"),
               F.sum("issue_value").alias("issue_value")))
    cur = F.trunc(today(), "MM")
    grid = (mv.groupBy("department", "item_category").agg(F.min("month_start").alias("m0"))
              .withColumn("month_start", F.explode(F.sequence("m0", cur, F.expr("interval 1 month")))).drop("m0"))
    g = (grid.join(mv, ["department", "item_category", "month_start"], "left").fillna(0.0)
             .withColumn("closing_stock_value", F.sum("value_change").over(
                 Window.partitionBy("department", "item_category").orderBy("month_start")
                       .rowsBetween(Window.unboundedPreceding, 0)))
             .withColumn("year_month", F.date_format("month_start", "yyyy-MM")))
    g = g.filter((F.abs("closing_stock_value") > 1) | (F.abs("value_change") > 1))
    return g.withColumn("_refreshed_at", F.current_timestamp())


# ----------------------------------------------------------------------------- daily stock snapshot (append)
def save_stock_snapshot() -> int:
    """Append today's stock position to inventory_gold.stock_snapshot_daily (one partition per as-of date).
    Re-running the same day replaces that day only, so the job is safe to rerun."""
    snap = (tbl(f"{GOLD}.item_stock_position")
            .select(today().alias("snapshot_date"), "item_no", "item_label", "item_category", "uom", "department",
                    "stock_qty", "stock_value",
                    "avg_unit_cost", "movement_status", "idle_days", "cover_status", "months_of_cover_item",
                    "value_age_0_90d", "value_age_91_180d", "value_age_181_365d", "value_age_1_2y", "value_age_over_2y")
            .withColumn("_run_id", F.lit(RUN_ID)).withColumn("_refreshed_at", F.current_timestamp()))
    full = f"{GOLD}.{SNAPSHOT_TABLE}"
    if not WRITE_TO_DELTA:
        return snap.count()
    snap = snap.coalesce(1)
    if spark.catalog.tableExists(full) and "location_code" not in spark.read.table(full).columns:
        # replace only today's partition (dynamic partition overwrite), keep every other day
        (snap.writeTo(full)
             .option("snapshot-property.job", "inventory_price_stock_medallion")
             .option("snapshot-property.run_id", RUN_ID)
             .overwritePartitions())
    else:
        # first run (or the pre-30-Nov-2026 item x location layout): (re)create, partitioned per day
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {full.rsplit('.', 1)[0]}")
        (snap.writeTo(full).using("iceberg").partitionedBy(F.col("snapshot_date"))
             .tableProperty("format-version", "2")
             .tableProperty("write.parquet.compression-codec", "zstd")
             .option("snapshot-property.job", "inventory_price_stock_medallion")
             .option("snapshot-property.run_id", RUN_ID)
             .createOrReplace())
    return spark.read.table(full).filter(F.col("snapshot_date") == today()).count()


# ----------------------------------------------------------------------------- run context (watermark + as-of date)
RUN_INFO = f"{BRONZE}.run_info"


def capture_run_context():
    """Freeze the ERP snapshot for this run: highest Item Ledger / Value Entry numbers right now + Lagos run date.
    Saved to inventory_bronze.run_info so a later 'gold' / 'validate' rerun uses the same snapshot as bronze."""
    w = read_nav("SELECT (SELECT MAX([Entry No_]) FROM [dbo].[ANRML$Item Ledger Entry]) AS ile_max, "
                 "(SELECT MAX([Entry No_]) FROM [dbo].[ANRML$Value Entry]) AS ve_max").collect()[0]
    RUN.update(ile_max=int(w["ile_max"]), ve_max=int(w["ve_max"]))
    info = spark.createDataFrame([(RUN_ID, RUN["as_of"], RUN["ile_max"], RUN["ve_max"])],
                                 "run_id string, as_of string, ile_max long, ve_max long") \
        .withColumn("captured_at", F.current_timestamp())
    save(info, RUN_INFO, 1)
    return dict(RUN)


def load_run_context():
    r = tbl(RUN_INFO).collect()[0]
    RUN.update(as_of=r["as_of"], ile_max=int(r["ile_max"]), ve_max=int(r["ve_max"]))
    return dict(RUN)


# ----------------------------------------------------------------------------- GOLD 7/8: price change buckets
PRICE_BUCKETS = [  # (upper bound of % change, label) -- label starts with its sort order
    (-10, "1. Down >10%"), (-2, "2. Down 2-10%"), (2, "3. Same (±2%)"), (10, "4. Up 2-10%"),
    (25, "5. Up 10-25%"), (50, "6. Up 25-50%"), (100, "7. Up 50-100%"), (None, "8. Up >100%")]


def bucket(c):
    e = None
    for hi, lab in PRICE_BUCKETS:
        cond = (F.col(c) < hi) if hi is not None else F.lit(True)
        e = F.when(cond, lab) if e is None else e.when(cond, lab)
    return F.when(F.col(c).isNull(), None).otherwise(e)


def _price_base():
    """Repeat-bought items: bought (valid price) in the last 12 months AND in the 12 months before.
    Base price = item's weighted avg Cost Amount (Actual) / invoiced qty of the prior 12 months (all departments)."""
    asof = today()
    h = tbl(f"{GOLD}.purchase_price_history").filter("price_valid")
    last12 = F.col("posting_date") > F.add_months(asof, -12)
    prev12 = (F.col("posting_date") > F.add_months(asof, -24)) & ~last12
    item = (h.groupBy("item_no")
             .agg((sdiv(F.sum(F.when(prev12, F.col("cost_amount_actual"))), F.sum(F.when(prev12, F.col("invoiced_qty")))))
                  .alias("base_price"),
                  (sdiv(F.sum(F.when(last12, F.col("cost_amount_actual"))), F.sum(F.when(last12, F.col("invoiced_qty")))))
                  .alias("item_price_12m"),
                  F.countDistinct(F.when(last12 | prev12, F.col("year_month"))).alias("months_bought_24m"),
                  F.max("posting_date").alias("last_purchase_date"))
             .filter((F.col("base_price") > 0) & (F.col("item_price_12m") > 0))
             .withColumn("purchase_frequency",
                         F.when(F.col("months_bought_24m") >= 12, "1. Regular (12+ of 24 months)")
                          .when(F.col("months_bought_24m") >= 6, "2. Frequent (6-11 months)")
                          .when(F.col("months_bought_24m") >= 3, "3. Repeat (3-5 months)")
                          .otherwise("4. Occasional (2 months)"))
             .withColumn("item_price_change_pct", 100 * (sdiv(F.col("item_price_12m"), F.col("base_price")) - 1))
             .withColumn("item_price_bucket", bucket("item_price_change_pct")))
    # current price = item's buys in the 30 days up to its last purchase (same rule as everywhere else)
    cur = (h.join(item.select("item_no", "last_purchase_date"), "item_no")
            .filter(F.col("posting_date") > F.date_sub("last_purchase_date", 30))
            .groupBy("item_no").agg((sdiv(F.sum("cost_amount_actual"), F.sum("invoiced_qty"))).alias("current_price")))
    item = (item.join(cur, "item_no", "left")
                .withColumn("current_vs_base_pct", 100 * (sdiv(F.col("current_price"), F.col("base_price")) - 1)))
    return h, item, last12, prev12


def build_item_dept_price_change() -> DataFrame:
    """1 row per item x department (department on the receipt) for repeat-bought items: last-12m price vs the
    item's prior-12m average, bucketed. Aggregate % in Superset = SUM(value_12m) / SUM(value_12m_at_base) - 1."""
    h, item, last12, prev12 = _price_base()
    d = (h.filter(last12).join(item.select("item_no"), "item_no")
          .groupBy("item_no", "department")
          .agg(F.sum("invoiced_qty").alias("qty_12m"), F.sum("cost_amount_actual").alias("value_12m"),
               F.count("*").alias("receipts_12m"), F.countDistinct("vendor_no").alias("vendors_12m"),
               F.max("posting_date").alias("dept_last_purchase_date")))
    tv = (h.filter(last12).groupBy("item_no", "department", "vendor_name").agg(F.sum("cost_amount_actual").alias("v"))
           .groupBy("item_no", "department").agg(F.max_by("vendor_name", "v").alias("main_vendor_12m")))
    pv = (h.filter(prev12).groupBy("item_no", "department")
           .agg(F.sum("invoiced_qty").alias("qty_prev_12m"), F.sum("cost_amount_actual").alias("value_prev_12m")))
    out = (d.join(tv, ["item_no", "department"], "left").join(pv, ["item_no", "department"], "left")
            .join(item, "item_no").join(dim_items(), "item_no", "left")
            .withColumn("price_12m", sdiv(F.col("value_12m"), F.col("qty_12m")))
            .withColumn("value_12m_at_base", F.col("qty_12m") * F.col("base_price"))
            .withColumn("price_change_pct", 100 * (sdiv(F.col("price_12m"), F.col("base_price")) - 1))
            .withColumn("price_bucket", bucket("price_change_pct"))
            # > 6x or < 1/6 of last year's price: almost always a UoM / pack size / wrong item code, not a price move
            .withColumn("data_check", F.when((F.col("price_12m") > 6 * F.col("base_price"))
                                             | (F.col("price_12m") < F.col("base_price") / 6)
                                             | (F.col("item_price_12m") > 6 * F.col("base_price"))
                                             | (F.col("item_price_12m") < F.col("base_price") / 6), "Check UoM / price")
                        .otherwise("OK"))
            .withColumn("direction", F.when(F.col("price_change_pct") > 2, "Increased")
                        .when(F.col("price_change_pct") < -2, "Decreased").otherwise("Same"))
            # what the department paid more (+) / less (-) in 12 months than at last year's average price
            .withColumn("extra_cost_12m", F.col("value_12m") - F.col("value_12m_at_base"))
            .withColumn("dept_spend_12m", F.sum("value_12m").over(Window.partitionBy("department")))
            .withColumn("qty_change_pct", F.when(F.col("qty_prev_12m") > 0,
                                                 100 * (sdiv(F.col("qty_12m"), F.col("qty_prev_12m")) - 1))))
    return out.withColumn("_refreshed_at", F.current_timestamp())


def build_price_index_monthly() -> DataFrame:
    """item x department x month (last 24 months) for repeat-bought items, with the value at the item's prior-12m
    base price, so monthly price change % = SUM(value) / SUM(value_at_base) - 1 for any department / category."""
    h, item, last12, prev12 = _price_base()
    # period is set per receipt (same date cut as the bucket table), so a month split by the cut-off date
    # (e.g. Dec-2025 on a 2-Dec-2026 run) gives one row per period and the two tables always reconcile
    out = (h.filter(last12 | prev12).join(item.select("item_no", "base_price", "purchase_frequency"), "item_no")
            .withColumn("period", F.when(last12, "Last 12 months").otherwise("Prior 12 months (base)"))
            .groupBy("item_no", "department", F.trunc("posting_date", "MM").alias("month_start"), "period")
            .agg(F.sum("invoiced_qty").alias("qty"), F.sum("cost_amount_actual").alias("value"),
                 F.first("base_price").alias("base_price"), F.first("purchase_frequency").alias("purchase_frequency"))
            .withColumn("value_at_base", F.col("qty") * F.col("base_price"))
            .join(tbl(f"{GOLD}.item_dept_price_change").select("item_no", "department", "data_check"),
                  ["item_no", "department"], "left")
            .withColumn("data_check", F.coalesce("data_check", F.lit("OK")))
            .join(dim_items(), "item_no", "left"))
    return out.withColumn("_refreshed_at", F.current_timestamp())


# ----------------------------------------------------------------------------- GOLD 9: vendor price shift monthly
def build_vendor_price_monthly() -> DataFrame:
    """item x vendor x month for repeat purchases (vendor bought the item in 2+ months, or item has 2+ vendors).
    For every month in which ANY vendor bought the item, each vendor that bought it in the last 3 months gets a row:
      vendor_price_month   = its own price that month (Cost Amount (Actual) / invoiced qty; null if no buy)
      rolling_3m_price     = qty-weighted price of its buys in months m-2..m   (smooths truck-to-truck freight)
      rolling_12m_price    = qty-weighted price of its buys in months m-11..m
      yoy_pct              = rolling 12m now vs its rolling 12m one year earlier (inflation-safe yearly shift)
      shift_vs_prev_buy_pct= month price vs its previous purchase month
      item_avg_3m_price / cheapest_3m_price = all vendors / cheapest vendor over the SAME 3 months, so vendors
      are compared like with like in time (no cheap buy from 2 years ago used as the benchmark)."""
    h = (tbl(f"{GOLD}.purchase_price_history").filter("price_valid")
         .withColumn("midx", F.year("posting_date") * 12 + F.month("posting_date") - 1))
    # department = department on the receipt; vendor prices per department, benchmarks company-wide
    vm = (h.groupBy("item_no", "vendor_no", "department", "midx")
           .agg(F.sum("cost_amount_actual").alias("cost"), F.sum("invoiced_qty").alias("qty"),
                F.count("*").alias("receipts"), F.max("vendor_name").alias("vendor_name")))
    # repeat filter (company-wide: vendor sold the item in 2+ months, or the item has 2+ vendors)
    pair = (vm.groupBy("item_no", "vendor_no").agg(F.countDistinct("midx").alias("vendor_purchase_months")))
    itm = pair.groupBy("item_no").agg(F.count("*").alias("vendors_ever"))
    keep = (pair.join(itm, "item_no").filter((F.col("vendor_purchase_months") >= 2) | (F.col("vendors_ever") >= 2)))
    vm = vm.join(keep, ["item_no", "vendor_no"])
    months = vm.select("item_no", "midx").distinct()
    o = vm.select("item_no", "vendor_no", "department", "vendor_name", F.col("midx").alias("m2"), "cost", "qty")

    def rolling(n, name):
        return (months.join(o, "item_no").filter((F.col("m2") <= F.col("midx")) & (F.col("m2") > F.col("midx") - n))
                .groupBy("item_no", "midx", "vendor_no", "department")
                .agg(F.sum("cost").alias(f"{name}_value"), F.sum("qty").alias(f"{name}_qty"),
                     F.max("vendor_name").alias(f"_vn_{name}")))
    r3, r12 = rolling(3, "r3"), rolling(12, "r12")
    g = (r3.join(r12, ["item_no", "midx", "vendor_no", "department"], "left")
           .withColumn("vendor_name", F.col("_vn_r3")).drop("_vn_r3", "_vn_r12")
           .join(vm.select("item_no", "vendor_no", "department", "midx", "cost", "qty", "receipts"), ["item_no", "vendor_no", "department", "midx"], "left")
           .join(keep, ["item_no", "vendor_no"])
           .withColumn("vendor_price_month", F.when(F.col("qty") > 0, sdiv(F.col("cost"), F.col("qty"))))
           .withColumn("rolling_3m_price", sdiv(F.col("r3_value"), F.col("r3_qty")))
           .withColumn("rolling_12m_price", sdiv(F.col("r12_value"), F.col("r12_qty"))))
    w_im = Window.partitionBy("item_no", "midx")
    w_ivm = Window.partitionBy("item_no", "midx", "vendor_no")
    g = (g.withColumn("item_avg_3m_price", sdiv(F.sum("r3_value").over(w_im), F.sum("r3_qty").over(w_im)))
          # vendor's company-wide rolling 3m price (all departments) -> benchmark = cheapest vendor company-wide
          .withColumn("vendor_3m_price_all_depts", sdiv(F.sum("r3_value").over(w_ivm), F.sum("r3_qty").over(w_ivm)))
          .withColumn("cheapest_3m_price", F.min("vendor_3m_price_all_depts").over(w_im))
          .withColumn("cheapest_vendor_3m", F.min_by("vendor_name", "vendor_3m_price_all_depts").over(w_im))
          .withColumn("vendors_active_3m", F.size(F.collect_set("vendor_no").over(w_im)))
          .withColumn("vendor_rank_3m", F.dense_rank().over(w_im.orderBy("vendor_3m_price_all_depts")))
          .withColumn("gap_vs_cheapest_pct", F.when(F.col("vendors_active_3m") > 1,
                      100 * (sdiv(F.col("rolling_3m_price"), F.col("cheapest_3m_price")) - 1)))
          .withColumn("gap_vs_item_avg_pct", F.when(F.col("vendors_active_3m") > 1,
                      100 * (sdiv(F.col("rolling_3m_price"), F.col("item_avg_3m_price")) - 1)))
          .withColumn("extra_vs_cheapest_3m", F.when(F.col("vendors_active_3m") > 1,
                      F.col("r3_qty") * (F.col("rolling_3m_price") - F.col("cheapest_3m_price")))))
    # previous purchase month of the same vendor + rolling 12m one year earlier
    own = g.filter(F.col("qty") > 0)
    w_v = Window.partitionBy("item_no", "vendor_no", "department").orderBy("midx")
    own = (own.withColumn("prev_buy_price", F.lag("vendor_price_month").over(w_v))
              .withColumn("prev_buy_midx", F.lag("midx").over(w_v))
              .select("item_no", "vendor_no", "department", "midx", "prev_buy_price", "prev_buy_midx"))
    ly = r12.select("item_no", "vendor_no", "department", (F.col("midx") + 12).alias("midx"),
                    (sdiv(F.col("r12_value"), F.col("r12_qty"))).alias("rolling_12m_price_ly"))
    g = (g.join(own, ["item_no", "vendor_no", "department", "midx"], "left").join(ly, ["item_no", "vendor_no", "department", "midx"], "left")
          .withColumn("shift_vs_prev_buy_pct", F.when(F.col("prev_buy_price") > 0,
                      100 * (sdiv(F.col("vendor_price_month"), F.col("prev_buy_price")) - 1)))
          .withColumn("months_since_prev_buy", F.col("midx") - F.col("prev_buy_midx"))
          .withColumn("yoy_pct", F.when(F.col("rolling_12m_price_ly") > 0,
                      100 * (sdiv(F.col("rolling_12m_price"), F.col("rolling_12m_price_ly")) - 1)))
          .withColumn("r12_value_at_ly_price", F.col("r12_qty") * F.col("rolling_12m_price_ly"))
          .withColumn("price_shift", F.when(F.col("shift_vs_prev_buy_pct").isNull(), None)
                      .when(F.col("shift_vs_prev_buy_pct") > 5, "Increase (>5%)")
                      .when(F.col("shift_vs_prev_buy_pct") < -5, "Decrease (>5%)").otherwise("Same (±5%)"))
          .withColumn("yoy_bucket", bucket("yoy_pct"))
          .withColumn("data_check", F.when((F.col("gap_vs_cheapest_pct") > 500) | (F.col("yoy_pct") > 500)
                                           | (F.col("yoy_pct") < -83) | (F.col("shift_vs_prev_buy_pct") > 500)
                                           | (F.col("shift_vs_prev_buy_pct") < -83), "Check UoM / price").otherwise("OK"))
          .withColumn("month_start", F.make_date((F.col("midx") / 12).cast("int"), (F.col("midx") % 12 + 1).cast("int"), F.lit(1)))
          .withColumn("year", F.year("month_start"))
          .withColumn("is_multi_vendor", F.col("vendors_active_3m") > 1))
    last = Window.partitionBy("item_no")
    own_last = Window.partitionBy("item_no", "vendor_no", "department")
    g = (g.withColumn("is_latest_month", F.col("midx") == F.max("midx").over(last))
          # the vendor's own latest purchase month of the item (its current yearly shift)
          .withColumn("is_vendor_latest_buy", F.col("qty").isNotNull()
                      & (F.col("midx") == F.max(F.when(F.col("qty").isNotNull(), F.col("midx"))).over(own_last)))
          .join(dim_items(), "item_no", "left")
          .withColumn("vendor_label", F.concat_ws(" | ", "vendor_no", "vendor_name"))
          .withColumnRenamed("cost", "month_value").withColumnRenamed("qty", "month_qty")
          .drop("prev_buy_midx", "midx")
          .withColumnRenamed("receipts", "receipts_month"))
    return g.withColumn("_refreshed_at", F.current_timestamp())


# ----------------------------------------------------------------------------- GOLD 10/11: dept x item x vendor
def _dept_item_vendor_base():
    """Valid receipts of the last 8 quarters (incl. the current one) for department x item pairs that were bought
    from 2+ vendors in that window. Department = department on the receipt."""
    asof = today()
    q0 = F.trunc(F.add_months(asof, -21), "quarter")
    h = (tbl(f"{GOLD}.purchase_price_history").filter("price_valid").filter(F.col("posting_date") >= q0)
         .withColumn("quarter_start", F.trunc("posting_date", "quarter"))
         .withColumn("quarter", F.concat(F.year("posting_date").cast("string"), F.lit(" Q"), F.quarter("posting_date").cast("string"))))
    nv = (h.groupBy("department", "item_no").agg(F.countDistinct("vendor_no").alias("vendors_in_dept"))
           .filter(F.col("vendors_in_dept") >= 2))
    return h.join(nv, ["department", "item_no"]), asof


def build_dept_item_vendor_compare() -> DataFrame:
    """1 row per department x item x vendor (multi-vendor items): first vs latest quarter price (shift %), the
    item's cheapest CURRENT vendor company-wide (latest-quarter price of vendors that bought in the last 6 months),
    gap %, possible yearly saving and a plain-English action."""
    h, asof = _dept_item_vendor_base()
    last12 = F.col("posting_date") > F.add_months(asof, -12)
    q = (h.groupBy("department", "item_no", "vendor_no", "quarter_start")
          .agg(F.sum("cost_amount_actual").alias("v"), F.sum("invoiced_qty").alias("q")))
    qp = q.withColumn("p", sdiv(F.col("v"), F.col("q")))
    first_last = (qp.groupBy("department", "item_no", "vendor_no")
                    .agg(F.min_by("p", "quarter_start").alias("first_quarter_price"),
                         F.max_by("p", "quarter_start").alias("latest_quarter_price"),
                         F.min("quarter_start").alias("first_quarter_start"),
                         F.max("quarter_start").alias("latest_quarter_start"),
                         F.count("*").alias("quarters_bought"),
                         (sdiv(F.max("p"), F.min("p"))).alias("_spread")))
    pair = (h.groupBy("department", "item_no", "vendor_no")
             .agg(F.max("vendor_name").alias("vendor_name"), F.first("vendors_in_dept").alias("vendors_in_dept"),
                  F.sum("invoiced_qty").alias("qty_24m"), F.sum("cost_amount_actual").alias("spend_24m"),
                  F.sum(F.when(last12, F.col("invoiced_qty"))).alias("qty_12m"),
                  F.sum(F.when(last12, F.col("cost_amount_actual"))).alias("spend_12m"),
                  F.max("posting_date").alias("last_purchase_date")))
    # company-wide current price of each vendor = its latest quarter (all departments), if bought in last 6 months
    cq = (h.groupBy("item_no", "vendor_no", "quarter_start")
           .agg((sdiv(F.sum("cost_amount_actual"), F.sum("invoiced_qty"))).alias("p"),
                F.max("posting_date").alias("lastd"), F.max("vendor_name").alias("vn")))
    cur = (cq.groupBy("item_no", "vendor_no")
             .agg(F.max_by("p", "quarter_start").alias("vendor_current_price"), F.max("lastd").alias("vendor_lastd"),
                  F.max("vn").alias("vn"))
             .filter(F.col("vendor_lastd") > F.add_months(asof, -6)))
    best = (cur.groupBy("item_no").agg(F.min("vendor_current_price").alias("cheapest_current_price"),
                                       F.min_by("vn", "vendor_current_price").alias("cheapest_vendor"),
                                       F.min_by("vendor_no", "vendor_current_price").alias("_cheap_vno"),
                                       F.count("*").alias("current_vendors_company")))
    # can the cheapest vendor really supply? its share of the item's company-wide qty in the last 12 months
    vq = h.filter(last12).groupBy("item_no", "vendor_no").agg(F.sum("invoiced_qty").alias("_vq"))
    iq = vq.groupBy("item_no").agg(F.sum("_vq").alias("_iq"))
    best = (best.join(vq.withColumnRenamed("vendor_no", "_cheap_vno"), ["item_no", "_cheap_vno"], "left").join(iq, "item_no", "left")
                .withColumn("cheapest_vendor_qty_share_pct", sdiv(100 * F.coalesce("_vq", F.lit(0.0)), F.col("_iq")))
                .drop("_cheap_vno", "_vq", "_iq"))
    out = (pair.join(first_last, ["department", "item_no", "vendor_no"])
              .join(best, "item_no", "left").join(dim_items(), "item_no", "left")
              .withColumn("is_current_vendor", F.col("last_purchase_date") > F.add_months(asof, -6))
              .withColumn("price_shift_pct", F.when(F.col("quarters_bought") > 1,
                          100 * (sdiv(F.col("latest_quarter_price"), F.col("first_quarter_price")) - 1)))
              .withColumn("gap_vs_cheapest_pct", F.when(F.col("current_vendors_company") >= 2,
                          100 * (sdiv(F.col("latest_quarter_price"), F.col("cheapest_current_price")) - 1)))
              .withColumn("data_check", F.when((F.col("_spread") > 6) | (F.col("gap_vs_cheapest_pct") > 500)
                                               | (F.col("gap_vs_cheapest_pct") < -83), "Check UoM / price").otherwise("OK"))
              .withColumn("_sav", F.when(F.col("is_current_vendor") & (F.col("gap_vs_cheapest_pct") > 2)
                                         & (F.col("data_check") == "OK"),
                          F.coalesce("qty_12m", F.lit(0.0)) * (F.col("latest_quarter_price") - F.col("cheapest_current_price"))))
              .withColumn("big_supplier", F.col("cheapest_vendor_qty_share_pct") >= 10)
              # firm saving: the cheaper vendor already supplies >= 10% of the item; else only indicative
              .withColumn("possible_saving_12m", F.when(F.col("big_supplier"), F.col("_sav")))
              .withColumn("indicative_saving_12m", F.col("_sav"))
              .withColumn("price_trend", F.when(F.col("price_shift_pct").isNull(), "Bought in 1 quarter only")
                          .when(F.col("price_shift_pct") > 10, "Up >10%").when(F.col("price_shift_pct") < -10, "Down >10%")
                          .otherwise("Stable (±10%)"))
              .withColumn("action",
                          F.when(F.col("data_check") != "OK", "Check UoM / price entry")
                           .when(~F.col("is_current_vendor"), "Not bought in last 6 months")
                           .when(F.col("gap_vs_cheapest_pct").isNull(), "Only current vendor - get a 2nd quote")
                           .when(F.col("gap_vs_cheapest_pct") <= 2, "Cheapest - keep")
                           .when(~F.col("big_supplier"), F.concat(F.lit("Negotiate - "), F.col("cheapest_vendor"),
                                                                  F.lit(" quoted lower on small volume")))
                           .when(F.col("gap_vs_cheapest_pct") <= 10, F.concat(F.lit("Negotiate - "), F.col("cheapest_vendor"), F.lit(" is cheaper")))
                           .otherwise(F.concat(F.lit("Switch / negotiate - "), F.col("cheapest_vendor"), F.lit(" is >10% cheaper"))))
              .withColumn("vendor_rank", F.dense_rank().over(
                  Window.partitionBy("department", "item_no").orderBy("latest_quarter_price")))
              .withColumn("latest_quarter", F.concat(F.year("latest_quarter_start").cast("string"), F.lit(" Q"),
                                                    F.quarter("latest_quarter_start").cast("string")))
              .drop("_spread", "_sav"))
    return out.withColumn("_refreshed_at", F.current_timestamp())


def build_dept_item_vendor_quarterly() -> DataFrame:
    """department x item x vendor x quarter (last 8 quarters, multi-vendor dept-items) for the pivot table:
    unit price per quarter = SUM(Cost Amount (Actual)) / SUM(invoiced qty)."""
    h, _ = _dept_item_vendor_base()
    q = (h.groupBy("department", "item_no", "vendor_no", "quarter_start", "quarter")
          .agg(F.sum("cost_amount_actual").alias("value"), F.sum("invoiced_qty").alias("qty"),
               F.max("vendor_name").alias("vendor_name"), F.first("vendors_in_dept").alias("vendors_in_dept")))
    chk = tbl(f"{GOLD}.dept_item_vendor_compare").select("department", "item_no", "vendor_no", "data_check", "action",
                                                         "is_current_vendor")
    out = (q.join(chk, ["department", "item_no", "vendor_no"], "left").join(dim_items(), "item_no", "left")
             .withColumn("unit_price", sdiv(F.col("value"), F.col("qty"))))
    return out.withColumn("_refreshed_at", F.current_timestamp())


# ----------------------------------------------------------------------------- GOLD 12/13: month-wise rate pivot
def _rate_base():
    """Valid receipts of the last 12 months (current month included). Rate = Cost Amount (Actual) / invoiced qty
    of each receipt. Kept: department x item pairs bought 2+ times or from 2+ vendors (repeat purchases)."""
    asof = today()
    m0 = F.trunc(F.add_months(asof, -11), "MM")
    h = (tbl(f"{GOLD}.purchase_price_history").filter("price_valid").filter(F.col("posting_date") >= m0)
         .withColumn("month_start", F.trunc("posting_date", "MM"))
         .withColumn("month_label", F.date_format("posting_date", "yyyy-MM MMM"))
         .withColumn("rate", sdiv(F.col("cost_amount_actual"), F.col("invoiced_qty"))))
    di = (h.groupBy("department", "item_no")
           .agg(F.count("*").alias("item_purchase_count"), F.countDistinct("vendor_no").alias("item_vendor_count"),
                F.min("rate").alias("item_min_rate"), F.max("rate").alias("item_max_rate"),
                (sdiv(F.sum("cost_amount_actual"), F.sum("invoiced_qty"))).alias("item_avg_rate"))
           .filter((F.col("item_purchase_count") >= 2) | (F.col("item_vendor_count") >= 2))
           .withColumn("deviation_pct", 100 * (sdiv(F.col("item_max_rate"), F.col("item_min_rate")) - 1))
           .withColumn("flag", F.when(F.col("deviation_pct") > 100, "FLAG >100%").otherwise(""))
           # > 6x between cheapest and dearest receipt is almost always a UoM / pack-size / item-code issue
           .withColumn("data_check", F.when(F.col("item_max_rate") > 6 * F.col("item_min_rate"), "Check UoM / price")
                       .otherwise("OK")))
    # cheapest receipt rate of the item in the same department and the SAME month (prices move during the year:
    # comparing with the lowest rate of the whole year would count every litre after a price rise as overpaid)
    # compare VENDORS, not single trucks: cheapest vendor's monthly average rate in the same month
    vmr = (h.groupBy("department", "item_no", "month_start", "vendor_no")
             .agg((sdiv(F.sum("cost_amount_actual"), F.sum("invoiced_qty"))).alias("_vr")))
    mm = vmr.groupBy("department", "item_no", "month_start").agg(F.min("_vr").alias("month_min_rate"))
    h = h.join(vmr, ["department", "item_no", "month_start", "vendor_no"])
    return h.join(di, ["department", "item_no"]).join(mm, ["department", "item_no", "month_start"])


def build_dept_item_vendor_monthly() -> DataFrame:
    """department x item x vendor x month (last 12 months) - Qty and Rate per month for the pivot."""
    h = _rate_base()
    out = (h.groupBy("department", "item_no", "vendor_no", "month_start", "month_label")
            .agg(F.sum("invoiced_qty").alias("qty"), F.sum("cost_amount_actual").alias("value"),
                 F.count("*").alias("receipts"), F.max("vendor_name").alias("vendor_name"),
                 F.first("item_vendor_count").alias("item_vendor_count"), F.first("data_check").alias("data_check"),
                 F.first("flag").alias("flag"))
            .join(dim_items(), "item_no", "left")
            .withColumn("rate", sdiv(F.col("value"), F.col("qty"))))
    return out.withColumn("_refreshed_at", F.current_timestamp())


def build_dept_item_vendor_rate_stats() -> DataFrame:
    """1 row per department x item x vendor (last 12 months), same layout as the purchase-team Excel:
    vendor qty / avg-min-max rate / purchase count, the item's min-max-avg rate across all its vendors,
    deviation % (item max vs min), flag > 100%, value, and financial impact = SUM(qty x (rate - cheapest rate of
    the item in the same month)) - what was paid above the cheapest purchase made at the same time."""
    h = _rate_base()
    out = (h.groupBy("department", "item_no", "vendor_no")
            .agg(F.max("vendor_name").alias("vendor_name"), F.sum("invoiced_qty").alias("total_qty"),
                 F.sum("cost_amount_actual").alias("total_value"), F.count("*").alias("purchase_count"),
                 F.min("rate").alias("min_rate"), F.max("rate").alias("max_rate"),
                 F.sum(F.col("invoiced_qty") * (F.col("_vr") - F.col("month_min_rate"))).alias("financial_impact"),
                 F.max("posting_date").alias("last_purchase_date"),
                 *[F.first(c).alias(c) for c in ["item_min_rate", "item_max_rate", "item_avg_rate", "item_purchase_count",
                                                 "item_vendor_count", "deviation_pct", "flag", "data_check"]])
            .withColumn("vendor_avg_rate", sdiv(F.col("total_value"), F.col("total_qty")))
            .withColumn("vendor_vs_item_min_pct", 100 * (sdiv(F.col("vendor_avg_rate"), F.col("item_min_rate")) - 1))
            .join(dim_items(), "item_no", "left"))
    return out.withColumn("_refreshed_at", F.current_timestamp())


def build_dept_item_rate_summary() -> DataFrame:
    """1 row per department x item (last 12 months): all vendors in one list column (cheapest avg rate first, with
    their avg rate), the vendor of the minimum and of the maximum rate, item min / max / avg rate, deviation %,
    flag, financial impact (sum over its vendors, same-month cheapest vendor basis) and purchase value."""
    h = _rate_base()
    ext = (h.groupBy("department", "item_no")
            .agg(F.min_by("vendor_name", "rate").alias("min_rate_vendor"),
                 F.max_by("vendor_name", "rate").alias("max_rate_vendor"),
                 F.min_by("posting_date", "rate").alias("min_rate_date"),
                 F.max_by("posting_date", "rate").alias("max_rate_date")))
    v = tbl(f"{GOLD}.dept_item_vendor_rate_stats")
    lst = F.concat_ws(", ", F.transform(F.array_sort(F.collect_list(F.struct("vendor_avg_rate", "vendor_name"))),
                                        lambda x: F.concat(F.trim(x["vendor_name"]), F.lit(" (₦"),
                                                           F.format_number(x["vendor_avg_rate"], 2), F.lit(")"))))
    out = (v.groupBy("department", "item_no")
            .agg(lst.alias("vendors"), F.count("*").alias("vendor_count"),
                 F.sum("total_qty").alias("total_qty"), F.sum("purchase_count").alias("purchase_count"),
                 F.sum("total_value").alias("total_value"), F.sum("financial_impact").alias("financial_impact"),
                 F.max("last_purchase_date").alias("last_purchase_date"),
                 F.min_by("vendor_name", "vendor_avg_rate").alias("min_rate_vendor"),
                 F.max_by("vendor_name", "vendor_avg_rate").alias("max_rate_vendor"),
                 *[F.first(c).alias(c) for c in ["item_min_rate", "item_max_rate", "item_avg_rate", "deviation_pct",
                                                 "flag", "data_check"]])
            .join(ext.drop("min_rate_vendor", "max_rate_vendor"), ["department", "item_no"], "left").join(dim_items(), "item_no", "left"))
    return out.withColumn("_refreshed_at", F.current_timestamp())


SPREAD_BUCKETS = [(30, "1. 0-30%"), (60, "2. 30-60%"), (100, "3. 60-100%"), (None, "4. 100% or more")]


def build_dept_item_purchase_profile() -> DataFrame:
    """1 row per department x item bought in the last 12 months.
    purchases_12m = distinct orders (PO no., or MRN no. when there is no PO) -> partial deliveries are 1 purchase.
    purchase_profile: Repeat - multi-vendor / Repeat - single vendor (2+ purchases), Single purchase - repetitive
    (1 purchase now but the department bought the item before), Single purchase - one-off (never bought before).
    spread_bucket = rate deviation % (item max vs min rate, 12m) of repeat items, with their financial impact."""
    asof = today()
    m0 = F.trunc(F.add_months(asof, -11), "MM")
    h = (tbl(f"{GOLD}.purchase_price_history").filter("price_valid")
         .withColumn("order_no", F.coalesce(F.nullif(F.col("po_no"), F.lit("")), F.col("mrn_no"))))
    cur = (h.filter(F.col("posting_date") >= m0).groupBy("department", "item_no")
            .agg(F.countDistinct("order_no").alias("purchases_12m"), F.count("*").alias("receipts_12m"),
                 F.countDistinct("vendor_no").alias("vendor_count_12m"), F.sum("cost_amount_actual").alias("value_12m"),
                 F.sum("invoiced_qty").alias("qty_12m"), F.max("posting_date").alias("last_purchase_date")))
    before = (h.filter(F.col("posting_date") < m0).groupBy("department", "item_no")
               .agg(F.max("posting_date").alias("last_purchase_before_12m")))
    rs = tbl(f"{GOLD}.dept_item_rate_summary").select("department", "item_no", "deviation_pct", "financial_impact",
                                                      "data_check", "vendors", "min_rate_vendor", "max_rate_vendor")
    e = None
    for hi, lab in SPREAD_BUCKETS:
        cond = (F.col("deviation_pct") < hi) if hi is not None else F.lit(True)
        e = F.when(cond, lab) if e is None else e.when(cond, lab)
    out = (cur.join(before, ["department", "item_no"], "left").join(rs, ["department", "item_no"], "left")
              .withColumn("bought_before", F.col("last_purchase_before_12m").isNotNull())
              .withColumn("purchase_profile",
                          F.when((F.col("purchases_12m") > 1) & (F.col("vendor_count_12m") > 1), "1. Repeat - multi-vendor")
                           .when(F.col("purchases_12m") > 1, "2. Repeat - single vendor")
                           .when(F.col("bought_before"), "3. Single purchase - repetitive (bought before)")
                           .otherwise("4. Single purchase - one-off"))
              .withColumn("is_repeat", F.col("purchases_12m") > 1)
              .withColumn("spread_bucket", F.when(F.col("is_repeat") & F.col("deviation_pct").isNotNull()
                                                  & (F.col("data_check") == "OK"), e))
              .withColumn("data_check", F.coalesce("data_check", F.lit("OK")))
              .join(dim_items(), "item_no", "left"))
    return out.withColumn("_refreshed_at", F.current_timestamp())


GOLD_STEPS = [
    ("purchase_price_history", build_price_history, 2),
    ("vendor_item_price_summary", build_vendor_summary, 1),
    ("dept_item_consumption_monthly", build_consumption_monthly, 2),
    ("item_stock_position", build_stock_position, 1),
    ("stock_open_lots", build_stock_open_lots, 2),
    ("dept_item_consumption_pattern", build_consumption_pattern, 1),
    ("stock_value_monthly", build_stock_value_monthly, 1),
    ("item_dept_price_change", build_item_dept_price_change, 1),
    ("price_index_monthly", build_price_index_monthly, 1),
    ("vendor_price_monthly", build_vendor_price_monthly, 2),
    ("dept_item_vendor_compare", build_dept_item_vendor_compare, 1),
    ("dept_item_vendor_monthly", build_dept_item_vendor_monthly, 1),
    ("dept_item_vendor_rate_stats", build_dept_item_vendor_rate_stats, 1),
    ("dept_item_rate_summary", build_dept_item_rate_summary, 1),
    ("dept_item_purchase_profile", build_dept_item_purchase_profile, 1),
]


# ----------------------------------------------------------------------------- validation vs SQL Server
def validate():
    checks = []

    def nav1(sql):
        return read_nav(sql).collect()[0]

    def gold1(sql):
        return spark.sql(sql).collect()[0]

    src = nav1(f"SELECT COUNT(*) n, CAST(SUM(Quantity) AS float) q FROM {ILE} e WHERE [Entry Type]=0 AND [Source Type]=2")
    g = gold1(f"SELECT COUNT(*) n, SUM(quantity) q FROM {GOLD}.purchase_price_history")
    checks.append(("receipt rows", src["n"], g["n"]))
    checks.append(("receipt qty", round(src["q"], 2), round(g["q"], 2)))

    src = nav1(f"SELECT CAST(SUM(v.[Cost Amount (Actual)]) AS float) v FROM {VE} v JOIN {ILE} e ON e.[Entry No_] = "
               "v.[Item Ledger Entry No_] WHERE e.[Entry Type]=0 AND e.[Source Type]=2")
    g = gold1(f"SELECT SUM(cost_amount_actual) v FROM {GOLD}.purchase_price_history")
    checks.append(("purchase Cost Amount (Actual) value", round(src["v"] / 1e6, 1), round(g["v"] / 1e6, 1)))

    y0 = RUN["as_of"][:4] + "-01-01"
    src = nav1(f"SELECT CAST(SUM(-e.Quantity) AS float) q FROM {ILE} e WHERE e.[Entry Type]=3 AND e.[Document No_] LIKE 'IR%' "
               f"AND e.[Posting Date] >= '{y0}'")
    g = gold1(f"SELECT SUM(store_issue_qty) q FROM {GOLD}.dept_item_consumption_monthly WHERE month_start >= '{y0}'")
    checks.append(("year-to-date store-issue qty", round(src["q"], 2), round(g["q"], 2)))

    src = nav1(f"SELECT CAST(SUM([Cost Amount (Actual)] + [Cost Amount (Expected)]) AS float) v FROM {VE} v")
    g = gold1(f"SELECT SUM(stock_value) v FROM {GOLD}.item_stock_position")
    g2 = gold1(f"SELECT SUM(closing_stock_value) v FROM {GOLD}.stock_value_monthly "
               f"WHERE month_start = trunc(DATE'{RUN['as_of']}', 'MM')")
    checks.append(("inventory value (stock position)", round(src["v"] / 1e6, 1), round(g["v"] / 1e6, 1)))
    checks.append(("inventory value (monthly closing)", round(src["v"] / 1e6, 1), round(g2["v"] / 1e6, 1)))

    src = nav1(f"SELECT COUNT(*) n FROM (SELECT [Item No_] FROM {ILE} e GROUP BY [Item No_] HAVING SUM(Quantity) > 0.0001) t")
    g = gold1(f"SELECT COUNT(*) n FROM {GOLD}.item_stock_position WHERE stock_qty > 0.0001")
    checks.append(("items with stock > 0 (item-wise)", src["n"], g["n"]))
    src = nav1(f"SELECT CAST(SUM(Quantity) AS float) q FROM {ILE} e WHERE [Item No_] = 'RMCODCOCO1105'")
    g = gold1(f"SELECT SUM(stock_qty) q FROM {GOLD}.item_stock_position WHERE item_no = 'RMCODCOCO1105'")
    g2 = gold1(f"SELECT SUM(qty_purchase + qty_sale + qty_positive_adj + qty_negative_adj + qty_transfer + qty_consumption "
               f"+ qty_output + qty_other - stock_qty) d FROM {GOLD}.item_stock_position")
    checks.append(("coal Okaba stock qty (item ledger)", round(src["q"], 2), round(g["q"], 2)))
    checks.append(("entry-type split adds up to stock (diff)", 0, round(g2["d"], 2)))
    src = nav1(f"SELECT CAST(SUM(Quantity) AS float) q FROM {ILE} e")
    g = gold1(f"SELECT SUM(remaining_qty) q FROM {GOLD}.stock_open_lots")
    checks.append(("open lots remaining qty = ledger qty (all)", round(src["q"], 0), round(g["q"], 0)))
    g = gold1(f"SELECT SUM(remaining_qty) q FROM {GOLD}.stock_open_lots WHERE item_no = 'RMCODCOCO1105'")
    checks.append(("coal Okaba open lots qty", round(gold1(f"SELECT stock_qty q FROM {GOLD}.item_stock_position WHERE item_no = 'RMCODCOCO1105'")["q"], 2), round(g["q"], 2)))
    g = gold1(f"SELECT SUM(remaining_value) v, SUM(CASE WHEN origin_type LIKE 'Unknown%' THEN 1 ELSE 0 END) unk, "
              f"COUNT(*) n FROM {GOLD}.stock_open_lots")
    g2 = gold1(f"SELECT SUM(stock_value) v FROM {GOLD}.item_stock_position")
    print(f"  [info] open lots: {g['n']:,} | lot value {g['v'] / 1e9:,.2f} bn vs ledger value {g2['v'] / 1e9:,.2f} bn "
          f"| origin not traced: {g['unk']:,}")

    g = gold1(f"SELECT SUM(value_12m) a FROM {GOLD}.item_dept_price_change")
    g2 = gold1(f"SELECT SUM(value) a FROM {GOLD}.price_index_monthly WHERE period = 'Last 12 months'")
    checks.append(("price-change 12m value (bucket vs monthly)", round(g["a"] / 1e6, 1), round(g2["a"] / 1e6, 1)))

    # own-month vendor spend in the shift table = price history spend of the same repeat pairs
    g = gold1(f"SELECT COUNT(*) n FROM {GOLD}.vendor_price_monthly WHERE vendor_price_month IS NOT NULL")
    g2 = gold1(f"SELECT COUNT(*) n FROM (SELECT item_no, vendor_no, date_trunc('month', posting_date) m FROM "
               f"{GOLD}.purchase_price_history WHERE price_valid GROUP BY 1, 2, 3) t "
               f"JOIN (SELECT item_no, vendor_no FROM {GOLD}.vendor_item_price_summary) USING (item_no, vendor_no)")
    print(f"  [info] vendor-month rows with own purchase: {g['n']:,} (all valid vendor-months: {g2['n']:,})")

    g = gold1(f"SELECT SUM(total_value) a FROM {GOLD}.dept_item_vendor_rate_stats")
    g2 = gold1(f"SELECT SUM(value) a FROM {GOLD}.dept_item_vendor_monthly")
    checks.append(("month pivot 12m value (stats vs pivot)", round(g["a"] / 1e6, 1), round(g2["a"] / 1e6, 1)))
    g3 = gold1(f"SELECT SUM(total_value) a FROM {GOLD}.dept_item_rate_summary")
    checks.append(("item rate summary 12m value (item vs vendor rows)", round(g3["a"] / 1e6, 1), round(g["a"] / 1e6, 1)))
    g4 = gold1(f"SELECT SUM(value_12m) a FROM {GOLD}.dept_item_purchase_profile")
    g5 = gold1(f"SELECT SUM(cost_amount_actual) a FROM {GOLD}.purchase_price_history WHERE price_valid "
               f"AND posting_date >= trunc(add_months(DATE'{RUN['as_of']}', -11), 'MM')")
    checks.append(("purchase profile 12m value (profile vs history)", round(g4["a"] / 1e6, 1), round(g5["a"] / 1e6, 1)))

    ok = True
    for name, a, b in checks:
        tol = 0.05 if "value" in name else 0.01  # same watermark on both sides -> exact up to float rounding
        good = abs((a or 0) - (b or 0)) <= tol
        ok &= good
        print(f"  [{'PASS' if good else 'FAIL'}] {name:38s} SQL={a:>20,} gold={b:>20,}")
    return ok


def main():
    """Daily run: bronze (consistent ERP snapshot) -> gold (full rebuild) -> daily stock snapshot -> validation.
    Full rebuild on purpose: Cost Amount (Actual), invoices and freight charges keep changing for weeks after the
    posting date, so an incremental load by date would miss them. Optional args (re-run parts of a run):
    bronze | gold | <gold table name> | snapshot | validate."""
    print(f"Run {RUN_ID} | write_to_delta={WRITE_TO_DELTA}", flush=True)
    only = set(sys.argv[1:])
    if not only or "bronze" in only:
        step("run context", capture_run_context)
        for name, (sql, files) in BRONZE_SOURCES.items():
            step(f"bronze {name}", lambda n=name, s=sql, f=files: load_bronze(n, s, f))
    else:
        step("run context (from last bronze)", load_run_context)
    print(f"as of {RUN['as_of']} | ILE <= {RUN['ile_max']:,} | VE <= {RUN['ve_max']:,}", flush=True)
    if not only or "gold" in only or any(n in only for n, _, _ in GOLD_STEPS):
        for name, fn, files in GOLD_STEPS:
            if only and "gold" not in only and name not in only:
                continue
            step(f"gold {name}", lambda n=name, f=fn, k=files: save(
                f().withColumn("as_of_date", today()), f"{GOLD}.{n}", k))
    if not only or "gold" in only or "snapshot" in only:
        step(f"gold {SNAPSHOT_TABLE}", save_stock_snapshot)
    if not only or "validate" in only:
        ok = step("validate", validate)
        if not ok:
            raise RuntimeError("validation against SQL Server failed - gold tables need checking")
    print(f"Run ID          : {RUN_ID}")
    print(f"As of (Lagos)   : {RUN['as_of']}")
    print(f"Ledger watermark: ILE <= {RUN['ile_max']:,} | VE <= {RUN['ve_max']:,}")
    print(f"Run {RUN_ID} finished OK", flush=True)


if __name__ == "__main__":
    try:
        main()
    finally:
        spark.stop()
