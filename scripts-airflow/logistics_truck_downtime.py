# =============================================================================
# Logistics truck downtime (per stop and per day) -> lakehouse (Spark 4.2 + Iceberg + Gravitino)
#
# Why: NAV "Maintenance Time Hrs" (RGP_NRGP Header) = hours from the truck's previous trip
# closing to this trip's start, booked in full on the trip that ENDS the stop. A truck that
# stood 15-Sep -> 18-Nov shows 1,534 h on its 18-Nov trip, so "downtime in Nov" could exceed
# the 720 h in a month. This job rebuilds the stops from trip times and spreads every hour over
# the day it really happened, with a reason taken from GPS (Truck Route History).
#
#   lakehouse.logistics.truck_downtime_events  one row per stop between two trips of a truck
#       (or the current stop, if the truck has no open trip). NAV hours vs computed hours,
#       hours per month, GPS evidence and a reason.
#   lakehouse.logistics.truck_daily_status     one row per truck per day (WAT) from its first
#       trip since 2025: trip_hrs + down_hrs + no_record_hrs = hours in the day (24; today: so far),
#       GPS pings / movement / place, and the reason for that day's down hours.
#
# Rules
#   * Trips: Type = 1, Logistic Operation = 1, any state. Open trips occupy the truck until now.
#   * Overlapping trips (next started before the previous closed) are merged, never double counted.
#   * Plant / yard = GPS address "Jere North, Kagarko" (where all trucks park; checked 2026-12-04).
#     Other Kagarko addresses (Abuja-Kaduna highway at Igwa / Iddah) = near the plant gate.
#   * Reason of a stop = where the truck stood most (GPS, speed 0), or "moving" when GPS shows the
#     truck driving on most days of a stop with no trip, or "no GPS".
#   * A stop of 90+ days = out of service (is_out_of_service); working_down_hrs leaves those out.
#   * Days before a truck's first trip, and after the last trip of a truck no longer in the
#     Vehicle Master, get no rows.
#
# Full rebuild every run (~120k daily rows, ~25k stops). GPS is aggregated inside SQL Server.
# Source: SQL Server ANRML (read-only): RGP_NRGP Header, Vehicle Master, Truck Route History.
# Times: NAV stores UTC; converted to WAT (Africa/Lagos, UTC+1, no DST) like logistics_data.py.
#
# Run: Airflow task extract_truck_downtime in dags/logistics_data_dag.py (every 3 h), or
#      locally: jobs/logistics/run_spark_job.sh airflow-jobs/airflow-dags/scripts-airflow/logistics_truck_downtime.py
# Env: DB_HOST, DB_PORT (1433), DB_NAME (ANRML), DB_USER, DB_PASS   (secret mssql-db-credentials)
#      ICEBERG_CATALOG (default lakehouse)
#      DOWNTIME_FROM (default 2025-01-01: first day of the daily table)
#      WRITE_TO_LAKEHOUSE (1/0, default 1; 0 = read, build and check only, no writes)
# =============================================================================
import datetime
import os
import sys

from pyspark.sql import SparkSession, Window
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
FROM_DAY = os.getenv("DOWNTIME_FROM", "2025-01-01")
SCHEMA = f"{CATALOG}.logistics"
T_EVENTS = f"{SCHEMA}.truck_downtime_events"
T_DAILY = f"{SCHEMA}.truck_daily_status"
WAT_TZ = "Africa/Lagos"
PLANT = "Jere North, Kagarko%"          # plant / yard (GPS address)
OUT_OF_SERVICE_HRS = 90 * 24             # a stop this long = truck out of service, not working downtime
NEAR_PLANT = "%Kagarko%"                  # rest of Kagarko, mainly the Abuja-Kaduna highway at the gate
# GPS read starts one day earlier (UTC) so the first WAT day is complete
GPS_FROM_UTC = (datetime.date.fromisoformat(FROM_DAY) - datetime.timedelta(days=1)).isoformat() + "T23:00:00"

jdbc_url = (f"jdbc:sqlserver://{db_host}:{db_port};databaseName={db_name};"
            "encrypt=true;trustServerCertificate=true")
jdbc_props = {"user": db_user, "password": db_pass,
              "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver", "fetchsize": "10000"}

run_id = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
spark = SparkSession.builder.appName(f"logistics-truck-downtime-{run_id}").getOrCreate()
# all timestamps below are WAT wall-clock values; UTC session time avoids any shift in hour maths
spark.conf.set("spark.sql.session.timeZone", "UTC")
print(f"Connecting to {db_host} db {db_name} as {db_user}; write={WRITE}; from={FROM_DAY}; run_id={run_id}")


def read(query):
    return spark.read.jdbc(url=jdbc_url, table=f"({query}) q", properties=jdbc_props)


def wat(col):
    """UTC -> WAT; NAV's empty date (1753-01-01) becomes NULL."""
    c = F.col(col).cast("timestamp")
    return F.when(c > F.lit("1900-01-02").cast("timestamp"), F.from_utc_timestamp(c, WAT_TZ))


def hours(a, b):
    return (F.unix_timestamp(b) - F.unix_timestamp(a)) / 3600.0


NOW = F.from_utc_timestamp(F.current_timestamp(), WAT_TZ)
TODAY = F.to_date(NOW)

# -----------------------------------------------------------------------------
# 1. READ
# -----------------------------------------------------------------------------
trips_src = read("""
    SELECT [Trip No], [Vehicle No_], [Route ID], [Trip Start Time], [Trip Closing Time], [Trip Close],
           [Trip Clossing Type], [Final Clossing Approval], [Maintenance Time Hrs]
    FROM [dbo].[ANRML$RGP_NRGP Header]
    WHERE [Type] = 1 AND [Logistic Operation] = 1 AND [Trip No] <> '' AND [Vehicle No_] <> ''
      AND [Trip Start Time] > '1900-01-02'
""")

fleet_src = read("""
    SELECT [Vehicle No], [Blocked], [Reason of Availability] FROM [dbo].[ANRML$Vehicle Master]
""")

# GPS per truck per WAT day (aggregated in SQL Server: ~13M pings -> ~120k rows)
gps_day_src = read(f"""
    SELECT [Truck No] AS vehicle_no, CONVERT(date, DATEADD(hour, 1, [Created Date Time])) AS day,
           COUNT(*) AS gps_pings, MAX([Speed]) AS gps_max_speed,
           SUM(CASE WHEN [Speed] > 5 THEN 1 ELSE 0 END) AS gps_moving_pings,
           SUM(CASE WHEN [Speed] = 0 THEN 1 ELSE 0 END) AS gps_stopped_pings,
           SUM(CASE WHEN [Speed] = 0 AND [Address] LIKE '{PLANT}' THEN 1 ELSE 0 END) AS gps_plant_pings
    FROM [dbo].[ANRML$Truck Route History]
    WHERE [Created Date Time] >= '{GPS_FROM_UTC}'
    GROUP BY [Truck No], CONVERT(date, DATEADD(hour, 1, [Created Date Time]))
""")

# where a stopped truck stood: pings per truck / day / address (speed 0 only; ~22k rows a month)
gps_addr_src = read(f"""
    SELECT [Truck No] AS vehicle_no, CONVERT(date, DATEADD(hour, 1, [Created Date Time])) AS day,
           [Address] AS address, COUNT(*) AS pings
    FROM [dbo].[ANRML$Truck Route History]
    WHERE [Created Date Time] >= '{GPS_FROM_UTC}' AND [Speed] = 0 AND [Address] <> ''
    GROUP BY [Truck No], CONVERT(date, DATEADD(hour, 1, [Created Date Time])), [Address]
""")

# -----------------------------------------------------------------------------
# 2. TRIP INTERVALS (merged per truck) AND STOPS
# -----------------------------------------------------------------------------
trips = (
    trips_src.select(
        F.col("Trip No").alias("trip_no"),
        F.col("Vehicle No_").alias("vehicle_no"),
        F.col("Route ID").alias("route_id"),
        wat("Trip Start Time").alias("trip_start"),
        wat("Trip Closing Time").alias("trip_close"),
        F.col("Trip Close").cast("int").alias("is_closed"),
        F.when((F.col("Trip Close") == 1) & (F.col("Trip Clossing Type") == 0)
               & (F.col("Final Clossing Approval") == 1), F.lit(1)).otherwise(F.lit(0)).alias("is_approved"),
        F.round(F.col("Maintenance Time Hrs").cast("double"), 2).alias("nav_maint_hrs"),
    )
    .dropDuplicates(["trip_no"])
    # open trip -> occupies the truck until now; closed without a close time -> zero length
    .withColumn("trip_end", F.when(F.col("is_closed") == 0, NOW)
                .otherwise(F.coalesce(F.col("trip_close"), F.col("trip_start"))))
    .withColumn("trip_end", F.greatest(F.col("trip_end"), F.col("trip_start")))
)

w_prev = Window.partitionBy("vehicle_no").orderBy("trip_start", "trip_no").rowsBetween(Window.unboundedPreceding, -1)
trips = (
    trips
    .withColumn("_prev", F.max(F.struct(F.col("trip_end"), F.col("trip_no"))).over(w_prev))
    .withColumn("prev_end", F.col("_prev.trip_end"))
    .withColumn("prev_trip_no", F.col("_prev.trip_no"))
    .drop("_prev")
    .withColumn("gap_hrs", hours(F.col("prev_end"), F.col("trip_start")))
    .withColumn("overlaps_prev", (F.col("gap_hrs") < 0).cast("int"))
    # part of the trip not already covered by an earlier trip (merging overlaps)
    .withColumn("eff_start", F.greatest(F.col("trip_start"), F.coalesce(F.col("prev_end"), F.col("trip_start"))))
).cache()

fleet = fleet_src.select(F.col("Vehicle No").alias("vehicle_no"), F.col("Blocked").cast("int").alias("blocked"),
                         F.nullif(F.trim(F.col("Reason of Availability")), F.lit("")).alias("availability_note"))

# stops that ended with a trip start
ended = (
    trips.filter(F.col("prev_end").isNotNull() & (F.col("gap_hrs") > 0))
    .select("vehicle_no", "prev_trip_no", F.col("trip_no").alias("next_trip_no"),
            F.col("prev_end").alias("down_start"), F.col("trip_start").alias("down_end"),
            F.when(F.col("is_approved") == 1, F.col("nav_maint_hrs")).alias("nav_maint_hrs"),
            F.lit("Ended").alias("stop_status"))
)
# current stop: truck in the fleet whose last trip has closed (no open trip)
last = (trips.groupBy("vehicle_no")
        .agg(F.max(F.struct(F.col("trip_end"), F.col("trip_no"))).alias("_l"),
             F.max(1 - F.col("is_closed")).alias("has_open")))
ongoing = (
    last.join(fleet.select("vehicle_no"), "vehicle_no")
    .filter((F.col("has_open") == 0) & (F.col("_l.trip_end") < NOW))
    .select("vehicle_no", F.col("_l.trip_no").alias("prev_trip_no"), F.lit(None).cast("string").alias("next_trip_no"),
            F.col("_l.trip_end").alias("down_start"), NOW.alias("down_end"),
            F.lit(None).cast("double").alias("nav_maint_hrs"), F.lit("Ongoing").alias("stop_status"))
)
events = (
    ended.unionByName(ongoing)
    .filter(F.col("down_end") >= F.lit(FROM_DAY).cast("timestamp"))
    .withColumn("event_id", F.concat_ws("|", "vehicle_no", F.coalesce(F.col("next_trip_no"), F.lit("ONGOING"))))
    .withColumn("down_hrs", F.round(hours(F.col("down_start"), F.col("down_end")), 2))
).cache()

# -----------------------------------------------------------------------------
# 3. SPREAD TRIP AND DOWN HOURS OVER DAYS
# -----------------------------------------------------------------------------
def by_day(df, s, e, kind, key):
    """One row per (interval, WAT day) with the hours of the interval that fall in that day."""
    return (
        df.filter(F.col(e) > F.col(s))
        .select("vehicle_no", F.col(key).alias("ref"), F.col(s).alias("s"), F.col(e).alias("e"))
        .withColumn("day", F.explode(F.sequence(F.to_date("s"), F.to_date(F.col("e") - F.expr("INTERVAL 1 SECOND")))))
        .withColumn("_d0", F.col("day").cast("timestamp"))
        .withColumn("hrs", hours(F.greatest(F.col("s"), F.col("_d0")),
                                 F.least(F.col("e"), F.col("_d0") + F.expr("INTERVAL 1 DAY"))))
        .filter((F.col("hrs") > 0) & (F.col("day") >= F.lit(FROM_DAY).cast("date")))
        .select("vehicle_no", "day", "ref", "hrs", F.lit(kind).alias("kind"))
    )


pieces = by_day(trips, "eff_start", "trip_end", "trip", "trip_no").unionByName(
    by_day(events, "down_start", "down_end", "down", "event_id")).cache()

# grid: every day from the truck's first trip (or FROM_DAY) to today, or to its last trip if it left the fleet
span = (trips.groupBy("vehicle_no").agg(F.min("trip_start").alias("first"), F.max("trip_end").alias("last"))
        .join(fleet.select("vehicle_no", F.lit(1).alias("in_fleet")), "vehicle_no", "left")
        .withColumn("d_from", F.greatest(F.to_date("first"), F.lit(FROM_DAY).cast("date")))
        .withColumn("d_to", F.when(F.col("in_fleet") == 1, TODAY).otherwise(F.to_date("last")))
        .filter(F.col("d_to") >= F.col("d_from")))
grid = span.select("vehicle_no", "in_fleet", F.explode(F.sequence("d_from", "d_to")).alias("day"))

day_hrs = pieces.groupBy("vehicle_no", "day").agg(
    F.sum(F.when(F.col("kind") == "trip", F.col("hrs")).otherwise(0)).alias("trip_hrs"),
    F.sum(F.when(F.col("kind") == "down", F.col("hrs")).otherwise(0)).alias("down_hrs"),
    F.max(F.when(F.col("kind") == "down", F.col("ref"))).alias("event_id"),
)
starts = (trips.withColumn("day", F.to_date("trip_start")).groupBy("vehicle_no", "day")
          .agg(F.count("*").alias("trips_started")))
closes = (trips.filter(F.col("is_closed") == 1).withColumn("day", F.to_date("trip_close"))
          .groupBy("vehicle_no", "day").agg(F.count("*").alias("trips_closed")))

w_top = Window.partitionBy("vehicle_no", "day").orderBy(F.col("pings").desc(), F.col("address"))
gps_top_day = (gps_addr_src.withColumn("_r", F.row_number().over(w_top)).filter(F.col("_r") == 1)
               .select("vehicle_no", "day", F.col("address").alias("gps_main_stop_address")))
gps_day = gps_day_src.join(gps_top_day, ["vehicle_no", "day"], "left")


def place_reason(no_gps, moving, addr):
    """Reason text from GPS for time with no trip in NAV."""
    return (F.when(no_gps, F.lit("No GPS signal - reason not known"))
             .when(moving, F.lit("Moving with no trip in NAV - check for an unrecorded trip"))
             .when(addr.like(PLANT), F.lit("Parked at plant / yard (Jere North)"))
             .when(addr.like(NEAR_PLANT), F.lit("Near plant gate (Kagarko highway) - queue / waiting"))
             .when(addr.isNull(), F.lit("Stopped - address not known"))
             .otherwise(F.lit("Standing away from plant (see address) - likely breakdown / waiting on road")))


hours_in_day = F.when(F.col("day") == TODAY, hours(F.col("day").cast("timestamp"), NOW)).otherwise(F.lit(24.0))
daily = (
    grid.join(day_hrs, ["vehicle_no", "day"], "left")
    .join(starts, ["vehicle_no", "day"], "left").join(closes, ["vehicle_no", "day"], "left")
    .join(gps_day, ["vehicle_no", "day"], "left")
    .fillna({"trip_hrs": 0.0, "down_hrs": 0.0, "trips_started": 0, "trips_closed": 0,
             "gps_pings": 0, "gps_moving_pings": 0, "gps_stopped_pings": 0, "gps_plant_pings": 0})
    .withColumn("hours_in_day", F.round(hours_in_day, 2))
    .withColumn("trip_hrs", F.round("trip_hrs", 2))
    .withColumn("down_hrs", F.round("down_hrs", 2))
    .withColumn("no_record_hrs", F.round(F.greatest(F.lit(0.0), F.col("hours_in_day") - F.col("trip_hrs") - F.col("down_hrs")), 2))
    .withColumn("day_status",
                F.when(F.col("down_hrs") >= F.col("hours_in_day") - 0.01, F.lit("3 Down all day"))
                 .when(F.col("down_hrs") >= 2, F.lit("2 On trip, part day down"))
                 .when(F.col("trip_hrs") > 0, F.lit("1 On trip"))
                 .otherwise(F.lit("9 No record")))
    .withColumn("down_reason", F.when(F.col("down_hrs") >= 2, place_reason(
        F.col("gps_pings") == 0, F.col("gps_moving_pings") >= 12, F.col("gps_main_stop_address"))))
    .withColumn("month_start", F.trunc("day", "month"))
    .withColumn("fuel_type", F.when(F.col("vehicle_no").like("%_CNG"), F.lit("CNG")).otherwise(F.lit("Diesel")))
    .withColumn("in_fleet", F.coalesce(F.col("in_fleet"), F.lit(0)))
    .withColumn("_run_id", F.lit(run_id)).withColumn("_ingested_at", F.current_timestamp())
).cache()

# -----------------------------------------------------------------------------
# 4. STOP-LEVEL GPS EVIDENCE, MONTH SPLIT AND REASON
# -----------------------------------------------------------------------------
ev_days = daily.filter(F.col("event_id").isNotNull()).select("vehicle_no", "day", "event_id", "down_hrs",
                                                               "gps_pings", "gps_moving_pings", "gps_stopped_pings",
                                                               "gps_plant_pings", "month_start")
ev_gps = ev_days.groupBy("event_id").agg(
    F.count("*").alias("stop_days"),
    F.sum((F.col("gps_pings") > 0).cast("int")).alias("gps_days"),
    F.sum((F.col("gps_moving_pings") >= 12).cast("int")).alias("gps_moving_days"),
    F.sum("gps_stopped_pings").alias("_stopped"), F.sum("gps_plant_pings").alias("_plant"),
)
ev_month = (ev_days.groupBy("event_id", "month_start").agg(F.round(F.sum("down_hrs"), 0).alias("h"))
            .groupBy("event_id").agg(
                F.count("*").alias("months_spanned"),
                F.concat_ws(", ", F.sort_array(F.collect_list(F.concat(
                    F.date_format("month_start", "yyyy-MM"), F.lit(": "), F.col("h").cast("int").cast("string"), F.lit("h")
                )))).alias("hrs_by_month")))
ev_addr = (
    ev_days.select("event_id", "vehicle_no", "day")
    .join(gps_addr_src, ["vehicle_no", "day"])
    .groupBy("event_id", "address").agg(F.sum("pings").alias("p"))
    .withColumn("_r", F.row_number().over(Window.partitionBy("event_id").orderBy(F.col("p").desc(), F.col("address"))))
    .filter(F.col("_r") == 1).select("event_id", F.col("address").alias("gps_main_stop_address"))
)

stop_band = (F.when(F.col("down_hrs") < 2, F.lit("1 Under 2h (straight out)"))
              .when(F.col("down_hrs") < 12, F.lit("2 2-12h"))
              .when(F.col("down_hrs") < 24, F.lit("3 12-24h"))
              .when(F.col("down_hrs") < 72, F.lit("4 1-3 days"))
              .when(F.col("down_hrs") < 168, F.lit("5 3-7 days"))
              .otherwise(F.lit("6 Over 7 days (long stop)")))
moving_most = F.col("gps_moving_days") > 0.5 * F.col("gps_days")
events_out = (
    events.join(ev_gps, "event_id", "left").join(ev_month, "event_id", "left").join(ev_addr, "event_id", "left")
    .join(fleet, "vehicle_no", "left")
    .fillna({"stop_days": 0, "gps_days": 0, "gps_moving_days": 0, "_stopped": 0, "_plant": 0, "months_spanned": 1})
    .withColumn("stop_band", stop_band)
    .withColumn("is_long_stop", (F.col("down_hrs") >= 72).cast("int"))
    # parked for 90+ days: out of service (written off / waiting for decision), kept apart from working downtime
    .withColumn("is_out_of_service", (F.col("down_hrs") >= OUT_OF_SERVICE_HRS).cast("int"))
    .withColumn("gps_plant_share", F.round(F.col("_plant") / F.when(F.col("_stopped") > 0, F.col("_stopped")), 3))
    .withColumn("reason",
                F.when(F.col("down_hrs") < 2, F.lit("Quick turnaround (under 2h)"))
                 .otherwise(place_reason(F.col("gps_days") == 0, moving_most & (F.col("down_hrs") >= 24),
                                         F.col("gps_main_stop_address"))))
    .withColumn("nav_diff_hrs", F.round(F.col("nav_maint_hrs") - F.col("down_hrs"), 2))
    .withColumn("data_note", F.concat_ws("; ",
        F.when(F.col("stop_status") == "Ongoing",
               F.concat(F.lit("Still standing - NAV will book these hours on the next trip"),
                        F.when(F.col("blocked") == 1, F.concat(F.lit(" (truck BLOCKED in NAV: "),
                                                              F.coalesce(F.col("availability_note"), F.lit("no note")), F.lit(")"))))),
        F.when(F.col("months_spanned") > 1,
               F.concat(F.lit("Stop spans months: NAV books all hours in "),
                        F.date_format("down_end", "MMM-yy"), F.lit("; real split "), F.col("hrs_by_month"))),
        F.when(F.abs(F.col("nav_diff_hrs")) > 1,
               F.concat(F.lit("NAV maintenance hrs ("), F.col("nav_maint_hrs").cast("string"),
                        F.lit(") differ from trip times"))),
        F.when((F.col("gps_days") > 0) & (F.col("gps_days") < F.col("stop_days")),
               F.concat(F.lit("GPS missing on "), (F.col("stop_days") - F.col("gps_days")).cast("string"), F.lit(" day(s)")))))
    .withColumn("data_note", F.nullif(F.col("data_note"), F.lit("")))
    .withColumn("fuel_type", F.when(F.col("vehicle_no").like("%_CNG"), F.lit("CNG")).otherwise(F.lit("Diesel")))
    .drop("_stopped", "_plant", "blocked", "availability_note")
    .withColumn("_run_id", F.lit(run_id)).withColumn("_ingested_at", F.current_timestamp())
).cache()

daily = (daily.withColumnRenamed("event_id", "stop_event_id")
         .join(events_out.select(F.col("event_id").alias("stop_event_id"), "is_out_of_service",
                                 F.col("reason").alias("stop_reason")), "stop_event_id", "left")
         .withColumn("is_out_of_service", F.coalesce(F.col("is_out_of_service"), F.lit(0)))
         .withColumn("working_down_hrs", F.when(F.col("is_out_of_service") == 0, F.col("down_hrs")).otherwise(F.lit(0.0)))
         .withColumn("day_status", F.when((F.col("is_out_of_service") == 1) & (F.col("day_status") == "3 Down all day"),
                                          F.lit("4 Out of service (stop over 90 days)")).otherwise(F.col("day_status"))))

# -----------------------------------------------------------------------------
# 5. CHECKS (fail before writing)
# -----------------------------------------------------------------------------
n_ev = events_out.count()
n_ev_dist = events_out.select("event_id").distinct().count()
n_day = daily.count()
n_day_dist = daily.select("vehicle_no", "day").distinct().count()
over_day = daily.filter(F.col("trip_hrs") + F.col("down_hrs") > F.col("hours_in_day") + 0.02).count()
month_tot = daily.groupBy("vehicle_no", "month_start").agg(F.sum("down_hrs").alias("d"), F.sum("trip_hrs").alias("t"))
over_month = month_tot.filter(F.col("d") + F.col("t") > 744.05).count()
ev_hrs = events_out.filter(F.col("down_start") >= F.lit(FROM_DAY).cast("timestamp")).agg(F.sum("down_hrs")).first()[0] or 0
day_hrs_from = (pieces.filter(F.col("kind") == "down")
                .join(events_out.filter(F.col("down_start") >= F.lit(FROM_DAY).cast("timestamp"))
                      .select(F.col("event_id").alias("ref")), "ref")
                .agg(F.sum("hrs")).first()[0] or 0)
# NAV maintenance hours vs hours from trip times (approved trips with a previous trip)
cmp = events_out.filter(F.col("nav_maint_hrs").isNotNull() & (F.col("down_end") >= F.lit("2025-02-01").cast("timestamp")))
n_cmp = cmp.count()
n_match = cmp.filter(F.abs(F.col("nav_diff_hrs")) <= 0.1).count()

print(f"CHECK stops {n_ev:,} (distinct {n_ev_dist:,}) | daily rows {n_day:,} (distinct truck-days {n_day_dist:,})")
print(f"CHECK truck-days with trip+down > hours in day: {over_day} | truck-months over 744 h: {over_month}")
print(f"CHECK down hours: stops {ev_hrs:,.1f} = days {day_hrs_from:,.1f}")
print(f"CHECK NAV maintenance hrs = trip-time gap (±0.1h): {n_match:,} of {n_cmp:,}")
events_out.groupBy("reason").agg(F.count("*").alias("stops"), F.round(F.sum("down_hrs"), 0).alias("hrs")) \
    .orderBy(F.col("hrs").desc()).show(truncate=False)
events_out.filter(F.col("vehicle_no") == "TRK155ZY").orderBy("down_start") \
    .select("down_start", "down_end", "down_hrs", "nav_maint_hrs", "reason", "data_note").show(5, truncate=False)

errors = []
if n_ev != n_ev_dist:
    errors.append("event_id not unique")
if n_day != n_day_dist or n_day == 0:
    errors.append("truck-day not unique / empty")
if over_day:
    errors.append(f"{over_day} truck-days over 24 h")
if over_month:
    errors.append(f"{over_month} truck-months over 744 h")
if abs(ev_hrs - day_hrs_from) > 0.0001 * ev_hrs + 1:   # stop hours are rounded to 0.01 h each
    errors.append("daily down hours do not add up to stop hours")
if n_cmp and n_match / n_cmp < 0.9:
    errors.append(f"NAV maintenance hrs match trip times on only {n_match}/{n_cmp} stops")
if errors:
    print("❌ CHECKS FAILED:", "; ".join(errors))
    spark.stop()
    sys.exit(1)
print("✅ checks passed")

# -----------------------------------------------------------------------------
# 6. WRITE (one atomic commit per table, tagged with job + run_id)
# -----------------------------------------------------------------------------
if not WRITE:
    print("WRITE_TO_LAKEHOUSE=0 -> nothing written.")
    spark.stop()
    sys.exit(0)

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SCHEMA}")
for df, table in [(events_out, T_EVENTS), (daily, T_DAILY)]:
    (df.writeTo(table).using("iceberg")
       .tableProperty("format-version", "2")
       .tableProperty("write.parquet.compression-codec", "zstd")
       .option("snapshot-property.job", "logistics_truck_downtime")
       .option("snapshot-property.run_id", run_id)
       .createOrReplace())
    print(f"✅ {table}: {spark.table(table).count():,} rows")

spark.stop()
