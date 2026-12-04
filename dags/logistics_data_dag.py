"""Every 3 h (UTC 0:30, 3:30, ...): closed trips (incremental MERGE) -> active trips -> vehicle master ->
Koyla vehicles / payload limits + tyre module, trip vendor / driver ids and truck downtime per day (full rebuilds, in parallel)."""
from airflow.sdk import DAG
import os
import pendulum

from lakehouse_spark import LakehouseSparkOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2024, 1, 1, tz="UTC"),
}

with DAG(
    'logistics-incremental-data-v1',
    is_paused_upon_creation=False,
    default_args=default_args,
    description='Logistics -> lakehouse.logistics.raw_data / active_trips / vehicle_master / tyre_module / trip_vendor_driver + lakehouse.koyla.koyla_*, every 3 hrs',
    schedule='30 */3 * * *',
    catchup=False,
    max_active_runs=1,   # one run at a time: parallel runs MERGE/overwrite the same Iceberg tables and conflict
    tags=['lakehouse'],
    template_searchpath=[os.path.dirname(__file__)],
) as dag:
    logistics_closed_trip = LakehouseSparkOperator(
        task_id='extract_logistics_incremental_data',
        application_file="spark_lakehouse_template.yaml",
        params={
            'app_name': 'spark-logistics-incremental-data',
            'script': 'logistics_data.py',
            'min_executors': 1,
            'max_executors': 1,
        },
    )

    logistics_current_trip = LakehouseSparkOperator(
        task_id='extract_logistics_open_trip',
        application_file="spark_lakehouse_template.yaml",
        params={
            'app_name': 'spark-logistics-open-trip-data',
            'script': 'logistics_live_data.py',
            'min_executors': 1,
            'max_executors': 1,
        },
    )

    logistics_vehicle_master = LakehouseSparkOperator(
        task_id='extract_vehicle_master',
        application_file="spark_lakehouse_template.yaml",
        params={
            'app_name': 'spark-logistics-vehicle-master-data',
            'script': 'logistics_vehicle_data.py',
            'min_executors': 1,
            'max_executors': 1,
        },
    )

    # lakehouse.koyla.koyla_vehicles, lakehouse.koyla.koyla_limit, lakehouse.logistics.tyre_module
    logistics_vehicle_tyre = LakehouseSparkOperator(
        task_id='extract_vehicle_tyre_masters',
        application_file="spark_lakehouse_template.yaml",
        params={
            'app_name': 'spark-logistics-vehicle-tyre',
            'script': 'logistics_vehicle_tyre_lakehouse.py',
            'min_executors': 1,
            'max_executors': 1,
        },
    )

    # lakehouse.logistics.trip_vendor_driver, truck_vendor, driver_vendor (Logistics Command Center vendor / driver tabs)
    logistics_vendor_driver = LakehouseSparkOperator(
        task_id='extract_vendor_driver',
        application_file="spark_lakehouse_template.yaml",
        params={
            'app_name': 'spark-logistics-vendor-driver',
            'script': 'logistics_vendor_driver.py',
            'min_executors': 1,
            'max_executors': 1,
        },
    )

    # lakehouse.logistics.truck_downtime_events, truck_daily_status (downtime per stop / per day, GPS reason)
    logistics_truck_downtime = LakehouseSparkOperator(
        task_id='extract_truck_downtime',
        application_file="spark_lakehouse_template.yaml",
        params={
            'app_name': 'spark-logistics-truck-downtime',
            'script': 'logistics_truck_downtime.py',
            'min_executors': 1,
            'max_executors': 1,
        },
    )

    logistics_closed_trip >> logistics_current_trip >> logistics_vehicle_master >> [logistics_vehicle_tyre, logistics_vendor_driver, logistics_truck_downtime]
