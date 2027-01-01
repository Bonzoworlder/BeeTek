"""BeeTek hospital shift costing. Copy this single file to Airflow's dags folder."""
from datetime import datetime, timezone

from airflow.sdk import dag, task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


def connection():
    return SnowflakeHook(snowflake_conn_id="aby_cost_sf")


@dag(
    dag_id="beetek_etl",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["beetek", "snowflake", "etl"],
)
def beetek_etl():
    @task
    def extract_shifts():
        return connection().get_records("""
            SELECT $1 AS shift_id, $2 AS hospital, $3 AS hours
            FROM @ABY_S3_LAB.PUBLIC.LANDING/shifts.csv
        """)

    @task
    def extract_rates():
        return connection().get_records("""
            SELECT $1 AS hospital, $2 AS hourly_rate
            FROM @ABY_S3_LAB.PUBLIC.GCS_RATES/rates.csv
        """)

    @task
    def transform_data(shifts, rates):
        # This small sample uses whole hours and whole CAD per hour.
        rate_dict = dict(rates)
        if len(rate_dict) != len(rates):
            raise ValueError("Duplicate hospital rate")
        if not shifts:
            raise ValueError("No shifts to load")

        rows = []
        seen = set()
        for shift_id, hospital, hours in shifts:
            shift_id = int(shift_id)
            if shift_id in seen:
                raise ValueError(f"Duplicate shift ID {shift_id}")
            seen.add(shift_id)
            if not hospital or hospital not in rate_dict:
                raise ValueError(f"Missing hospital or rate for shift {shift_id}")
            hours = int(hours)
            rate = int(rate_dict[hospital])
            if hours <= 0 or rate <= 0:
                raise ValueError(f"Nonpositive hours or rate for shift {shift_id}")
            rows.append((shift_id, hospital, hours, rate, hours * rate))
        return rows

    @task
    def load_to_snowflake(transformed_data):
        # Only the number of placeholders varies. Bind all actual values separately.
        placeholders = ", ".join(["(%s, %s, %s, %s, %s)"] * len(transformed_data))
        params = tuple(value for row in transformed_data for value in row)
        merge_sql = f"""
            MERGE INTO ABY_S3_LAB.PUBLIC.SHIFT_COSTS AS target
            USING (
                SELECT column1 AS shift_id, column2 AS hospital,
                       column3 AS hours, column4 AS hourly_rate, column5 AS total_cost
                FROM VALUES {placeholders}
            ) AS source
            ON target.shift_id = source.shift_id
            WHEN MATCHED THEN UPDATE SET
                hospital = source.hospital, hours = source.hours,
                hourly_rate = source.hourly_rate, total_cost = source.total_cost
            WHEN NOT MATCHED THEN INSERT
                (shift_id, hospital, hours, hourly_rate, total_cost)
            VALUES
                (source.shift_id, source.hospital, source.hours,
                 source.hourly_rate, source.total_cost)
        """
        connection().run(merge_sql, parameters=params, autocommit=True)
        return len(transformed_data)

    shifts = extract_shifts()
    rates = extract_rates()
    transformed_data = transform_data(shifts, rates)
    load_to_snowflake(transformed_data)


beetek_etl()
