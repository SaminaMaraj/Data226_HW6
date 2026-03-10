from __future__ import annotations

from datetime import datetime, timedelta
import os
import requests
import pandas as pd

from airflow import DAG
from airflow.models import Variable
from airflow.decorators import task
from airflow.operators.python import get_current_context
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


# -----------------------
# Helpers for incremental-by-logical-date
# -----------------------
def get_logical_date() -> str:
    context = get_current_context()
    return str(context["logical_date"])[:10]  # "YYYY-MM-DD"


def get_next_day(date_str: str) -> str:
    date_obj = datetime.strptime(date_str, "%Y-%m-%d")
    return (date_obj + timedelta(days=1)).strftime("%Y-%m-%d")


def return_snowflake_cursor(conn_id: str):
    hook = SnowflakeHook(snowflake_conn_id=conn_id)
    conn = hook.get_conn()
    return conn, conn.cursor()


# -----------------------
# Weather extract utilities
# -----------------------
def get_past_weather(start_date: str, end_date: str, latitude: float, longitude: float) -> pd.DataFrame:
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": start_date,
        "end_date": end_date,
        "daily": [
            "temperature_2m_max",
            "temperature_2m_min",
            "precipitation_sum",
            "weather_code",
        ],
        "timezone": "America/Los_Angeles",
    }
    response = requests.get(url, params=params, timeout=60)
    response.raise_for_status()
    data = response.json()

    df = pd.DataFrame(
        {
            "date": data["daily"]["time"],
            "temp_max": data["daily"]["temperature_2m_max"],
            "temp_min": data["daily"]["temperature_2m_min"],
            "precipitation": data["daily"]["precipitation_sum"],
            "weather_code": data["daily"]["weather_code"],
        }
    )
    df["date"] = pd.to_datetime(df["date"])
    return df


def save_weather_data(city: str, latitude: float, longitude: float, start_date: str, end_date: str, file_path: str) -> None:
    df = get_past_weather(start_date, end_date, latitude, longitude)
    df["city"] = city
    df.to_csv(file_path, index=False)


def populate_table_via_stage(cur, database: str, schema: str, table: str, file_path: str) -> None:
    """
    Load CSV into Snowflake using a temporary stage + COPY INTO.
    """
    stage_name = f"TEMP_STAGE_{table}"
    file_name = os.path.basename(file_path)

    # Ensure we are in the correct schema (stage will live here)
    cur.execute(f"USE SCHEMA {database}.{schema}")

    # Temp stage for this session
    cur.execute(f"CREATE TEMPORARY STAGE {stage_name}")

    # Upload local file into stage
    cur.execute(f"PUT file://{file_path} @{stage_name}")

    # Copy into table (schema.table is fine since we already USE SCHEMA)
    copy_query = f"""
    COPY INTO {schema}.{table}
    FROM @{stage_name}/{file_name}
    FILE_FORMAT = (
        TYPE = 'CSV'
        FIELD_OPTIONALLY_ENCLOSED_BY = '"'
        SKIP_HEADER = 1
    )
    """
    cur.execute(copy_query)


# -----------------------
# Tasks
# -----------------------
@task
def extract(city: str, longitude: float, latitude: float) -> str:
    date_to_fetch = get_logical_date()
    next_day = get_next_day(date_to_fetch)

    file_path = f"/tmp/{city}_{date_to_fetch}.csv"
    save_weather_data(city, latitude, longitude, date_to_fetch, next_day, file_path)
    return file_path


@task
def load(file_path: str, database: str, schema: str, target_table: str) -> None:
    date_to_fetch = get_logical_date()
    next_day = get_next_day(date_to_fetch)

    print(f"========= Incremental update for {date_to_fetch} (next day {next_day}) ==========")

    # IMPORTANT: set this to your Airflow Snowflake connection id
    # If your connection is named "snowflake_con" (TA template), change it here.
    conn, cur = return_snowflake_cursor("snowflake_con")

    try:
        cur.execute("BEGIN;")

        # Create table if missing (fully qualified)
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {database}.{schema}.{target_table} (
                date DATE,
                temp_max FLOAT,
                temp_min FLOAT,
                precipitation FLOAT,
                weather_code VARCHAR,
                city VARCHAR
            )
            """
        )

        # Incremental logic: remove only the day we are refreshing, then reload it
        cur.execute(
            f"""
            DELETE FROM {database}.{schema}.{target_table}
            WHERE date >= '{date_to_fetch}'
              AND date <  '{next_day}'
            """
        )

        # Load this day’s CSV into Snowflake
        populate_table_via_stage(cur, database, schema, target_table, file_path)

        cur.execute("COMMIT;")
        print("========= COMMIT complete ==========")

    except Exception as e:
        cur.execute("ROLLBACK;")
        print("========= ROLLBACK due to error ==========")
        print(e)
        raise
    finally:
        try:
            cur.close()
        finally:
            conn.close()


# -----------------------
# DAG definition (HW6 required settings)
# -----------------------
with DAG(
    dag_id="weather_ETL_incremental",               # REQUIRED: _incremental suffix
    start_date=datetime(2026, 2, 28),               # REQUIRED
    catchup=False,                                  # REQUIRED
    tags=["ETL"],
    schedule="30 3 * * *",
    max_active_runs=1,
) as dag:

    # REQUIRED: pull from Airflow Variables (your HW5 uses "latitude"/"longitude")
    LATITUDE = float(Variable.get("latitude"))
    LONGITUDE = float(Variable.get("longitude"))

    # Set to your city (or any label you want)
    CITY = "Georgetown"

    # Use your HW5 DB if your class expects it
    database = "USER_DB_DOG"
    schema = "RAW"
    target_table = "WEATHER_DATA_HW6"   # choose a new HW6 table name

    fp = extract(CITY, LONGITUDE, LATITUDE)
    load(fp, database, schema, target_table)