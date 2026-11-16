"""
Phase 1 project: idempotent daily weather ETL.

API:       Open-Meteo (free, no API key)
Pattern:   create_table -> extract (mapped per city) -> transform (mapped) -> load (upsert)
Key ideas: data intervals, retries, dynamic task mapping, idempotent upsert.
"""
from __future__ import annotations

import datetime as dt

import pendulum
import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

API_URL = "https://api.open-meteo.com/v1/forecast"
CONN_ID = "warehouse_pg"

CITIES = [
    {"name": "Delhi", "lat": 28.61, "lon": 77.21},
    {"name": "Mumbai", "lat": 19.08, "lon": 72.88},
    {"name": "Bengaluru", "lat": 12.97, "lon": 77.59},
]


@dag(
    dag_id="weather_etl",
    # Runs at 00:00 UTC. Each run covers the PREVIOUS day (its data interval).
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,          # don't auto-run every missed day; we backfill on purpose
    max_active_runs=1,      # one day at a time, keeps the lab simple
    default_args={"retries": 2, "retry_delay": dt.timedelta(seconds=30)},
    tags=["phase1", "etl", "weather"],
)
def weather_etl():
    @task
    def create_table():
        PostgresHook(postgres_conn_id=CONN_ID).run(
            """
            CREATE TABLE IF NOT EXISTS daily_weather (
                obs_date    DATE        NOT NULL,
                city        TEXT        NOT NULL,
                temp_max_c  REAL,
                temp_min_c  REAL,
                precip_mm   REAL,
                loaded_at   TIMESTAMPTZ DEFAULT now(),
                PRIMARY KEY (obs_date, city)
            );
            """
        )

    @task(retries=3)
    def extract(city: dict) -> dict:
        # The day this run is responsible for = start of its data interval.
        ctx = get_current_context()
        day = ctx["data_interval_start"].strftime("%Y-%m-%d")

        resp = requests.get(
            API_URL,
            params={
                "latitude": city["lat"],
                "longitude": city["lon"],
                "start_date": day,
                "end_date": day,
                "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum",
                "timezone": "UTC",
            },
            timeout=30,
        )
        resp.raise_for_status()
        return {"city": city["name"], "day": day, "daily": resp.json()["daily"]}

    @task
    def transform(raw: dict) -> dict:
        d = raw["daily"]
        row = {
            "obs_date": raw["day"],
            "city": raw["city"],
            "temp_max_c": d["temperature_2m_max"][0],
            "temp_min_c": d["temperature_2m_min"][0],
            "precip_mm": d["precipitation_sum"][0],
        }
        # Basic data-quality gate: fail (and retry) instead of loading nulls.
        if any(v is None for v in row.values()):
            raise ValueError(f"Incomplete data for {raw['city']} on {raw['day']}: {row}")
        return row

    @task
    def load(rows) -> int:
        fields = ["obs_date", "city", "temp_max_c", "temp_min_c", "precip_mm"]
        values = [tuple(r[f] for f in fields) for r in rows]
        # Upsert on (obs_date, city): re-running a day overwrites, never duplicates.
        PostgresHook(postgres_conn_id=CONN_ID).insert_rows(
            table="daily_weather",
            rows=values,
            target_fields=fields,
            replace=True,
            replace_index=["obs_date", "city"],
        )
        return len(values)

    table = create_table()
    raw = extract.expand(city=CITIES)          # one task instance per city
    clean = transform.expand(raw=raw)
    table >> load(clean)


weather_etl()