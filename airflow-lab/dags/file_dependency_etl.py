"""
Phase 1 - sensors, trigger rules and a "force run" switch.

Idea: for each day, a SET of files must arrive before the transformation starts.

    incoming/<YYYY-MM-DD>/orders.csv
    incoming/<YYYY-MM-DD>/customers.csv
    incoming/<YYYY-MM-DD>/products.csv

Graph:
    get_process_date --> wait_for_orders ----\
                     --> wait_for_customers --+--> transform_and_load --> finalize
                     --> wait_for_products ---/
                                  \--(a sensor failed/timed out)--> report_missing

How the file names are known:
  * the day  = the run's data interval start (or the `target_date` param)
  * the files = EXPECTED_FILES below (the "contract" for each day)

Force run: trigger manually with force_run=true. Sensors stop waiting and the
transform processes whatever exists; missing files are logged as MISSING.
"""
from __future__ import annotations

import csv
import datetime as dt
import logging
import time
from pathlib import Path

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

log = logging.getLogger(__name__)

CONN_ID = "warehouse_pg"
INCOMING = Path("/opt/airflow/data/incoming")   # mounted from ./data on your machine
EXPECTED_FILES = ["orders", "customers", "products"]   # -> orders.csv, ...
SETTLE_SECONDS = 5        # ignore files modified in the last N seconds (still being written)
WAIT_TIMEOUT = 6 * 60 * 60  # give up waiting after 6 hours


@dag(
    dag_id="file_dependency_etl",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": dt.timedelta(seconds=30)},
    params={
        "force_run": Param(False, type="boolean",
                           description="Skip waiting; process only the files that exist."),
        "target_date": Param("", type="string",
                             description="Optional YYYY-MM-DD. Empty = use the run's data interval."),
    },
    tags=["phase1", "sensors", "trigger-rules"],
)
def file_dependency_etl():

    @task
    def get_process_date() -> str:
        ctx = get_current_context()
        override = (ctx["params"].get("target_date") or "").strip()
        if override:
            return pendulum.parse(override).strftime("%Y-%m-%d")   # validates the format
        start = ctx.get("data_interval_start") or ctx.get("logical_date")
        if start is None:   # manual run without a logical date: default to yesterday
            start = pendulum.now("UTC").subtract(days=1)
        return start.strftime("%Y-%m-%d")

    @task
    def create_table():
        PostgresHook(postgres_conn_id=CONN_ID).run(
            """
            CREATE TABLE IF NOT EXISTS file_ingest_log (
                obs_date      DATE        NOT NULL,
                file_name     TEXT        NOT NULL,
                status        TEXT        NOT NULL,      -- PROCESSED | MISSING
                row_count     INTEGER     NOT NULL,
                forced        BOOLEAN     NOT NULL,
                processed_at  TIMESTAMPTZ DEFAULT now(),
                PRIMARY KEY (obs_date, file_name)
            );
            """
        )

    # One sensor per file, so the graph shows exactly which file is blocking the run.
    # mode="reschedule" frees the worker slot between checks (important for long waits).
    @task.sensor(poke_interval=30, timeout=WAIT_TIMEOUT, mode="reschedule")
    def wait_for_file(day: str, filename: str) -> bool:
        if get_current_context()["params"].get("force_run"):
            log.info("force_run=True -> not waiting for %s", filename)
            return True
        path = INCOMING / day / filename
        if not path.exists():
            log.info("Not here yet: %s", path)
            return False
        st = path.stat()
        if st.st_size == 0 or time.time() - st.st_mtime < SETTLE_SECONDS:
            log.info("%s exists but looks incomplete (empty or still being written)", path)
            return False
        log.info("Found %s (%d bytes)", path, st.st_size)
        return True

    @task
    def transform_and_load(day: str) -> int:
        forced = bool(get_current_context()["params"].get("force_run"))
        rows, missing = [], []
        for name in EXPECTED_FILES:
            path = INCOMING / day / f"{name}.csv"
            if path.exists():
                with path.open(newline="") as f:
                    count = max(sum(1 for _ in csv.reader(f)) - 1, 0)   # minus header
                rows.append((day, name, "PROCESSED", count, forced))
            else:
                missing.append(name)
                rows.append((day, name, "MISSING", 0, forced))

        if missing and not forced:
            raise RuntimeError(f"Files vanished after the sensors passed: {missing}")

        # Upsert -> re-running the same day overwrites instead of duplicating.
        PostgresHook(postgres_conn_id=CONN_ID).insert_rows(
            table="file_ingest_log",
            rows=rows,
            target_fields=["obs_date", "file_name", "status", "row_count", "forced"],
            replace=True,
            replace_index=["obs_date", "file_name"],
        )
        log.info("Loaded %d file records for %s (forced=%s, missing=%s)", len(rows), day, forced, missing)
        return len(rows)

    # trigger_rule="one_failed": runs ONLY when a sensor failed/timed out.
    @task(trigger_rule="one_failed", retries=0)
    def report_missing(day: str):
        missing = [n for n in EXPECTED_FILES if not (INCOMING / day / f"{n}.csv").exists()]
        log.error("ALERT: files for %s did not arrive in time: %s", day, missing)
        # In real life: send Slack/email/PagerDuty here.
        raise RuntimeError(f"Missing files for {day}: {missing}")   # keep the run marked as FAILED

    # trigger_rule="all_done": runs no matter what happened upstream (cleanup/audit style).
    @task(trigger_rule="all_done")
    def finalize(day: str):
        log.info("Run for %s finished (success or not). Cleanup/audit goes here.", day)

    day = get_process_date()
    table = create_table()
    sensors = [
        wait_for_file.override(task_id=f"wait_for_{name}")(day=day, filename=f"{name}.csv")
        for name in EXPECTED_FILES
    ]
    loaded = transform_and_load(day)

    sensors >> loaded          # default trigger rule all_success: ALL files must be present
    table >> loaded
    sensors >> report_missing(day)
    loaded >> finalize(day)


file_dependency_etl()