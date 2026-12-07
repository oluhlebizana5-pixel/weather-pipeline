"""Dagster definitions: orchestrates ingestion -> dbt models -> tests, on a daily schedule."""
from datetime import date, timedelta
from pathlib import Path

import dagster as dg
import duckdb
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from ingestion.fetch_weather import fetch, load_cities, save, to_dataframe

# ---------- dbt project setup ----------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DBT_DIR = PROJECT_ROOT / "dbt_project"

dbt_project = DbtProject(project_dir=DBT_DIR, profiles_dir=DBT_DIR)
dbt_project.prepare_if_dev()


# ---------- 1. Ingestion asset ----------
@dg.asset(
    key_prefix="raw",
    name="weather_hourly",
    group_name="ingestion",
    description="Hourly weather from the Open-Meteo API, saved as partitioned Parquet.",
)
def raw_weather_hourly(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    end = date.today() - timedelta(days=6)  # archive API lags a few days
    start = end - timedelta(days=6)
    total_rows = 0
    for city in load_cities():
        df = to_dataframe(fetch(city, start, end), city)
        save(df, city["name"])
        total_rows += len(df)
        context.log.info(f"{city['name']}: {len(df)} rows")
    return dg.MaterializeResult(
        metadata={"rows_loaded": total_rows, "start_date": str(start), "end_date": str(end)}
    )


# ---------- 2. Data quality check on the raw data ----------
@dg.asset_check(asset=dg.AssetKey(["raw", "weather_hourly"]))
def all_cities_present() -> dg.AssetCheckResult:
    """Fails if any city in the config has no data at all."""
    expected = {c["name"] for c in load_cities()}
    found = {
        row[0]
        for row in duckdb.sql(
            "select distinct city from read_parquet('data/raw/weather/*/*.parquet')"
        ).fetchall()
    }
    missing = sorted(expected - found)
    return dg.AssetCheckResult(
        passed=not missing,
        metadata={"missing_cities": ", ".join(missing) or "none"},
    )


# ---------- 3. dbt models (each dbt test becomes a Dagster check) ----------
@dbt_assets(manifest=dbt_project.manifest_path)
def weather_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


# ---------- 4. Job + daily schedule ----------
daily_job = dg.define_asset_job("daily_weather_job", selection=dg.AssetSelection.all())

daily_schedule = dg.ScheduleDefinition(
    job=daily_job,
    cron_schedule="0 6 * * *",  # every day at 06:00
    execution_timezone="UTC",
)


# ---------- Put it all together ----------
defs = dg.Definitions(
    assets=[raw_weather_hourly, weather_dbt_assets],
    asset_checks=[all_cities_present],
    jobs=[daily_job],
    schedules=[daily_schedule],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)