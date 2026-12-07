"""Fetch hourly historical weather from Open-Meteo and save as partitioned Parquet."""
import argparse
import logging
import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import requests
import yaml

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
HOURLY_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]
RAW_DIR = Path("data/raw/weather")
CONFIG_PATH = Path("config/cities.yaml")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)


def load_cities() -> list[dict]:
    with open(CONFIG_PATH) as f:
        return yaml.safe_load(f)["cities"]


def fetch(city: dict, start: date, end: date, retries: int = 3) -> dict:
    """Call the API with retries and exponential backoff."""
    params = {
        "latitude": city["lat"],
        "longitude": city["lon"],
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": ",".join(HOURLY_VARS),
        "timezone": "UTC",
    }
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(ARCHIVE_URL, params=params, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as e:
            log.warning("Attempt %d failed for %s: %s", attempt, city["name"], e)
            if attempt == retries:
                raise
            time.sleep(2 ** attempt)


def to_dataframe(payload: dict, city: dict) -> pd.DataFrame:
    df = pd.DataFrame(payload["hourly"])
    df["time"] = pd.to_datetime(df["time"])
    df["city"] = city["name"]
    df["latitude"] = city["lat"]
    df["longitude"] = city["lon"]
    df["ingested_at"] = pd.Timestamp.now(tz="UTC")
    return df


def save(df: pd.DataFrame, city_name: str) -> int:
    """Write one file per city per day. Re-running overwrites, so it's idempotent."""
    slug = city_name.lower().replace(" ", "_")
    files = 0
    for day, part in df.groupby(df["time"].dt.date):
        out_dir = RAW_DIR / f"date={day}"
        out_dir.mkdir(parents=True, exist_ok=True)
        part.to_parquet(out_dir / f"{slug}.parquet", index=False)
        files += 1
    return files


def main():
    default_end = date.today() - timedelta(days=6)
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", type=date.fromisoformat, default=default_end - timedelta(days=6))
    parser.add_argument("--end", type=date.fromisoformat, default=default_end)
    args = parser.parse_args()

    log.info("Fetching %s to %s", args.start, args.end)
    for city in load_cities():
        payload = fetch(city, args.start, args.end)
        df = to_dataframe(payload, city)
        n = save(df, city["name"])
        log.info("%s: %d rows, %d daily files", city["name"], len(df), n)
        time.sleep(1)


if __name__ == "__main__":
    main()