"""Unit tests for the ingestion code. They use fake data, so no internet is needed."""
import pandas as pd

import ingestion.fetch_weather as fw
from ingestion.fetch_weather import save, to_dataframe

SAMPLE_PAYLOAD = {
    "hourly": {
        "time": ["2025-01-01T00:00", "2025-01-01T01:00", "2025-01-02T00:00"],
        "temperature_2m": [10.0, 11.0, 12.0],
        "relative_humidity_2m": [80, 82, 85],
        "precipitation": [0.0, 0.2, 0.0],
        "wind_speed_10m": [5.0, 6.0, 7.0],
    }
}
CITY = {"name": "Test City", "lat": 1.0, "lon": 2.0}


def test_to_dataframe_adds_city_columns():
    df = to_dataframe(SAMPLE_PAYLOAD, CITY)
    assert len(df) == 3
    assert (df["city"] == "Test City").all()
    assert {"latitude", "longitude", "ingested_at"} <= set(df.columns)


def test_save_writes_one_file_per_day(tmp_path, monkeypatch):
    monkeypatch.setattr(fw, "RAW_DIR", tmp_path)
    df = to_dataframe(SAMPLE_PAYLOAD, CITY)
    assert save(df, "Test City") == 2
    assert (tmp_path / "date=2025-01-01" / "test_city.parquet").exists()
    assert (tmp_path / "date=2025-01-02" / "test_city.parquet").exists()


def test_save_is_idempotent(tmp_path, monkeypatch):
    """Running the same load twice must not create duplicate rows."""
    monkeypatch.setattr(fw, "RAW_DIR", tmp_path)
    df = to_dataframe(SAMPLE_PAYLOAD, CITY)
    save(df, "Test City")
    save(df, "Test City")
    files = list(tmp_path.rglob("*.parquet"))
    assert len(files) == 2
    assert sum(len(pd.read_parquet(f)) for f in files) == 3