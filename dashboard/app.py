"""Streamlit dashboard for the weather pipeline's dbt mart tables."""
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

DB_PATH = Path(__file__).resolve().parent.parent / "data" / "weather.duckdb"

st.set_page_config(page_title="Weather Pipeline Dashboard", page_icon="🌦️", layout="wide")
st.title("🌦️ Global Weather Dashboard")
st.caption("Data from the Open-Meteo API · Ingested with Python · Modelled with dbt · Orchestrated with Dagster")


@st.cache_data(ttl=600)
def load_daily() -> pd.DataFrame:
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        df = con.execute("""
            select d.*, c.hemisphere
            from fct_daily_weather d
            join dim_city c using (city)
            order by observed_date
        """).df()
    df["observed_date"] = pd.to_datetime(df["observed_date"]).dt.date
    return df


if not DB_PATH.exists():
    st.error("Database not found. Run the pipeline first (dbt build or Dagster).")
    st.stop()

daily = load_daily()

# ---------- Sidebar filters ----------
st.sidebar.header("Filters")
cities = sorted(daily["city"].unique())
selected = st.sidebar.multiselect("Cities", cities, default=cities)

min_date, max_date = daily["observed_date"].min(), daily["observed_date"].max()
date_range = st.sidebar.date_input(
    "Date range", (min_date, max_date), min_value=min_date, max_value=max_date
)
start, end = (date_range if len(date_range) == 2 else (date_range[0], date_range[0]))

f = daily[
    daily["city"].isin(selected)
    & (daily["observed_date"] >= start)
    & (daily["observed_date"] <= end)
]

if f.empty:
    st.warning("No data for these filters.")
    st.stop()

# ---------- Headline numbers ----------
hot = f.loc[f["max_temp_c"].idxmax()]
cold = f.loc[f["min_temp_c"].idxmin()]
wet = f.loc[f["total_precip_mm"].idxmax()]
windy = f.loc[f["max_wind_kmh"].idxmax()]

c1, c2, c3, c4 = st.columns(4)
c1.metric("🔥 Hottest", f"{hot['max_temp_c']} °C")
c1.caption(f"{hot['city']}, {hot['observed_date']}")
c2.metric("❄️ Coldest", f"{cold['min_temp_c']} °C")
c2.caption(f"{cold['city']}, {cold['observed_date']}")
c3.metric("🌧️ Wettest day", f"{wet['total_precip_mm']} mm")
c3.caption(f"{wet['city']}, {wet['observed_date']}")
c4.metric("💨 Windiest", f"{windy['max_wind_kmh']} km/h")
c4.caption(f"{windy['city']}, {windy['observed_date']}")

# ---------- Charts ----------
st.subheader("Average daily temperature (°C)")
st.line_chart(f.pivot_table(index="observed_date", columns="city", values="avg_temp_c"))

left, right = st.columns(2)
with left:
    st.subheader("Total rainfall by city (mm)")
    st.bar_chart(f.groupby("city")["total_precip_mm"].sum().sort_values(ascending=False))
with right:
    st.subheader("Average temperature by city (°C)")
    st.bar_chart(f.groupby("city")["avg_temp_c"].mean().round(1).sort_values(ascending=False))

# ---------- Raw table ----------
with st.expander("See the daily data"):
    st.dataframe(f, hide_index=True)