# 🌦️ Weather Data Pipeline

![CI](https://github.com/oluhlebizana5-pixel/weather-pipeline/actions/workflows/ci.yml/badge.svg)

An end-to-end batch data pipeline that ingests hourly weather data for cities around the world, transforms it into analytics-ready tables, enforces data quality, and runs automatically on a daily schedule.

![Dashboard](docs/dashboard.png)

## 🏗️ Architecture

```
Open-Meteo API
      │  Python ingestion (retries, idempotent writes)
      ▼
Raw Parquet files (partitioned by date)
      │  dbt staging
      ▼
stg_weather_hourly
      │  dbt marts (star schema)
      ▼
dim_city  +  fct_daily_weather   ──►  Streamlit dashboard
```

Everything is orchestrated by **Dagster**, with a daily schedule and data quality checks.

![Lineage](docs/lineage.png)

## 🧰 Tech stack

| Layer | Tool |
|---|---|
| Ingestion | Python (requests, pandas) |
| Storage | Parquet + DuckDB |
| Transformation | dbt |
| Orchestration | Dagster |
| Data quality | dbt tests + Dagster asset checks |
| Dashboard | Streamlit |
| Testing & CI | pytest + GitHub Actions |

## ✨ Key features

- **Idempotent ingestion:** re-running a load overwrites one file per city per day, so there are never duplicates (proven by a unit test).
- **Retries with exponential backoff** for unreliable API calls.
- **Date-partitioned storage** that makes backfills and reprocessing easy.
- **Star schema** with a fact table (`fct_daily_weather`) and a dimension table (`dim_city`).
- **Data quality checks:** uniqueness, not-null, accepted values, referential integrity, a custom range test for impossible temperatures, and a check that every configured city has data.
- **Asset-based orchestration** in Dagster, with lineage, run metadata and a daily schedule.
- **CI pipeline** that runs unit tests, loads real sample data and builds every dbt model on each push.

## 🚀 How to run it

```bash
# 1. Clone and install
git clone https://github.com/oluhlebizana5-pixel/weather-pipeline.git
cd weather-pipeline
python -m venv .venv
.venv\Scripts\activate        # Mac/Linux: source .venv/bin/activate
pip install -r requirements.txt

# 2. Load data (example: all of 2025)
python ingestion/fetch_weather.py --start 2025-01-01 --end 2025-12-31

# 3. Build the models and run the tests
cd dbt_project && dbt build && cd ..

# 4. Explore the dashboard
streamlit run dashboard/app.py

# 5. (Optional) Run the orchestrator
dagster dev -f orchestration/definitions.py -d .
```

To add a city, edit `config/cities.yaml`; no code changes are needed.

## 📁 Project structure

```
├── config/          # cities to ingest
├── ingestion/       # Python API client + loader
├── dbt_project/     # staging + mart models, tests
├── orchestration/   # Dagster assets, checks, schedule
├── dashboard/       # Streamlit app
├── tests/           # pytest unit tests
└── .github/workflows/ci.yml
```

## 🔭 What I'd do at scale

- Swap local Parquet for **S3 + Apache Iceberg**, and DuckDB for **Snowflake or BigQuery**.
- Make dbt models **incremental** so only new days are processed.
- Deploy Dagster to the cloud so the schedule runs 24/7, with **alerts** on failed checks.
- Manage the infrastructure with **Terraform**.

## 👤 Author

**Oluhle Bizana** · [GitHub](https://github.com/oluhlebizana5-pixel) · 