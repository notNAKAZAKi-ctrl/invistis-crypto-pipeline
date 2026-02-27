from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
import os

FRED_API_KEY = "704fdac2c75a836581cb74008d766882"

SERIES_LIST = {
    "DFF": "Federal Funds Rate",
    "CPIAUCSL": "Consumer Price Index",
    "UNRATE": "Unemployment Rate",
    "GDP": "Gross Domestic Product",
    "PCE": "Personal Consumption Expenditures",
    "M2SL": "M2 Money Stock",
    "PAYEMS": "All Employees, Total Nonfarm",
    "INDPRO": "Industrial Production Index",
    "FEDFUNDS": "Effective Federal Funds Rate",
    "TB3MS": "3-Month Treasury Bill Rate"
}

START_DATE = "2026-01-01"
DATA_LAKE_PATH = "/home/amine/Desktop/crypto_pipeline/data_lake/fred"

def fetch_fred_series(series_id, series_name, start_date):
    url = "https://api.stlouisfed.org/fred/series/observations"
    params = {
        "series_id": series_id,
        "api_key": FRED_API_KEY,
        "file_type": "json",
        "observation_start": start_date
    }
    response = requests.get(url, params=params)
    data = response.json()
    observations = data.get("observations", [])
    if not observations:
        print(f"No data for {series_id}")
        return pd.DataFrame(columns=["series_id", "series_name", "date", "value"])
    df = pd.DataFrame(observations)
    df["date"] = pd.to_datetime(df["date"])
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df["series_id"] = series_id
    df["series_name"] = series_name
    return df[["series_id", "series_name", "date", "value"]]

def ingest_fred_to_datalake():
    all_data = pd.concat(
        [fetch_fred_series(k, v, START_DATE) for k, v in SERIES_LIST.items()],
        ignore_index=True
    )
    os.makedirs(DATA_LAKE_PATH, exist_ok=True)
    today = datetime.utcnow().strftime("%Y-%m-%d")
    output_path = f"{DATA_LAKE_PATH}/fred_indicators_{today}.csv"
    all_data.to_csv(output_path, index=False)
    print(f"✅ FRED data saved: {output_path}")
    print(f"✅ Total rows: {len(all_data)}")

default_args = {
    "owner": "invistis",
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
}

with DAG(
    dag_id="fred_daily_ingestion",
    default_args=default_args,
    description="Daily FRED macro indicators ingestion to Data Lake",
    schedule="@daily",
    start_date=datetime(2026, 2, 27),
    catchup=False,
    tags=["invistis", "batch", "fred"]
) as dag:

    ingest_task = PythonOperator(
        task_id="ingest_fred_to_datalake",
        python_callable=ingest_fred_to_datalake
    )

    ingest_task
