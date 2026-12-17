
from datetime import datetime
import os

import pandas as pd
import yfinance as yf
import psycopg2
import pendulum

from psycopg2.extras import execute_values
from airflow import DAG
from airflow.operators.python import PythonOperator


# ==========================================
# 1. DATABASE CONFIGURATION
# ==========================================

required_env = [
    "PG_HOST",
    "PG_PORT",
    "PG_DATABASE",
    "PG_USER",
    "PG_PASSWORD",
]

missing_env = [
    key for key in required_env
    if not os.getenv(key)
]

if missing_env:
    raise EnvironmentError(
        "Missing environment variables: "
        + ", ".join(missing_env)
    )

DB_CONFIG = {
    "host": os.environ["PG_HOST"],
    "port": int(os.environ["PG_PORT"]),
    "database": os.environ["PG_DATABASE"],
    "user": os.environ["PG_USER"],
    "password": os.environ["PG_PASSWORD"],
}


SYMBOL = "AAPL"
START_DATE = "2023-01-01"
END_DATE = "2025-01-01"


def get_pg_connection():
    return psycopg2.connect(
        **DB_CONFIG,
        connect_timeout=10
    )


# ==========================================
# 2. CREATE SCHEMA AND TABLE
# ==========================================

def create_schema_and_table():

    conn = get_pg_connection()

    try:
        with conn.cursor() as cur:

            cur.execute("""
                CREATE SCHEMA IF NOT EXISTS yahoo_finance;
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS
                yahoo_finance.stock_price (

                    id SERIAL PRIMARY KEY,
                    symbol VARCHAR(20) NOT NULL,
                    date DATE NOT NULL,

                    open DOUBLE PRECISION,
                    high DOUBLE PRECISION,
                    low DOUBLE PRECISION,
                    close DOUBLE PRECISION,

                    volume BIGINT,

                    "return" DOUBLE PRECISION,
                    volatility_20d DOUBLE PRECISION,

                    UNIQUE (symbol, date)
                );
            """)

        conn.commit()
        print("Table created successfully!")

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


# ==========================================
# 3. EXTRACT TRANSFORM LOAD
# ==========================================

def extract_transform_load(
    symbol=SYMBOL,
    start_date=START_DATE,
    end_date=END_DATE
):

    # EXTRACT
    df = yf.download(
        symbol,
        start=start_date,
        end=end_date,
        interval="1d",
        auto_adjust=False,
        progress=False,
        threads=False,
        timeout=20
    )

    if df.empty:
        raise ValueError(
            f"No data downloaded for {symbol}"
        )

    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)

    df = df.reset_index()

    if "Date" not in df.columns:
        df = df.rename(
            columns={df.columns[0]: "Date"}
        )

    # TRANSFORM
    df["return"] = df["Close"].pct_change()

    df["volatility_20d"] = (
        df["return"].rolling(window=20).std()
    )

    df["Date"] = pd.to_datetime(
        df["Date"]
    ).dt.date

    numeric_columns = [
        "Open", "High", "Low", "Close",
        "Volume", "return", "volatility_20d"
    ]

    for col in numeric_columns:
        df[col] = pd.to_numeric(
            df[col], errors="coerce"
        )

    df = df.dropna(
        subset=numeric_columns
    ).copy()

    if df.empty:
        raise ValueError("No valid data after transformation")

    df["Volume"] = df["Volume"].astype("int64")

    # PREPARE DATA
    columns = [
        "Date",
        "Open",
        "High",
        "Low",
        "Close",
        "Volume",
        "return",
        "volatility_20d"
    ]

    rows = [
        (symbol, *row)
        for row in df[columns].itertuples(index=False, name=None)
    ]

    # LOAD TO POSTGRESQL
    conn = get_pg_connection()

    try:
        with conn.cursor() as cur:

            execute_values(
                cur,
                """
                INSERT INTO yahoo_finance.stock_price
                (
                    symbol, date, open, high,
                    low, close, volume,
                    "return", volatility_20d
                )
                VALUES %s

                ON CONFLICT (symbol, date)
                DO UPDATE SET

                    open = EXCLUDED.open,
                    high = EXCLUDED.high,
                    low = EXCLUDED.low,
                    close = EXCLUDED.close,
                    volume = EXCLUDED.volume,
                    "return" = EXCLUDED."return",
                    volatility_20d =
                        EXCLUDED.volatility_20d;
                """,
                rows
            )

        conn.commit()

        print(
            f"Successfully loaded {len(rows)} "
            f"rows for {symbol}"
        )

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


# ==========================================
# 4. AIRFLOW CONFIGURATION
# ==========================================

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
}

with DAG(
    dag_id="yfinance_to_postgres",
    default_args=default_args,
    description="ETL historical stock data from Yahoo Finance to PostgreSQL",
    start_date=pendulum.datetime(
        2023, 1, 1, tz="Asia/Jakarta"
    ),
    schedule=None,
    catchup=False,
    tags=["etl", "yfinance", "postgres"],
) as dag:

    init_table_task = PythonOperator(
        task_id="create_schema_and_table",
        python_callable=create_schema_and_table,
    )

    etl_task = PythonOperator(
        task_id="extract_transform_load_yfinance",
        python_callable=extract_transform_load,
        op_kwargs={
            "symbol": SYMBOL,
            "start_date": START_DATE,
            "end_date": END_DATE,
        },
    )

    init_table_task >> etl_task