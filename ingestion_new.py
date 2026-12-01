import argparse
import hashlib
import logging
import os
from datetime import date
from io import BytesIO
import polars as pl
import psycopg
import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

load_dotenv()
log = logging.getLogger(__name__)

CURRENCIES = {"NOK", "EUR", "SEK", "PLN", "RON", "DKK", "CZK"}
URL = ("https://data-api.ecb.europa.eu/service/data/""EXR/D.NOK+SEK+PLN+RON+DKK+CZK.EUR.SP00.A")
EXPECTED = {"CURRENCY", "CURRENCY_DENOM", "TIME_PERIOD", "OBS_VALUE"}

# OBS: Observation 
def fetch(start_date, end_date):
    retry = Retry(
        total=3, backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods={"GET"},
        respect_retry_after_header=True,
    )
    with requests.Session() as session:
        session.mount("https://", HTTPAdapter(max_retries=retry))
        response = session.get(
            URL,
            params={"startPeriod": start_date, "endPeriod": end_date,
                    "format": "csvdata"},
            timeout=(10, 60)
        )
        response.raise_for_status()
        print(response.status_code)
        return response.content


def store_raw(payload, start_date, end_date):
    # Idempotency
    digest = hashlib.sha256(payload).hexdigest()
    with psycopg.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5433"),
        dbname=os.getenv("DB_NAME", "fx_rates"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.environ["DB_PASSWORD"],
        connect_timeout=10,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS bronze")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS bronze.ecb_fx_raw (
                    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    start_date DATE NOT NULL,
                    end_date DATE NOT NULL,
                    payload_hash TEXT NOT NULL,
                    raw_data BYTEA NOT NULL,
                    UNIQUE (start_date, end_date, payload_hash)
                )
            """)
            cur.execute("""
                INSERT INTO bronze.ecb_fx_raw
                    (start_date, end_date, payload_hash, raw_data)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (start_date, end_date, payload_hash)
                DO NOTHING
            """, (start_date, end_date, digest, payload))
            # 1 or 0
            inserted = cur.rowcount
    log.info("Bronze committed; new payloads=%s", inserted)


def store_structured(payload):
    if not payload.strip():
        log.warning("Empty payload")
        return

    df = pl.read_csv(BytesIO(payload), infer_schema=False)
    df = df.select([
        "CURRENCY",
        "CURRENCY_DENOM",
        "TIME_PERIOD",
        "OBS_VALUE"
    ])

    with psycopg.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5433"),
        dbname=os.getenv("DB_NAME", "fx_rates"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.environ["DB_PASSWORD"],
        connect_timeout=10,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS bronze.ecb_fx_structured (
                    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    currency TEXT NOT NULL,
                    currency_denom TEXT NOT NULL,
                    time_period DATE NOT NULL,
                    obs_value NUMERIC,
                    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    UNIQUE (
                        currency,
                        currency_denom,
                        time_period
                    )
                )
            """)

            cur.executemany("""
                INSERT INTO bronze.ecb_fx_structured (
                    currency,
                    currency_denom,
                    time_period,
                    obs_value
                )
                VALUES (%s, %s, %s::date, %s::numeric)
                ON CONFLICT (
                    currency,
                    currency_denom,
                    time_period
                )
                DO NOTHING
            """, df.iter_rows())

            inserted = cur.rowcount

    log.info("Bronze structured committed; new rows=%s", inserted)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    parser = argparse.ArgumentParser()
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    args = parser.parse_args()

    payload = fetch(args.start_date, args.end_date)
    store_raw(payload, args.start_date, args.end_date)
    store_structured(payload)



# DO UPDATE SET
#     obs_value = EXCLUDED.obs_value,
#     ingested_at = NOW()
# WHERE ecb_fx_structured.obs_value
#     IS DISTINCT FROM EXCLUDED.obs_value