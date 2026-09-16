"""
Stage 1 ingestion script.

Pulls English-language products in the "Breakfasts" category from the
Open Food Facts Search API (v2) and lands them raw into Postgres
(raw.products), plus logs one row per run into raw.ingestion_runs.

Run with:
    venv\\Scripts\\python.exe ingest.py
"""

import logging
import os
import sys
import time
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
import requests
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

SEARCH_URL = "https://world.openfoodfacts.org/api/v2/search"
CATEGORY = "Breakfasts"
PAGE_SIZE = 50
MAX_PAGES = 4
FIELDS = (
    "code,product_name,categories_tags,ingredients_text,"
    "allergens,allergens_tags,nutriments,lc,countries_tags"
)
HEADERS = {
    "User-Agent": "OpenFoodFactsPipeline/1.0 (bharathshankar.student@gmail.com)"
}


def get_db_connection():
    """Open a connection to Postgres using credentials from .env."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST"),
        port=os.getenv("POSTGRES_PORT"),
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
    )


def fetch_page(page: int) -> dict:
    """Fetch one page of search results from Open Food Facts."""
    params = {
        "categories_tags_en": CATEGORY,
        "page": page,
        "page_size": PAGE_SIZE,
        "fields": FIELDS,
    }
    for attempt in range(3):
        try:
            response = requests.get(SEARCH_URL, params=params, headers=HEADERS, timeout=15)
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            logger.warning(f"Attempt {attempt + 1} failed: {e}")
            time.sleep(2 ** attempt)
    raise RuntimeError(f"Failed to fetch page {page} after 3 attempts")


def insert_raw_product(cur, product: dict):
    """Land one product's raw JSON into raw.products."""
    cur.execute(
        """
        INSERT INTO raw.products (code, lc, raw_json)
        VALUES (%s, %s, %s)
        ON CONFLICT (code) DO UPDATE
        SET
            lc = EXCLUDED.lc,
            raw_json = EXCLUDED.raw_json,
            fetched_at = now()
        """,
        (product.get("code"), product.get("lc"), psycopg2.extras.Json(product)),
    )


def run():
    started_at = datetime.now(timezone.utc)
    rows_fetched = 0
    rows_kept_english = 0
    rows_upserted = 0
    status = "success"
    error_message = None

    conn = get_db_connection()
    conn.autocommit = False
    cur = conn.cursor()

    try:
        for page in range(1, MAX_PAGES + 1):
            logger.info(f"Fetching page {page}...")
            data = fetch_page(page)
            products = data.get("products", [])
            if not products:
                logger.info("No more products returned, stopping.")
                break

            rows_fetched += len(products)

            for product in products:
                if product.get("lc") != "en":
                    continue
                rows_kept_english += 1
                insert_raw_product(cur, product)
                rows_upserted += 1

            conn.commit()
            logger.info(f"Page {page} committed: {rows_upserted} rows so far.")

        logger.info(
            f"Done. Fetched {rows_fetched}, kept {rows_kept_english} English, "
            f"upserted {rows_upserted}."
        )

    except Exception as e:  # noqa: BLE001 - intentional: this is the outermost safety net for the run, ensuring every failure gets logged to raw.ingestion_runs and rolled back cleanly, regardless of failure type
        conn.rollback()
        status = "failed"
        error_message = str(e)
        logger.error(f"Run failed: {e}")

    finally:
        finished_at = datetime.now(timezone.utc)
        cur.execute(
            """
            INSERT INTO raw.ingestion_runs
                (started_at, finished_at, rows_fetched, rows_kept_english,
                 rows_upserted, status, error_message)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (started_at, finished_at, rows_fetched, rows_kept_english,
             rows_upserted, status, error_message),
        )
        conn.commit()
        cur.close()
        conn.close()

    if rows_upserted == 0 and status == "failed":
        sys.exit(1)


if __name__ == "__main__":
    run()