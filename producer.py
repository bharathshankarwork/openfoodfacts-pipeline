import json
import os
import time
from datetime import datetime, timezone

import psycopg2
import requests
from confluent_kafka import Producer
from dotenv import load_dotenv

from ingest import CATEGORY, FIELDS, HEADERS, PAGE_SIZE, SEARCH_URL

load_dotenv()

MAX_PAGES = 5
PRODUCER_FIELDS = FIELDS + ",last_modified_t"

producer = Producer({'bootstrap.servers': 'localhost:9092'})

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered to {msg.topic()} [{msg.partition()}]")

def send_event(product):
    event = {
        "code": product.get("code"),
        "product_name": product.get("product_name"),
        "categories_tags": product.get("categories_tags"),
        "ingredients_text": product.get("ingredients_text"),
    }
    producer.produce(
        "products-stream",
        key=str(product.get("code")),
        value=json.dumps(event),
        callback=delivery_report,
    )
    producer.poll(0)

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST"),
        port=os.getenv("POSTGRES_PORT"),
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
    )

def get_last_polled_at(cur):
    cur.execute("SELECT last_polled_at FROM raw.producer_state ORDER BY id LIMIT 1")
    return cur.fetchone()[0]

def fetch_page(page: int) -> dict:
    params = {
        "categories_tags_en": CATEGORY,
        "page": page,
        "page_size": PAGE_SIZE,
        "fields": PRODUCER_FIELDS,
        "sort_by": "last_modified_t",
    }
    for attempt in range(3):
        try:
            response = requests.get(SEARCH_URL, params=params, headers=HEADERS, timeout=15)
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            print(f"Attempt {attempt + 1} failed: {e}")
            time.sleep(2 ** attempt)
    raise RuntimeError(f"Failed to fetch page {page} after 3 attempts")

def run():
    conn = get_db_connection()
    cur = conn.cursor()
    last_polled_at = get_last_polled_at(cur)
    newest_seen = last_polled_at

    try:
        page = 1
        while page <= MAX_PAGES:
            data = fetch_page(page)
            products = data.get("products", [])
            if not products:
                break

            stop = False
            for product in products:
                product_time = datetime.fromtimestamp(product.get("last_modified_t"), tz=timezone.utc)
                if product_time > last_polled_at:
                    send_event(product)
                    newest_seen = max(newest_seen, product_time)
                else:
                    stop = True
                    break

            if stop:
                break
            page += 1

    except Exception as e:  # noqa: BLE001 - intentional: outermost safety net ensuring finally always persists newest_seen and closes connections, regardless of failure type
        print(f"Producer run failed: {e}")

    finally:
        cur.execute("UPDATE raw.producer_state SET last_polled_at = %s", (newest_seen,))
        conn.commit()
        producer.flush()
        cur.close()
        conn.close()

if __name__ == "__main__":
    run()