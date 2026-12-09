import json
import os
import time
from datetime import UTC, datetime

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