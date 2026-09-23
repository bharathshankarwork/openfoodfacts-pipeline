import json

import psycopg2
import psycopg2.extras
from confluent_kafka import Consumer

from producer import get_db_connection

consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'australia',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
})
consumer.subscribe(["products-stream"])

def insert_streamed_product(cur, event):
    cur.execute(
        """
        INSERT INTO raw.streamed_products (code, raw_json)
        VALUES (%s, %s)
        ON CONFLICT (code) DO UPDATE
        SET raw_json = EXCLUDED.raw_json, received_at = now()
        """,
        (event.get("code"), psycopg2.extras.Json(event)),
    )

def run():
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue
            event = json.loads(msg.value())
            insert_streamed_product(cur, event)
            conn.commit()
            consumer.commit(msg)
            print(f"Consumed and wrote: {event.get('code')}")
    except KeyboardInterrupt:
        print("Shutting down consumer...")
    finally:
        cur.close()
        conn.close()
        consumer.close()

if __name__ == "__main__":
    run()