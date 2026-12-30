import os
import time
import traceback

from kafka import KafkaConsumer
import json
from dotenv import load_dotenv
import psycopg2
from psycopg2.extras import execute_values
import signal
import pathlib
import pandas as pd

path = pathlib.Path(__file__).resolve().parent.parent / "Raw_Data"
tables_entity = {}
columns_dict = {
    "olist_orders_dataset": ["order_id"],
    "olist_order_items_dataset": ["order_id", "order_item_id"],
    "olist_order_payments_dataset": ["order_id", "payment_sequential"],
    "olist_order_reviews_dataset": ["review_id", "order_id"],
    "olist_products_dataset": ["product_id"],
    "olist_sellers_dataset": ["seller_id"],
    "product_category_name_translation": ['product_category_name']

}
for table_name in os.listdir(path):
    if table_name in ["olist_orders_dataset.csv", "olist_sellers_dataset.csv", "olist_geolocation_dataset.csv",
                      "olist_customers_dataset.csv", "olist_order_payments_dataset.csv",
                      "olist_orders_dataset.csv", "olist_order_items_dataset.csv",
                      "olist_order_reviews_dataset.csv", "olist_products_dataset.csv"]:
        continue
    tables_entity[table_name.split(".")[0]] = {
        "path": os.path.join(path, table_name),
        "topic": table_name.split(".")[0],
        "table": table_name.split(".")[0],
        "conflict_columns": columns_dict.get(table_name.split(".")[0], []),
        "columns": pd.read_csv(os.path.join(path, table_name), nrows=0).columns.tolist(),
        "group_id": f"{table_name.split('.')[0]}_consumer_group"
    }
# print(tables_entity)
load_dotenv()
DB_URI = os.getenv("DB_URI")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

BATCH_SIZE = 100
RUNNING = True


def handle_stop(signum, frame):
    global RUNNING
    RUNNING = False


signal.signal(signal.SIGINT, handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


def upsert_batch(conn, rows, table_nm, conflict_columns, columns):
    if not rows:
        return
    print(columns)
    if table_nm == "olist_geolocation_dataset" or conflict_columns == [None]:
        sql = f"""
            INSERT INTO oltp.{table_nm} ({', '.join(columns)}) VALUES %s
        """
    else:
        sql = f"""
                INSERT INTO oltp.{table_nm} ({', '.join(columns)}) VALUES %s
                ON CONFLICT ({','.join(conflict_columns)}) DO UPDATE SET
                {','.join([f"{col} = EXCLUDED.{col}" for col in columns if col not in conflict_columns])}
            """
    with conn.cursor() as cur:
        print("SQL:", sql)
        print("Rows:", rows[:3])
        execute_values(cur, sql, rows, page_size=BATCH_SIZE)
    conn.commit()


def main(KAFKA_TOPIC, KAFKA_GROUP_ID, TABLE_NAME, CONFLICT_COLUMNS, COLUMNS):
    consumer = None
    connection = None
    try:
        if not DB_URI:
            raise ValueError("DB_URI environment variable is not set.")
        if not KAFKA_BOOTSTRAP_SERVERS:
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS environment variable is not set.")

        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=KAFKA_GROUP_ID,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            value_deserializer=lambda vl: json.loads(vl.decode('utf-8'))
        )
        connection = psycopg2.connect(DB_URI, sslmode='require')
        batch = []
        max_idle_time = 60
        start_time = time.time()
        idle_polls = 0

        def is_null_value(value):
            NULL_TOKENS = ["", "NULL", "null", "None", None, "NaN", "nan"]
            return value is None or isinstance(value, str) and value.strip() in NULL_TOKENS

        while RUNNING:
            print(f"Polling from messages for {KAFKA_TOPIC}...")
            records = consumer.poll(timeout_ms=1000, max_records=BATCH_SIZE)
            if not records:
                idle_polls += 1
                if idle_polls >= 3 or (time.time() - start_time) > max_idle_time:
                    print(f"No messages received for {KAFKA_TOPIC} after 3 polls. Exiting...")
                    break
            else:
                idle_polls = 0
                start_time = time.time()
            for tp, msgs_from_topic in records.items():
                for msg in msgs_from_topic:
                    data = msg.value
                    normalized_data = {str(key).lstrip("\ufeff").strip(): v for K, v in data.items() for key in [K]}
                    batch.append(tuple(
                        normalized_data.get(col) if normalized_data.get(col) != "" else None for col in COLUMNS
                    ))

            if len(batch) >= BATCH_SIZE:
                upsert_batch(connection, batch, TABLE_NAME, CONFLICT_COLUMNS, COLUMNS)
                consumer.commit()
                batch.clear()
        if batch:
            upsert_batch(connection, batch, TABLE_NAME, CONFLICT_COLUMNS, COLUMNS)
            consumer.commit()
            batch.clear()
    except Exception as e:
        print(f"Error occurred: {e}")
        print(traceback.print_exc())
    finally:
        try:
            if connection:
                connection.close()
            if consumer:
                consumer.close()
        except Exception as e:
            print(f"Error during cleanup: {e}")


for table_name, entity in tables_entity.items():
    if not RUNNING:
        break
    print(entity['columns'])
    main(
        KAFKA_TOPIC=entity['topic'],
        KAFKA_GROUP_ID=entity['group_id'],
        TABLE_NAME=entity['table'],
        CONFLICT_COLUMNS=entity['conflict_columns'],
        COLUMNS=entity['columns']
    )
