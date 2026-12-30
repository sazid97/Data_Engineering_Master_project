import os
from kafka import KafkaProducer
import pathlib
import json
import csv

path = pathlib.Path(__file__).resolve().parent.parent / "Raw_Data"
tables_entity = {

}
for table_name in os.listdir(path):
    if table_name in ["olist_orders_dataset.csv", "olist_sellers_dataset.csv", "olist_geolocation_dataset.csv",
                      "olist_customers_dataset.csv", "olist_order_payments_dataset.csv",
                      "olist_orders_dataset.csv","olist_order_items_dataset.csv"]:
        continue
    tables_entity[table_name.split(".")[0]] = {
        "path": os.path.join(path, table_name),
        "topic": table_name.split(".")[0],
    }

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda vl: json.dumps(vl).encode("utf-8")
)
for table_name, entity in tables_entity.items():
    with open(entity["path"], "r", encoding='utf-8')as f:
        reader = csv.DictReader(f)
        for row in reader:
            producer.send(entity['topic'], value=row)

producer.flush()