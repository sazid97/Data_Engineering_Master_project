# import socket
#
# server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
# server.bind(('0.0.0.0', 5000))
# server.listen(1)
#
# conn, addr = server.accept()
# print('Connection from:', addr)
# print(conn.recv(1024).decode("utf-8"))


import pandas as pd
import pathlib

path = pathlib.Path(__file__).resolve().parent / "Raw_Data"
print(path)
df = pd.read_csv(path/"product_category_name_translation.csv")
print(df.columns)
print(df.tail())

print(len(df))


# import pandas as pd
# import pathlib
# import os
# from kafka.admin import KafkaAdminClient, NewTopic
#
#
# path = pathlib.Path(__file__).resolve().parent / "Raw_Data"
# p = os.walk(path)
# tables = []
#
# for pt in p:
#     for file in pt[2]:
#         if file == "olist_customers_dataset.csv":
#             continue
#         tables.append(file.split(".")[0])
#
# admin = KafkaAdminClient(bootstrap_servers="localhost:9092")
# topics = [
#     NewTopic(name=table, num_partitions=3, replication_factor=1) for table in tables
# ]
# admin.create_topics(new_topics=topics, validate_only=False)
# print("Done")

from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "product_category_name_translation",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    auto_offset_reset="earliest"
)
for message in consumer:
    print(message.value)

