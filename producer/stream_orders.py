import pandas as pd
import pathlib
import KafkaProducer
import csv, json

path = pathlib.Path(__file__).resolve().parent.parent/"Raw_Data"/"olist_customers_dataset.csv"