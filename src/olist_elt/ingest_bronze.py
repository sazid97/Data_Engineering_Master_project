from databricks.sdk.runtime import dbutils


def get_page_config(dbutls, scope):
    keys = ["db-host", "db-port", "db-user", "db-password", "db-name"]
    page_config = {}
    for key in keys:
        page_config[key] = dbutls.secrets.get(scope=scope, key=key)
    return page_config


config = get_page_config(dbutils, "pg-scope")
tables = [
    "olist_customers_dataset",
    "olist_geolocation_dataset",
    "olist_order_items_dataset",
    "olist_order_payments_dataset",
    "olist_order_reviews_dataset",
    "olist_orders_dataset",
    "olist_products_dataset",
    "olist_sellers_dataset",
    "product_category_name_translation"
]

for table in tables:
    df = spark.read.format("jdbc").option(
        "url", f"jdbc:postgresql://{config['db-host']}:{config['db-port']}/{config['db-name']}"
    ).option("dbtable", f"oltp.{table}").option(
        "user", config['db-user']
    ).option(
        "password", config['db-password']
    ).option(
        "driver", "org.postgresql.Driver"
    ).option(
        "sslmode", "require"
    ).load()
    df.write.format('delta').mode("overwrite").saveAsTable(f"master_project.bronze.{table}")
