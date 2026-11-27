from pyspark.sql import functions as F

CATALOG = "olist_project"
RAW = "/Volumes/olist_project/bronze/raw_files/"

files = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

total = 0
for name, file in files.items():
    reader = spark.read.option("header", True).option("inferSchema", False)
    if name == "reviews":
        # The review comments contain newlines, otherwise the rows break.
        reader = reader.option("multiLine", True).option("escape", '"')

    df = (reader.csv(RAW + file)
          .withColumn("_ingest_ts", F.current_timestamp())
          .withColumn("_source_file", F.lit(file)))

    (df.write.mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"{CATALOG}.bronze.{name}"))

    n = spark.table(f"{CATALOG}.bronze.{name}").count()
    total += n
    print(f"bronze.{name}: {n} rows")

print("TOTAL rows ingested:", total)
