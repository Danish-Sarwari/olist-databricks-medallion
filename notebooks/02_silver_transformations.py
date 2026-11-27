from pyspark.sql import functions as F
C = "olist_project"

# ---- Orders ----
orders = (spark.table(f"{C}.bronze.orders")
    .dropDuplicates(["order_id"])
    .filter(F.col("order_id").isNotNull() & F.col("customer_id").isNotNull())
    .withColumn("order_purchase_timestamp", F.to_timestamp("order_purchase_timestamp"))
    .withColumn("order_delivered_customer_date", F.to_timestamp("order_delivered_customer_date"))
    .withColumn("order_estimated_delivery_date", F.to_timestamp("order_estimated_delivery_date"))
    .withColumn("delivery_days",
        F.datediff("order_delivered_customer_date", "order_purchase_timestamp"))
    .withColumn("is_late",
        F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date"))
    .drop("_source_file"))
orders.write.mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{C}.silver.orders")

# ---- Order items ----
items = (spark.table(f"{C}.bronze.order_items")
    .dropDuplicates(["order_id", "order_item_id"])
    .withColumn("price", F.col("price").cast("double"))
    .withColumn("freight_value", F.col("freight_value").cast("double"))
    .filter(F.col("price") > 0))
items.write.mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{C}.silver.order_items")

# ---- Customers ----
(spark.table(f"{C}.bronze.customers").dropDuplicates(["customer_id"])
    .write.mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{C}.silver.customers"))

# ---- Sellers ----
(spark.table(f"{C}.bronze.sellers").dropDuplicates(["seller_id"])
    .write.mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{C}.silver.sellers"))

# ---- Products (null handling + English category) ----
prod = (spark.table(f"{C}.bronze.products").dropDuplicates(["product_id"])
    .join(spark.table(f"{C}.bronze.category_translation"), "product_category_name", "left")
    .withColumn("category", F.coalesce("product_category_name_english", F.lit("unknown")))
    .select("product_id", "category",
            F.col("product_weight_g").cast("double").alias("weight_g")))
prod.write.mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{C}.silver.products")

# ---- Payments ----
(spark.table(f"{C}.bronze.payments")
    .withColumn("payment_value", F.col("payment_value").cast("double"))
    .write.mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{C}.silver.payments"))

# ---- Reviews ----
(spark.table(f"{C}.bronze.reviews")
    .dropDuplicates(["review_id", "order_id"])
    .withColumn("review_score", F.col("review_score").cast("int"))
    .filter(F.col("review_score").between(1, 5))
    .write.mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{C}.silver.reviews"))
