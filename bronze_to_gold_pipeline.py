"""
Zomato-style Food Delivery Data Lake — Bronze to Gold ETL Pipeline
Author: Pavithraa
Stack: AWS S3, EC2, PySpark

This script reads raw order and restaurant data from the Bronze layer,
cleans and transforms it into the Silver layer, joins and aggregates it
into daily business metrics in the Gold layer.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, when, lit, unix_timestamp,
    avg, sum as _sum, count as _count
)

# ---- S3 Locations ----
BRONZE = "s3a://msp-bronze"
SILVER = "s3a://msp-silver"
GOLD   = "s3a://msp-gold"

# ---- Spark session ----
spark = (
    SparkSession.builder.appName("orders-etl")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
    .getOrCreate()
)

# ---- 1. Read Bronze CSVs ----
orders = spark.read.option("header", "true").csv(f"{BRONZE}/orders/*/*.csv")
restaurants = spark.read.option("header", "true").csv(f"{BRONZE}/restaurants/*.csv")

print("==== Raw Orders (Bronze) ====")
orders.show(5, truncate=False)

print("==== Raw Restaurants (Bronze) ====")
restaurants.show(5, truncate=False)

# ---- 2. Clean / Transform Orders ----
orders = (
    orders
    .withColumn("order_ts", to_timestamp(col("order_ts")))
    .withColumn("delivered_ts", to_timestamp(col("delivered_ts")))
    .withColumn("order_value", col("order_value").cast("double"))
    .withColumn("promised_mins", col("promised_mins").cast("int"))
    .withColumn(
        "late_delivery",
        when(
            (col("status") == "DELIVERED") &
            ((unix_timestamp("delivered_ts") - unix_timestamp("order_ts")) > col("promised_mins") * 60),
            lit(1)
        ).otherwise(lit(0))
    )
    .withColumn("dt", col("order_ts").cast("date"))
)

print("==== Cleaned Orders (Silver candidate) ====")
orders.show(5, truncate=False)

# ---- 3. Write Silver ----
(orders
    .write.mode("overwrite")
    .partitionBy("dt")
    .parquet(f"{SILVER}/orders"))

(restaurants
    .write.mode("overwrite")
    .parquet(f"{SILVER}/restaurants"))

# ---- 4. Read Silver ----
orders_s = spark.read.parquet(f"{SILVER}/orders")
rests_s  = spark.read.parquet(f"{SILVER}/restaurants")

print("==== Silver Orders ====")
orders_s.show(5, truncate=False)

print("==== Silver Restaurants ====")
rests_s.show(5, truncate=False)

# ---- 5. Join Enriched ----
orders_enriched = (
    orders_s.alias("o")
    .join(rests_s.alias("r"), col("o.restaurant_id") == col("r.restaurant_id"), "left")
)

print("==== Enriched Orders (Joined with Restaurants) ====")
orders_enriched.show(5, truncate=False)

# ---- 6. Aggregate → GOLD ----
daily_rest_metrics = (
    orders_enriched
    .where(col("status") == "DELIVERED")
    .groupBy("dt", "o.restaurant_id", "r.name", "r.cuisine", "o.city")
    .agg(
        _count(lit(1)).alias("orders_delivered"),
        _sum("order_value").alias("gmv"),
        avg((unix_timestamp("delivered_ts") - unix_timestamp("order_ts"))/60.0).alias("avg_delivery_mins"),
        _sum("late_delivery").alias("late_count")
    )
    .withColumn("late_rate", col("late_count")/col("orders_delivered"))
)

print("==== Daily Restaurant Metrics (Gold) ====")
daily_rest_metrics.show(10, truncate=False)

# ---- 7. Write GOLD ----
(daily_rest_metrics
    .write.mode("overwrite")
    .partitionBy("dt")
    .parquet(f"{GOLD}/daily_restaurant_metrics"))

spark.stop()
