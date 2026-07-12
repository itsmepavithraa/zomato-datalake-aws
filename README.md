# Zomato-Style Food Delivery Data Lake on AWS

An end-to-end data lake project built on AWS, following the **Bronze → Silver → Gold** medallion architecture, using a food-delivery style dataset (orders + restaurants).

## Project Summary

This project simulates a real-world data engineering pipeline for a food delivery platform. Raw order and restaurant data is ingested into a data lake, cleaned and transformed, enriched with joins, aggregated into business metrics, and finally made queryable through SQL analytics — entirely using AWS services.

## Architecture

```
S3 (Bronze)                S3 (Silver)              S3 (Gold)              Athena
Raw CSVs        ─PySpark──▶ Cleaned Parquet ─PySpark──▶ Aggregated Parquet ──▶ SQL Analytics
(orders,                    (typed, partitioned          (daily restaurant       (GMV trends,
 restaurants)                by date, enriched)           metrics)                top restaurants,
                                                                                   late delivery %)
```

**Flow:**
1. **Bronze** — Raw CSV files (`orders.csv`, `restaurants.csv`) land in S3 as-is.
2. **Silver** — PySpark (running on an EC2 instance) reads the raw CSVs, casts data types, parses timestamps, computes a `late_delivery` flag, and writes clean, partitioned Parquet files back to S3.
3. **Gold** — Orders are joined with restaurant details and aggregated into daily business metrics: GMV (gross merchandise value), average delivery time, and late delivery rate — per restaurant, per day.
4. **Athena** — An external table is created over the Gold layer, and SQL queries answer real business questions.

## Tech Stack

- **AWS S3** — data lake storage across Bronze/Silver/Gold layers
- **AWS EC2** — compute environment for running PySpark ETL jobs
- **Apache PySpark** — data cleaning, transformation, and aggregation
- **AWS Athena** — serverless SQL analytics on top of Parquet data

## Files in this Repo

| File | Description |
|---|---|
| `etl/bronze_to_gold_pipeline.py` | Full PySpark ETL script: Bronze → Silver → Gold |
| `sql/athena_analytics.sql` | Athena table setup + 3 analytical queries |
| `data/orders.csv` | Sample raw orders dataset |
| `data/restaurants.csv` | Sample raw restaurants dataset |

## Key Queries Answered

1. **GMV trend by city** — how revenue is distributed and trending across cities over time
2. **Top 5 restaurants by GMV per day** — using Athena window functions (`RANK()`)
3. **Late delivery analysis by cuisine** — which cuisines have the highest late-delivery rates

## Challenges Solved

- **Region mismatch debugging** — hit a real S3 `301 PermanentRedirect` error caused by a mismatch between the S3 bucket's actual region (`ap-southeast-2`) and the Spark session's configured endpoint (`us-east-2`). Fixed by explicitly setting `spark.hadoop.fs.s3a.endpoint` to match the bucket's region.
- **Shell vs. Python REPL confusion** — learned the difference between running bash commands (like restarting `pyspark` with new configs) versus running Python code inside an already-open PySpark session.

## How to Run

1. Upload `orders.csv` and `restaurants.csv` to your Bronze S3 bucket, partitioned by date (e.g. `s3://your-bucket/orders/dt=2025-08-20/orders.csv`).
2. On an EC2 instance with PySpark installed, launch PySpark with the S3A connector:
   ```bash
   pyspark \
     --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
     --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
     --conf spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain \
     --conf spark.hadoop.fs.s3a.endpoint=s3.<your-region>.amazonaws.com
   ```
3. Run `etl/bronze_to_gold_pipeline.py` (update the `BRONZE`, `SILVER`, `GOLD` bucket names at the top to match your own buckets).
4. In AWS Athena, run the queries in `sql/athena_analytics.sql` to explore the results.

## About

Built as a hands-on learning project covering AWS account setup, S3, EC2, PySpark, and Athena — from infrastructure setup to working analytics.
