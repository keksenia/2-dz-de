import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

p = argparse.ArgumentParser()
p.add_argument("--load-date", required=True)
b = datetime.strptime(p.parse_args().load_date, "%Y-%m-%d").date()
a = b - timedelta(days=3)

s = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["MINIO_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
)
s.sparkContext.setLogLevel("WARN")

p = "s3a://de-course/staging/stg_orders"
w = (F.col("order_created_dt") >= a) & (F.col("order_created_dt") < b)
d = (
    s.read.parquet("s3a://de-course/raw/orders")
    .filter(w)
    .select(
        "order_id",
        "customer_id",
        F.col("order_created_at").cast("timestamp").alias("ordered_at"),
        F.to_date("order_created_at").alias("order_date"),
        F.col("status").alias("order_status"),
        F.col("total_amount").alias("order_amount"),
        (F.col("status") == "test").alias("is_test_order"),
    )
)

d = d.cache()
v = {r[0] for r in d.select("order_date").distinct().collect()}
m = {a + timedelta(days=i) for i in range(3)}
d.write.mode("overwrite").partitionBy("order_date").parquet(p)
for i in m - v:
    d.drop("order_date").limit(0).write.mode("overwrite").parquet(f"{p}/order_date={i}")
s.stop()
