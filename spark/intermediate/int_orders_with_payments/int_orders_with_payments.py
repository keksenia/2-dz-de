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

p = "s3a://de-course/intermediate/int_orders_with_payments"
o = s.read.parquet("s3a://de-course/staging/stg_orders").filter(
    (F.col("order_date") >= a) & (F.col("order_date") < b)
)
y = s.read.parquet("s3a://de-course/staging/stg_payments").filter(
    ((F.col("paid_dt") >= a) & (F.col("paid_dt") < b)) | F.col("paid_dt").isNull()
)

c = F.col("payment_status") == "success"
f = F.col("is_refund")
g = y.groupBy("order_id").agg(
    F.count(F.when(c & ~f, 1)).alias("successful_payments_count"),
    F.sum(F.when(c & ~f, F.col("amount"))).alias("paid_amount"),
    (-F.sum(F.when(f, F.col("amount")))).alias("refunded_amount"),
    F.min(F.when(c & ~f, F.col("paid_at"))).alias("first_paid_at"),
    F.count(F.when(c, 1)).alias("success_operations_count"),
    F.count(F.when(F.col("payment_status") == "failed", 1)).alias("failed_operations_count"),
    F.count(F.when(F.col("payment_status") == "pending", 1)).alias("pending_operations_count"),
)

d = o.join(g, on="order_id", how="left").select(
    "order_id",
    "customer_id",
    "ordered_at",
    "order_date",
    "order_status",
    "order_amount",
    "is_test_order",
    F.coalesce(F.col("successful_payments_count"), F.lit(0)).alias("successful_payments_count"),
    F.coalesce(F.col("paid_amount"), F.lit(0)).alias("paid_amount"),
    F.coalesce(F.col("refunded_amount"), F.lit(0)).alias("refunded_amount"),
    "first_paid_at",
    F.coalesce(F.col("success_operations_count"), F.lit(0)).alias("success_operations_count"),
    F.coalesce(F.col("failed_operations_count"), F.lit(0)).alias("failed_operations_count"),
    F.coalesce(F.col("pending_operations_count"), F.lit(0)).alias("pending_operations_count"),
).select(
    "order_id",
    "customer_id",
    "ordered_at",
    "order_date",
    "order_status",
    "order_amount",
    "is_test_order",
    "successful_payments_count",
    "paid_amount",
    "refunded_amount",
    (F.col("paid_amount") - F.col("refunded_amount")).alias("net_paid_amount"),
    "first_paid_at",
    ((F.col("order_status") == "paid") & (F.col("successful_payments_count") > 0)).alias("is_confirmed"),
    "success_operations_count",
    "failed_operations_count",
    "pending_operations_count",
)

d = d.cache()
v = {r[0] for r in d.select("order_date").distinct().collect()}
m = {a + timedelta(days=i) for i in range(3)}
d.write.mode("overwrite").partitionBy("order_date").parquet(p)
for i in m - v:
    d.drop("order_date").limit(0).write.mode("overwrite").parquet(f"{p}/order_date={i}")
s.stop()
