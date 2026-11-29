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

p = "s3a://de-course/staging/stg_payments"
w = ((F.col("paid_dt") >= a) & (F.col("paid_dt") < b)) | F.col("paid_dt").isNull()
d = (
    s.read.parquet("s3a://de-course/raw/payments")
    .filter(w)
    .select(
        "payment_id",
        "order_id",
        "paid_at",
        "payment_status",
        "amount",
        ((F.col("payment_status") == "success") & (F.col("amount") < 0)).alias("is_refund"),
        F.to_date("paid_at").alias("paid_dt"),
    )
)

d = d.cache()
v = {r[0] for r in d.select("paid_dt").distinct().collect()}
m = {a + timedelta(days=i) for i in range(3)}
m.add(None)
d.write.mode("overwrite").partitionBy("paid_dt").parquet(p)
for i in m - v:
    k = i if i is not None else "__HIVE_DEFAULT_PARTITION__"
    d.drop("paid_dt").limit(0).write.mode("overwrite").parquet(f"{p}/paid_dt={k}")
s.stop()
