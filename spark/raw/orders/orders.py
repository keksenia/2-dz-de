import argparse
import os
from datetime import datetime, timedelta

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def sink_has_data(s, p):
    try:
        return s.read.parquet(p).limit(1).count() > 0
    except AnalysisException as e:
        if e.getErrorClass() in ("PATH_NOT_FOUND", "UNABLE_TO_INFER_SCHEMA"):
            return False
        raise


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

j = dict(
    url=f"jdbc:postgresql://postgres:5432/{os.environ['POSTGRES_DB']}",
    user=os.environ["POSTGRES_USER"],
    password=os.environ["POSTGRES_PASSWORD"],
    driver="org.postgresql.Driver",
)

p = "s3a://de-course/raw/orders"
h = sink_has_data(s, p)
where = f"WHERE order_created_at >= TIMESTAMP '{a}' AND order_created_at < TIMESTAMP '{b}'" if h else ""
query = f"SELECT order_id, customer_id, order_created_at, status, total_amount FROM public.orders {where}"

d = s.read.format("jdbc").option("query", query).options(**j).load()
# Dynamic overwrite заменяет партиции внутри окна и сохраняет данные за остальные даты
d = d.withColumn("order_created_dt", F.to_date("order_created_at"))

d = d.cache()
v = {r[0] for r in d.select("order_created_dt").distinct().collect()}
m = {a + timedelta(days=i) for i in range(3)}
if not h:
    m = set() if v - {None} else {a}
d.write.mode("overwrite").partitionBy("order_created_dt").parquet(p)
for i in m - v:
    d.drop("order_created_dt").limit(0).write.mode("overwrite").parquet(f"{p}/order_created_dt={i}")
s.stop()
