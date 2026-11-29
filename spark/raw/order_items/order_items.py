import os

from pyspark.sql import SparkSession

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

# В таблице нет даты, по которой можно выбрать строки за три дня, поэтому читаем её целиком
query = "SELECT order_id, product_id, quantity, unit_price, discount_amount FROM public.order_items"
d = s.read.format("jdbc").option("query", query).options(**j).load()
d.write.mode("overwrite").parquet("s3a://de-course/raw/order_items")
s.stop()
