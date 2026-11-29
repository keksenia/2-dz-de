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

# Справочник небольшой, поэтому читаем его целиком и сохраняем одним снимком
# При каждом запуске снимок заменяется целиком, поэтому окно и проверка sink_has_data здесь лишние
query = "SELECT customer_id, registered_at, city, acquisition_channel FROM public.customers"
d = s.read.format("jdbc").option("query", query).options(**j).load()
d.write.mode("overwrite").parquet("s3a://de-course/raw/customers")
s.stop()
