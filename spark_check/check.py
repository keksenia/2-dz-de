import argparse
import json
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def read(s, n, k=None, a=None, b=None, u=False):
    d = s.read.parquet(f"s3a://de-course/{n}")
    if k is None:
        return d
    w = (F.col(k) >= a) & (F.col(k) < b)
    if u:
        w = w | F.col(k).isNull()
    return d.filter(w)


def jdbc(s, query):
    return (
        s.read.format("jdbc")
        .option("url", f"jdbc:postgresql://postgres:5432/{os.environ['POSTGRES_DB']}")
        .option("user", os.environ["POSTGRES_USER"])
        .option("password", os.environ["POSTGRES_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .option("query", query)
        .load()
    )


def in_window(k, a, b):
    return f"({k} >= TIMESTAMP '{a}' AND {k} < TIMESTAMP '{b}')"


def verify(d, e, k):
    assert set(d.columns) == set(e.columns), f"Набор колонок отличается: {d.columns}"
    n = d.count()
    m = e.count()
    assert n == m, f"Ожидалось {m} строк, получено {n}"
    assert d.groupBy(*k).count().filter(F.col("count") > 1).limit(1).count() == 0, (
        f"Есть дубликаты по {', '.join(k)}"
    )
    assert set(d.select(*e.columns).collect()) == set(e.collect()), (
        "Значения в строках отличаются от ожидаемых"
    )
    return n


def raw(s, n, k, a, b, t=None, c=None):
    if c is None:
        d = read(s, f"raw/{n}")
        e = jdbc(s, f"SELECT * FROM public.{n}")
    else:
        w = in_window(t, a, b)
        if c == "paid_dt":
            w = f"({w} OR paid_at IS NULL)"
        if c == "event_dt":
            assert read(s, "raw/events").filter(F.col(c).isNull()).limit(1).count() == 0, (
                "У событий есть строки без даты партиции"
            )
        d = read(s, f"raw/{n}", c, a, b, c == "paid_dt")
        e = jdbc(s, f"SELECT *, {t}::date AS {c} FROM public.{n} WHERE {w}")
    return verify(d, e, k)


def stg_orders(s, a, b):
    d = read(s, "staging/stg_orders", "order_date", a, b)
    assert dict(d.dtypes).get("ordered_at") == "timestamp", "В ordered_at должна быть дата и время"
    assert dict(d.dtypes).get("order_date") == "date", "В order_date должна быть дата"
    assert dict(d.dtypes).get("is_test_order") == "boolean", "В is_test_order должен быть логический признак"
    e = jdbc(s, f"""
        SELECT order_id, customer_id, order_created_at AS ordered_at,
               order_created_at::date AS order_date, status AS order_status,
               total_amount AS order_amount, status = 'test' AS is_test_order
        FROM public.orders
        WHERE {in_window("order_created_at", a, b)}
    """)
    return verify(d, e, ["order_id"])


def stg_payments(s, a, b):
    d = read(s, "staging/stg_payments", "paid_dt", a, b, True)
    assert dict(d.dtypes).get("paid_dt") == "date", "В paid_dt должна быть дата"
    assert dict(d.dtypes).get("is_refund") == "boolean", "В is_refund должен быть логический признак"
    e = jdbc(s, f"""
        SELECT payment_id, order_id, paid_at, payment_status, amount,
               payment_status = 'success' AND amount < 0 AS is_refund,
               paid_at::date AS paid_dt
        FROM public.payments
        WHERE ({in_window("paid_at", a, b)} OR paid_at IS NULL)
    """)
    return verify(d, e, ["payment_id"])


def intermediate(s, a, b):
    d = read(s, "intermediate/int_orders_with_payments", "order_date", a, b)
    e = jdbc(s, f"""
        WITH p AS (
            SELECT order_id,
                   count(*) FILTER (WHERE payment_status = 'success' AND amount >= 0)
                       AS successful_payments_count,
                   sum(amount) FILTER (WHERE payment_status = 'success' AND amount >= 0)
                       AS paid_amount,
                   -sum(amount) FILTER (WHERE payment_status = 'success' AND amount < 0)
                       AS refunded_amount,
                   min(paid_at) FILTER (WHERE payment_status = 'success' AND amount >= 0)
                       AS first_paid_at,
                   count(*) FILTER (WHERE payment_status = 'success') AS success_operations_count,
                   count(*) FILTER (WHERE payment_status = 'failed') AS failed_operations_count,
                   count(*) FILTER (WHERE payment_status = 'pending') AS pending_operations_count
            FROM public.payments
            WHERE ({in_window("paid_at", a, b)} OR paid_at IS NULL)
            GROUP BY order_id
        )
        SELECT o.order_id, o.customer_id, o.order_created_at AS ordered_at,
               o.order_created_at::date AS order_date, o.status AS order_status,
               o.total_amount AS order_amount, o.status = 'test' AS is_test_order,
               coalesce(p.successful_payments_count, 0) AS successful_payments_count,
               coalesce(p.paid_amount, 0) AS paid_amount,
               coalesce(p.refunded_amount, 0) AS refunded_amount,
               coalesce(p.paid_amount, 0) - coalesce(p.refunded_amount, 0) AS net_paid_amount,
               p.first_paid_at,
               o.status = 'paid' AND coalesce(p.successful_payments_count, 0) > 0 AS is_confirmed,
               coalesce(p.success_operations_count, 0) AS success_operations_count,
               coalesce(p.failed_operations_count, 0) AS failed_operations_count,
               coalesce(p.pending_operations_count, 0) AS pending_operations_count
        FROM public.orders AS o
        LEFT JOIN p ON p.order_id = o.order_id
        WHERE {in_window("o.order_created_at", a, b)}
    """)
    return verify(d, e, ["order_id", "order_date"])


def marts(s, a, b):
    d = read(s, "marts/fct_orders", "order_date", a, b)
    e = (
        read(s, "intermediate/int_orders_with_payments", "order_date", a, b)
        .filter(~F.col("is_test_order"))
        .select(
            "order_id",
            "customer_id",
            "order_date",
            "ordered_at",
            "order_status",
            "order_amount",
            "paid_amount",
            "refunded_amount",
            "net_paid_amount",
            "successful_payments_count",
            "first_paid_at",
            "is_confirmed",
        )
    )
    return verify(d, e, ["order_id", "order_date"])


p = argparse.ArgumentParser()
p.add_argument("--load-date", required=True)
p.add_argument("--run-id", required=True)
p.add_argument("--log-file", default="checks.log")
x = p.parse_args()
b = datetime.strptime(x.load_date, "%Y-%m-%d").date()
a = b - timedelta(days=3)

s = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["MINIO_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)
s.sparkContext.setLogLevel("WARN")

q = (
    ("raw/customers", raw, ("customers", ["customer_id"], a, b)),
    ("raw/orders", raw, ("orders", ["order_id", "order_created_dt"], a, b, "order_created_at", "order_created_dt")),
    ("raw/payments", raw, ("payments", ["payment_id"], a, b, "paid_at", "paid_dt")),
    ("raw/events", raw, ("events", ["event_id"], a, b, "event_time", "event_dt")),
    ("raw/products", raw, ("products", ["product_id"], a, b)),
    ("raw/product_categories", raw, ("product_categories", ["category_id"], a, b)),
    ("raw/order_items", raw, ("order_items", ["order_id", "product_id"], a, b)),
    ("staging/stg_orders", stg_orders, (a, b)),
    ("staging/stg_payments", stg_payments, (a, b)),
    ("intermediate/int_orders_with_payments", intermediate, (a, b)),
    ("marts/fct_orders", marts, (a, b)),
)
z = 0
with open(x.log_file, "a", encoding="utf-8") as f:
    for n, g, v in q:
        r = dict(
            ts=datetime.now().isoformat(timespec="seconds"),
            run_id=x.run_id,
            load_date=x.load_date,
            check=n,
        )
        try:
            r.update(status="PASSED", rows=g(s, *v))
        except AssertionError as e:
            r.update(status="FAILED", message=str(e))
            z = 1
        except Exception as e:
            r.update(status="ERROR", message=str(e))
            z = 1
        t = json.dumps(r, ensure_ascii=False)
        f.write(t + "\n")
        f.flush()
        print(t, flush=True)

s.stop()
raise SystemExit(z)
