#!/usr/bin/env bash
set -e

cd "$(dirname "${BASH_SOURCE[0]}")"
exec spark-submit \
    --master spark://spark-master:7077 \
    --name "calc-int-orders-with-payments" \
    --deploy-mode client \
    --conf spark.executor.instances=1 \
    --conf spark.executor.cores=1 \
    --conf spark.executor.memory=1g \
    --conf spark.driver.memory=1g \
    --conf spark.dynamicAllocation.enabled=false \
    "int_orders_with_payments.py" "$@"
