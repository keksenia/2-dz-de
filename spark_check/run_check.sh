#!/usr/bin/env bash
set -eu

d=""
l="$(dirname "${BASH_SOURCE[0]}")/checks.log"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --load-date|--log-file)
            if [[ $# -lt 2 || "$2" == --* ]]; then
                echo "Укажите значение для $1" >&2
                exit 2
            fi
            if [[ "$1" == --load-date ]]; then
                d="$2"
            else
                l="$2"
            fi
            shift 2
            ;;
        *)
            echo "Неизвестный аргумент: $1" >&2
            exit 2
            ;;
    esac
done

if [[ ! "$d" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || ! date -d "$d" +%F >/dev/null 2>&1; then
    echo "Нужна дата в формате --load-date ГГГГ-ММ-ДД" >&2
    exit 2
fi

t="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
r="$(date +%Y%m%d_%H%M%S)_$$"
touch "$l"

run_step() {
    local n="$1"
    shift
    if ! bash "$t/../spark/$n/${n##*/}.sh" "$@"; then
        printf '{"run_id":"%s","load_date":"%s","step":"%s","status":"ERROR"}\n' "$r" "$d" "$n" | tee -a "$l"
        exit 1
    fi
}

run_step raw/customers
run_step raw/products
run_step raw/product_categories
run_step raw/order_items
run_step raw/orders --load-date "$d"
run_step raw/payments --load-date "$d"
run_step raw/events --load-date "$d"
run_step staging/stg_orders --load-date "$d"
run_step staging/stg_payments --load-date "$d"
run_step intermediate/int_orders_with_payments --load-date "$d"
run_step marts/fct_orders --load-date "$d"

exec spark-submit \
    --master spark://spark-master:7077 \
    --name check-orders \
    --deploy-mode client \
    --conf spark.executor.instances=1 \
    --conf spark.executor.cores=1 \
    --conf spark.executor.memory=1g \
    --conf spark.driver.memory=1g \
    --conf spark.dynamicAllocation.enabled=false \
    "$t/check.py" --load-date "$d" --run-id "$r" --log-file "$l"
