#!/usr/bin/env bash
set -eu

p="$(dirname "${BASH_SOURCE[0]}")"
if [[ $# -eq 0 ]]; then
    set -- 2026-03-05 2026-03-06
fi

r=0
for d in "$@"; do
    if bash "$p/run_check.sh" --load-date "$d" --log-file "$p/checks.log"; then
        echo "За $d все проверки пройдены"
    else
        echo "За $d есть ошибки, подробности в checks.log" >&2
        r=1
    fi
done
exit "$r"
