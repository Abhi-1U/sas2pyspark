#!/usr/bin/env bash
set -euo pipefail

compose_file="$(cd -- "$(dirname -- "$0")" && pwd)/compose.yaml"
compose=(docker compose -f "$compose_file")

"${compose[@]}" exec -T spark spark-submit /workspace/docker/lakehouse/smoke_spark.py
version="$("${compose[@]}" exec -T trino trino --output-format TSV --execute 'SELECT version()')"
if [[ "$version" != 474 ]]; then
    printf 'Expected Trino 474, got %s\n' "$version" >&2
    exit 1
fi
actual="$("${compose[@]}" exec -T trino trino --output-format TSV \
    --execute 'SELECT CAST(order_count AS BIGINT), CAST(total AS BIGINT) FROM delta.lakehouse_smoke.totals')"
if [[ "$actual" != $'2\t40' ]]; then
    printf 'Unexpected Delta result from Trino: %s\n' "$actual" >&2
    exit 1
fi
printf 'Trino %s read the Spark-written Delta table: 2 rows, total 40.\n' "$version"
