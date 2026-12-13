#!/usr/bin/env bash
# MIT License
#
# Copyright (c) 2026 Abhishek Ulayil
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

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
