#!/usr/bin/env bash
# Run against this repository's local Docker Compose stack.
set -euo pipefail
cd "$(dirname "$0")"
compose=(docker compose -f ../docker/lakehouse/compose.yaml)
id="sas2parquet_$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
endpoint="http://127.0.0.1:${LAKEHOUSE_S3_PORT:-19000}"
: "${AWS_ACCESS_KEY_ID:?Set the local MinIO access key}"
: "${AWS_SECRET_ACCESS_KEY:?Set the local MinIO secret key}"
python3 sas2parquet.py orders.csv "s3://warehouse/$id/raw" --endpoint "$endpoint" --chunk-size 3
"${compose[@]}" exec -T spark python - "$id" < smoke_spark.py
