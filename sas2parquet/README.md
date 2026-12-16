# sas2parquet

Convert a local SAS7BDAT file, CSV or pandas DataFrame into a directory of
Parquet parts. Run the commands below from the repository root. The converter
does not require Lua, Spark or a SAS installation.

## Quick start

```sh
python3 -m venv sas2parquet/.venv
. sas2parquet/.venv/bin/activate
python3 -m pip install -r sas2parquet/requirements.txt
python3 sas2parquet/sas2parquet.py sas2parquet/orders.csv /tmp/orders-example --chunk-size 3
```

The seven-row sample produces three files of 3, 3 and 1 rows, plus an empty
`_SUCCESS` marker. Point readers at the directory. For a SAS file, use

```sh
python3 sas2parquet/sas2parquet.py orders.sas7bdat /tmp/orders-sas \
  --chunk-size 250000 --compression snappy
```

| Option | Meaning |
| --- | --- |
| `--chunk-size ROWS` | Maximum rows per file. Defaults to 100,000. Physical byte size varies. |
| `--compression` | `snappy` (default), `zstd`, `gzip` or `none` |
| `--encoding` | Override the SAS file encoding or CSV UTF-8 default |
| `--string-column NAME` | Keep a CSV column as text. Repeat for multiple columns. |
| `--endpoint URL` | S3-compatible endpoint. Defaults to `MINIO_ENDPOINT` if set. |

## Python API

```python
import pandas as pd
from sas2parquet import convert, write_dataframe

orders = pd.read_csv("sas2parquet/orders.csv", dtype={"postal_code": "string"})
rows, parts = write_dataframe(orders, "/tmp/orders-frame", chunk_size=3)
assert (rows, parts) == (7, 3)

# For large files, stream chunks directly from disk.
rows, parts = convert("orders.sas7bdat", "/tmp/orders-stream", chunk_size=100_000)
```

## MinIO, Spark and Trino

Use an existing bucket. Set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
for MinIO in your environment. The project's Compose stack exposes MinIO
on port 19000 by default. The region defaults to `us-east-1` and can be
set with `AWS_REGION`.

```sh
python3 sas2parquet/sas2parquet.py sas2parquet/orders.csv \
  s3://warehouse/landing/orders-run-01 --endpoint http://127.0.0.1:19000 --chunk-size 3
```

The converter writes plain Parquet. The bundled Trino catalog uses Delta
Lake, which needs a transaction log. Run the following in the Docker Spark
service to read the Parquet files and publish a separate Delta table.

```python
from sas_runtime import create_delta_session

spark = create_delta_session()
df = spark.read.parquet("s3a://warehouse/landing/orders-run-01")
df.write.format("delta").mode("errorifexists").saveAsTable("default.orders_run_01")
```

Query it in Trino with

```sql
SELECT count(*), count(amount), sum(amount)
FROM delta.default.orders_run_01;
```

Expected result for the sample is 7 rows, 6 non-null amounts and a total
of 650. Spark chooses its own Delta file sizes when rewriting the dataset.

## Data contract

- SAS input uses `pyreadstat.read_file_in_chunks` and the file's column
  metadata. Character fields become STRING and numeric fields become DOUBLE.
  This matches generated jobs using `--spark-native-inputs`. Dates, datetimes
  and times keep their numeric SAS values. Numeric missing codes become null.
  Labels and catalog formats are not applied.
- CSV uses two bounded passes through pandas to determine a common schema
  across chunks. Empty fields become null. Text, zero-padded codes and
  entirely empty columns use STRING. Other numeric columns use DOUBLE.
  Use `--string-column` for account numbers or identifiers that need exact
  digits, especially integers above 2^53. For DataFrames, numeric dtypes
  become DOUBLE and other columns become STRING. The index is omitted.
- Column order and spelling are preserved. Rename duplicate names or names
  incompatible with default Delta tables before conversion. A zero-row input
  with a schema produces one empty Parquet file.
- Choose a fresh output path for each run. Existing outputs are rejected.
  Local files are staged before publishing. S3 writes parts directly, so
  wait for `_SUCCESS` before reading. A failed upload can leave partial files.
  Give concurrent writers separate prefixes.

## Tests

```sh
python3 -m unittest discover -s sas2parquet -v
# Optional full comparison against pyreadstat on a small real SAS file
SAS_TEST_FILE=/path/to/test1.sas7bdat python3 -m unittest discover -s sas2parquet -v
# With the repository's Compose stack running and local MinIO credentials set
./sas2parquet/smoke_lakehouse.sh
```

The SAS comparison was tested with [pandas' 10-row, 100-column SAS fixture](https://github.com/pandas-dev/pandas/blob/v2.3.3/pandas/tests/io/sas/data/test1.sas7bdat).
The Docker smoke test uses the bundled CSV, a unique MinIO prefix and a
temporary table. It checks the Parquet chunk sizes and types, then queries
Delta through Trino and cleans up the test table and files.
