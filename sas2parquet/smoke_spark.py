"""Run inside the Compose Spark service via smoke_lakehouse.sh."""

import json
import os
import re
import sys
from urllib.request import Request, urlopen

import boto3
from pyspark.sql import functions as F
from sas_runtime import create_delta_session


def trino(sql):
    request = Request("http://trino:8080/v1/statement", data=sql.encode(),
                      headers={"X-Trino-User": "sas2parquet"})
    while request:
        with urlopen(request, timeout=60) as response:
            page = json.load(response)
        if "error" in page:
            raise RuntimeError(page["error"]["message"])
        yield from page.get("data", [])
        request = page.get("nextUri")


def main():
    name = sys.argv[1]
    if not re.fullmatch(r"sas2parquet_[0-9a-f]{32}", name):
        raise ValueError("Expected a unique smoke-test name")
    root = f"s3a://warehouse/{name}"
    bucket = boto3.resource("s3", endpoint_url=os.environ["MINIO_ENDPOINT"]).Bucket("warehouse")
    spark = create_delta_session()
    try:
        spark.sparkContext.setLogLevel("WARN")
        frame = spark.read.parquet(root + "/raw")
        sizes = sorted(r["count"] for r in frame.groupBy(F.input_file_name()).count().collect())
        assert sizes == [1, 3, 3], sizes
        assert frame.dtypes == [("order_id", "double"), ("customer", "string"),
                                ("region", "string"), ("postal_code", "string"), ("amount", "double")]
        print(f"Spark {spark.version} read Parquet chunks {sizes} from MinIO")
        frame.write.format("delta").option("path", root + "/delta").saveAsTable(f"default.{name}")
        try:
            rows = list(trino(f"""
                SELECT count(*), count(amount), sum(amount), min(postal_code),
                       count_if(customer = 'Zoë')
                FROM delta.default.{name}
            """))
            assert rows == [[7, 6, 650.0, "00123", 1]], rows
            print("Trino read Spark's Delta table:", rows)
        finally:
            spark.sql(f"DROP TABLE default.{name}")
    finally:
        spark.stop()
        bucket.objects.filter(Prefix=name + "/").delete()


if __name__ == "__main__":
    main()
