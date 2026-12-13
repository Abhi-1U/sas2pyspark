-- MIT License
--
-- Copyright (c) 2026 Abhishek Ulayil
--
-- Permission is hereby granted, free of charge, to any person obtaining a copy
-- of this software and associated documentation files (the "Software"), to deal
-- in the Software without restriction, including without limitation the rights
-- to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
-- copies of the Software, and to permit persons to whom the Software is
-- furnished to do so, subject to the following conditions:
--
-- The above copyright notice and this permission notice shall be included in all
-- copies or substantial portions of the Software.
--
-- THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
-- IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
-- FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
-- AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
-- LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
-- OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
-- SOFTWARE.

--- Standalone Spark 3.5.1 job template for the shared Hive catalog.
return function(defaults,clean)
  local source= [=[
import json
import os
import re
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession, functions as F


]=]..defaults..[=[def create_session() -> SparkSession:
    """Connect to MinIO and the Hive metastore shared with Trino."""
    return (
        SparkSession.builder.appName("sas2pyspark")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_SECRET_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
        .config("spark.sql.warehouse.dir", "s3a://warehouse/")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .enableHiveSupport()
        .getOrCreate()
    )


def parquet_columns(frame: DataFrame) -> DataFrame:
    """Normalize physical column names and reject ambiguous projections."""
    names = [re.sub(r"[^a-z0-9_]", "_", name.lower()) for name in frame.columns]
    names = ["_" + name if name[:1].isdigit() else name for name in names]
    if "" in names or len(set(names)) != len(names):
        raise ValueError(f"Ambiguous Parquet column names: {frame.columns}")
    return frame.toDF(*names)


def write_output(frame: DataFrame, target: str, layouts: Dict[str, List[str]]) -> None:
    """Register an external Hive Parquet table and replace the incoming partitions."""
    spark = frame.sparkSession
    parts = target.lower().split(".")
    if len(parts) == 1:
        parts.insert(0, spark.catalog.currentDatabase())
    if len(parts) != 2 or any(not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", p) for p in parts):
        raise ValueError(f"Invalid Hive target: {target}")
    database, table = parts
    name = ".".join(parts)
    quoted = f"`{database}`.`{table}`"
    output = parquet_columns(frame)
    keys = layouts.get(name)
    if not isinstance(keys, list) or not keys or any(k not in output.columns for k in keys):
        raise ValueError(f"Set SAS2SQL_PARTITIONS for {name} using columns from {output.columns}")
    if len(set(keys)) != len(keys) or len(keys) == len(output.columns):
        raise ValueError(f"{name} requires distinct partition keys and a non-partition column")

    fields = dict(output.dtypes)
    values = [c for c in output.columns if c not in keys]

    def declarations(columns: List[str]) -> str:
        """Render the typed Hive columns in storage order."""
        return ", ".join(f"`{c}` {fields[c]}" for c in columns)

    warehouse = spark.conf.get("spark.sql.warehouse.dir").rstrip("/")
    location = f"{warehouse}/{database}/{table}"
    spark.sql(f"CREATE DATABASE IF NOT EXISTS `{database}`")
    spark.sql(
        f"CREATE EXTERNAL TABLE IF NOT EXISTS {quoted} ({declarations(values)}) "
        f"PARTITIONED BY ({declarations(keys)}) STORED AS PARQUET LOCATION '{location}'"
    )
    # This action reads catalog metadata only. insertInto resolves columns by position.
    details = {row.col_name: row.data_type for row in spark.sql(
        f"DESCRIBE TABLE EXTENDED {quoted}"
    ).collect()}
    catalog_keys = [c.name for c in spark.catalog.listColumns(quoted) if c.isPartition]
    catalog_types = spark.table(quoted).dtypes
    if (details.get("Type") != "EXTERNAL" or details.get("Location", "").rstrip("/") != location
            or "parquet" not in details.get("InputFormat", "").lower()
            or catalog_keys != keys or dict(catalog_types) != fields):
        raise ValueError(f"Existing Hive table layout differs for {name}")
    ordered = output.select(*(c for c, _ in catalog_types))
    ordered.write.insertInto(quoted, overwrite=True)
]=]
  if clean then
    source=source:gsub('def create_session', '# %%%% Spark and MinIO connection\ndef create_session',1)
    source=source:gsub('def parquet_columns', '# %%%% Hive output writer\ndef parquet_columns',1)
    source=source:gsub('"http://minio:9000"','os.environ.get("MINIO_ENDPOINT", "http://minio:9000")',1)
    source=source:gsub('"thrift://hive%-metastore:9083"',
      'os.environ.get("SAS_RUNTIME_METASTORE_URI", "thrift://hive-metastore:9083")',1)
    source=source:gsub('"s3a://warehouse/"','os.environ.get("SAS_RUNTIME_WAREHOUSE", "s3a://warehouse/")',1)
    source=source:gsub('"spark.hadoop.fs.s3a.connection.ssl.enabled", "false"',
      '"spark.hadoop.fs.s3a.connection.ssl.enabled",\n                os.environ.get("MINIO_ENDPOINT", "").startswith("https://")',1)
  end
  return source
end
