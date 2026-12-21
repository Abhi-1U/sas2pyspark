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

"""Compare a sas2pyspark output manifest with materialized Spark tables."""

import argparse
import json
from pathlib import Path
import sys


def verify(spark, manifest):
    """Return schema mismatches using the caller's Spark session and catalog."""
    from pyspark.errors import AnalysisException

    if (not isinstance(manifest, dict) or manifest.get("version") != 1
            or manifest.get("dialect") != "spark" or not isinstance(manifest.get("tables"), list)):
        raise ValueError("Expected a version 1 sas2pyspark Spark output manifest")

    if not manifest["tables"]:
        return ["The output manifest contains no materialized tables to verify"]
    issues = []
    for table in manifest["tables"]:
        parts = table.get("name_parts") if isinstance(table, dict) else None
        if not isinstance(parts, list) or not 1 <= len(parts) <= 2 or any(
            not isinstance(part, str) or not part or "\0" in part for part in parts
        ):
            raise ValueError("Invalid table name in output manifest")
        identifier = ".".join("`" + part.replace("`", "``") + "`" for part in parts)
        columns = table.get("columns")
        if not isinstance(columns, list) or not columns or any(
            not isinstance(column, dict) or column.get("position") != i
            or not isinstance(column.get("name"), str) or not column["name"]
            or column.get("spark_type") not in ("DOUBLE", "BIGINT", "STRING", "BOOLEAN", "BINARY")
            for i, column in enumerate(columns, 1)
        ):
            raise ValueError(f"{identifier} has invalid column descriptors in the manifest")
        try:
            catalog_table = spark.catalog.getTable(identifier)
            if catalog_table.isTemporary or catalog_table.tableType.upper().endswith("VIEW"):
                issues.append(f"{identifier}: expected a materialized table, found {catalog_table.tableType}")
                continue
            actual = spark.table(identifier).dtypes
        except AnalysisException as error:
            issues.append(f"{identifier}: could not read schema ({error.getErrorClass() or str(error)})")
            continue
        if len(actual) != len(columns):
            issues.append(f"{identifier}: expected {len(columns)} columns, found {len(actual)}")
        for i, (column, (name, kind)) in enumerate(zip(columns, actual), 1):
            if column["name"] != name or column["spark_type"] != kind.upper():
                issues.append(
                    f"{identifier} column {i}: expected {column['name']!r} {column['spark_type']}, "
                    f"found {name!r} {kind.upper()}"
                )
    return issues


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--database", help="Current database for unqualified outputs")
    args = parser.parse_args()
    try:
        manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        parser.error(str(error))

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("sas2pyspark schema verification").getOrCreate()
    try:
        if args.database:
            spark.catalog.setCurrentDatabase(args.database)
        issues = verify(spark, manifest)
    except ValueError as error:
        parser.error(str(error))
    finally:
        spark.stop()

    for issue in issues:
        print(issue, file=sys.stderr)
    if issues:
        return 1
    print(f"Verified {len(manifest['tables'])} Spark table schemas")
    return 0


if __name__ == "__main__":
    sys.exit(main())
