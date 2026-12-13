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

"""Compare bounded SHOP jobs in a fresh local Delta warehouse on Spark 3.5.

Pass directories containing the strict Delta and idiomatic Delta or Hive jobs, optionally
followed by a reviewed SHOP refactor using sas_common.write_output.
"""
import argparse
from collections import Counter
import inspect
from pathlib import Path
import runpy
import sys
from tempfile import TemporaryDirectory
from contextlib import ExitStack
from unittest.mock import patch

from pyspark.sql import SparkSession
from sas_runtime import SasSession


def run_suite(spark, folder, unit, reference):
    results = {}
    original = SasSession.write

    def capture(session, frame, dataset, **kwargs):
        print(folder.name, dataset, flush=True)
        key = dataset.lower()
        if key in results:
            raise AssertionError(f"Repeated SHOP output {key}")
        original(session, frame, dataset, **kwargs)
        output = spark.table(dataset)
        schema = [(name.lower(), dtype) for name, dtype in output.dtypes]
        rows = Counter(tuple(row) for row in output.collect())
        if reference is not None and reference[key] != (schema, rows):
            expected, old = reference[key]
            raise AssertionError((key, expected, schema, old - rows, rows - old))
        results[key] = schema, rows

    def local_write(frame, dataset, layouts):
        # Route the reviewed Hive candidate through the same isolated writer.
        SasSession(spark, partitions={}).write(frame, dataset, mode="replace")

    with ExitStack() as stack:
        stack.enter_context(patch.object(SasSession, "write", capture))
        stack.enter_context(patch("sas_runtime.hive.write_output", local_write))
        if (folder / "sas_common.py").exists():
            sys.path.insert(0, str(folder.resolve()))
            stack.callback(sys.path.pop, 0)
            import sas_common
            stack.enter_context(patch.object(sas_common, "write_output", local_write))
        for job in sorted(folder.glob("0[0-6]_*.py")):
            run = runpy.run_path(str(job))["run"]
            args = {"sas_unit": unit} if unit is not None and "sas_unit" in inspect.signature(run).parameters else {}
            run(spark, {}, **args)
    if len(results) != 21 or (reference is not None and results.keys() != reference.keys()):
        raise AssertionError(list(results))
    print(folder.name, len(results), "tables,", sum(sum(rows.values()) for _, rows in results.values()), "rows")
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("strict", type=Path)
    parser.add_argument("idiomatic", type=Path)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--unit", type=float)
    args = parser.parse_args()
    with TemporaryDirectory() as work:
        spark = (SparkSession.builder.master("local[2]").appName("SHOP parity")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.warehouse.dir", Path(work).as_uri())
                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .config("spark.sql.shuffle.partitions", 2)
                 .config("spark.databricks.delta.snapshotPartitions", 1)
                 .config("spark.ui.enabled", "false")
                 .config("spark.ui.showConsoleProgress", "false").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            reference = run_suite(spark, args.strict, args.unit, None)
            run_suite(spark, args.idiomatic, args.unit, reference)
            if args.candidate:
                run_suite(spark, args.candidate, args.unit, reference)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
