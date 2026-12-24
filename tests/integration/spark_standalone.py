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

"""Execute standalone Delta-profile jobs on a PySpark-only driver and workers.

In a clean virtual environment with just PySpark 3.5.1 and its dependencies,
run `env -u PYTHONPATH python -I tests/integration/spark_standalone.py`.
For persistent writes, also pass --delta and provide the Delta 3.2 jars via
PYSPARK_SUBMIT_ARGS. All data stays in a temporary local warehouse.
"""

import argparse
import ast
import os
import runpy
import subprocess
import sys
import warnings
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

COMPILER = Path(__file__).resolve().parents[2] / "cli/sas2pyspark"
SOURCE = """proc sql;
select n, sqrt(n) as root, fact(n) as factorial,
       putn(n, fmt) as rendered, beta(n, 2) as skipped
from sample;
quit;
"""
MUTATIONS = """data default.published; set sample; run;
proc sql;
update default.published set n=n+10 where n=1;
delete from default.published where n=4;
quit;
"""
EXPORT = """proc export data=unavailable outfile="report.xlsx" dbms=xlsx replace;
sheet="Monthly";
run;
proc export data=sample outfile="report.csv" dbms=csv replace;
run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SAMPLE,n,numeric,8,1
WORK,SAMPLE,fmt,character,12,2
"""


def check_isolation(_=None):
    for name in ("sas_runtime", "mpmath", "openpyxl", "et_xmlfile"):
        assert find_spec(name) is None, f"Use a clean PySpark environment without {name}"


def check_imports(source, filename):
    """Check the job and the embedded module sources, including unexecuted branches."""
    tree = ast.parse(source, filename=filename)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and not node.level:
            modules = [node.module]
        elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
              and node.func.id == "_load_sas_runtime"):
            for name, text in ast.literal_eval(node.args[1]).items():
                check_imports(text, name)
            continue
        else:
            continue
        for module in modules:
            assert module.split(".")[0] != "sas_runtime", f"{filename}:{node.lineno} imports {module}"


def generate(job, mode, program=SOURCE):
    # Move only the generated script to the execution environment.
    with TemporaryDirectory() as staging:
        source, schema = Path(staging) / "query.sas", Path(staging) / "schema.csv"
        source.write_text(program)
        schema.write_text(SCHEMA)
        flags = ["--spark-lazy-work"] if mode == "idiomatic" else []
        result = subprocess.run([
            "lua", COMPILER, "-i", source, "-s", schema, "-t", "pyspark",
            "--spark-profile", "minio-delta", "--spark-fidelity", mode, *flags,
            "--standalone", "-o", "-",
        ], cwd=staging, check=True, stdout=subprocess.PIPE)
        check_imports(result.stdout, job.name)
        job.write_bytes(result.stdout)


def verify(spark, directory, options):
    # Check the Python executor environment before any job can ship its runtime.
    spark.sparkContext.parallelize([0, 1], 2).foreach(check_isolation)
    sample = spark.createDataFrame([(1., "date9."), (4., "yymmdd10.")], "n double, fmt string")
    sample.createOrReplaceTempView("sample")

    # Exercise both SQL UDF registration and direct Column expressions in one
    # session. Defer actions until both generated modules have been loaded.
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always", RuntimeWarning)
        strict = runpy.run_path(str(directory / "strict.py"))["run"]
        sql_result, = strict(spark, partitions={})
        lazy = runpy.run_path(str(directory / "idiomatic.py"))["run"]
        _, (column_result,) = lazy(spark, inputs={"sample": sample}, partitions={})
    assert sum("BETA requires mpmath" in str(w.message) for w in seen) == 2
    for result in (sql_result, column_result):
        assert dict(result.dtypes)["skipped"] == "double"
        rows = result.orderBy("n").collect()
        assert [tuple(row) for row in rows] == [
            (1., 1., 1., "02JAN1960", None),
            (4., 2., 24., "1960-01-05", None),
        ], rows

    # No schema or Spark table is supplied for the skipped Excel export.
    workbook = directory / "report.xlsx"
    workbook.write_bytes(b"existing workbook")
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always", RuntimeWarning)
        export = runpy.run_path(str(directory / "export.py"))["run"]
        export(spark, partitions={})
    assert sum("requires openpyxl" in str(w.message) for w in seen) == 1
    assert workbook.read_bytes() == b"existing workbook"
    csv = (directory / "report.csv").read_text().splitlines()
    assert csv[0] == "n,fmt" and sorted(csv[1:]) == ["1,date9.", "4,yymmdd10."], csv

    if options.delta:
        mutate = runpy.run_path(str(directory / "mutations.py"))["run"]
        mutate(spark, inputs={"sample": sample}, partitions={})
        assert spark.sql("DESCRIBE DETAIL default.published").first()["format"] == "delta"
        rows = spark.table("default.published").select("n").collect()
        assert [row.n for row in rows] == [11.], rows

    check_isolation()
    spark.sparkContext.parallelize([0, 1], 2).foreach(check_isolation)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--delta", action="store_true", help="Also test Delta writes, UPDATE and DELETE")
    args = parser.parse_args()
    check_isolation()
    os.environ["PYSPARK_PYTHON"] = sys.executable
    with TemporaryDirectory() as temp:
        directory = Path(temp)
        for mode in ("strict", "idiomatic"):
            generate(directory / f"{mode}.py", mode)
        generate(directory / "export.py", "strict", EXPORT)
        builder = (SparkSession.builder.master("local[2]").appName("Standalone jobs")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.warehouse.dir", (directory / "warehouse").as_uri())
                   .config("spark.ui.enabled", "false")
                   .config("spark.sql.shuffle.partitions", 2))
        if args.delta:
            assert find_spec("delta") is None, "Use Delta jars without the delta-spark Python package"
            generate(directory / "mutations.py", "idiomatic", MUTATIONS)
            builder = (builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                       .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                       .config("spark.databricks.delta.snapshotPartitions", 2))
        # Local Python workers inherit the launch directory as an import
        # location even when the driver runs under python -I.
        previous = Path.cwd()
        os.chdir(directory)
        try:
            spark = builder.getOrCreate()
            spark.sparkContext.setLogLevel("ERROR")
            try:
                verify(spark, directory, args)
            finally:
                spark.stop()
        finally:
            os.chdir(previous)
    print("Standalone SQL and Column jobs passed" + (" with Delta mutations" if args.delta else ""))


if __name__ == "__main__":
    main()
