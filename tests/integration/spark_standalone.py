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
from importlib import import_module
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from pyspark.sql import SparkSession

COMPILER = Path(__file__).resolve().parents[2] / "cli/sas2pyspark"
SOURCE = """proc sql;
select n, sqrt(n) as root, fact(n) as factorial,
       putn(n, fmt) as rendered, prxmatch(pattern, fmt) as matchpos,
       beta(n, 2) as skipped
from sample;
quit;
"""
MUTATIONS = """data default.published; set sample; run;
proc sql;
update default.published set n=n+10 where n=1;
delete from default.published where n=4;
quit;
"""
REPLACEMENTS = """data events;
input id day :date9. amount active;
format day date9.;
datalines;
1 01JAN2026 4 1
1 01JAN2026 9 0
1 02JAN2026 . 0
2 03JAN2026 2 0
;
run;
proc sort data=events out=kept nodupkey dupout=dups; by id day; run;
data totals;
  set kept; by id;
  retain flag first_day;
  format first_day date9.;
  if first.id then do;
    flag=0; first_day=day; n_missing=0; total=0;
  end;
  if missing(amount) then n_missing+1;
  else total+amount;
  if active then flag=1;
  if last.id then output;
  keep id first_day flag n_missing total;
run;
data default.ranked; set totals; run;
data prior; set default.ranked; run;
data default.ranked;
  merge default.ranked(in=a) sample(in=b rename=(n=id) keep=n);
  by id;
  if not a then do; total=0; n_missing=0; end;
  matched=b;
run;
proc sort data=default.ranked; by descending total id; run;
data default.ranked; set default.ranked; position+1; run;
"""
EXPORT = """proc export data=unavailable outfile="report.xlsx" dbms=xlsx replace;
sheet="Monthly";
run;
proc export data=sample(keep=n fmt) outfile="report.csv" dbms=csv replace;
run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SAMPLE,n,numeric,8,1
WORK,SAMPLE,fmt,character,12,2
WORK,SAMPLE,pattern,character,12,3
"""


def check_isolation(task=None):
    for name in ("sas_runtime", "mpmath", "openpyxl", "et_xmlfile"):
        assert find_spec(name) is None, f"Use a clean PySpark environment without {name}"
    if task is not None:
        assert find_spec("standalone_strict_job") is None, "Driver module leaked to worker"


def check_helpers(source, filename, program):
    """Require ordinary Python definitions and no runtime package delivery."""
    tree = ast.parse(source, filename=filename)
    forbidden = {"sas_runtime", "mpmath", "openpyxl", "et_xmlfile", "zipfile", "zipimport", "importlib"}
    if program != EXPORT:  # CSV export uses a temporary directory for its output.
        forbidden.add("tempfile")
    definitions = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            assert not node.level, f"{filename}:{node.lineno} uses a relative import"
            modules = [node.module]
        else:
            if isinstance(node, ast.FunctionDef):
                definitions.add(node.name.rsplit("_", 1)[-1])
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name):
                    assert node.func.id not in {"__import__", "exec", "eval", "compile"}, filename
                if isinstance(node.func, ast.Attribute):
                    assert node.func.attr not in {"addPyFile", "import_module"}, filename
            continue
        for module in modules:
            assert module.split(".")[0] not in forbidden and not module.startswith("_sasrt_"), \
                f"{filename}:{node.lineno} imports {module}"
    unused = definitions & {"mort", "compfuzz", "prxchange"}
    assert not unused, f"{filename} includes unused helpers {unused}"
    for helper in ("fact", "prxmatch"):
        assert (helper in definitions) == (program == SOURCE), (filename, helper)


def generate(job, mode, program=SOURCE):
    # Move only the generated script to the execution environment.
    with TemporaryDirectory() as staging:
        source, schema = Path(staging) / "query.sas", Path(staging) / "schema.csv"
        source.write_text(program)
        schema.write_text(SCHEMA)
        flags = ["--spark-lazy-work"] if mode == "idiomatic" else []
        if program == REPLACEMENTS:
            flags.extend(["--spark-native-inputs", "--spark-temporal-mode", "native", "--retain-macros"])
        result = subprocess.run([
            "lua", COMPILER, "-i", source, "-s", schema, "-t", "pyspark",
            "--spark-profile", "minio-delta", "--spark-fidelity", mode, *flags,
            "--standalone", "--fail-on-incomplete", "--allow-incomplete", "mpmath,openpyxl", "-o", "-",
        ], cwd=staging, check=True, stdout=subprocess.PIPE)
        check_helpers(result.stdout, job.name, program)
        job.write_bytes(result.stdout)


def verify(spark, directory, options):
    # Check the Python executor environment before any job can ship its runtime.
    spark.sparkContext.parallelize([0, 1], 2).foreach(check_isolation)
    sample = spark.createDataFrame([(1., "date9.", "/[0-9]+/"), (4., "yymmdd10.", "/mm/")],
                                   "n double, fmt string, pattern string")
    sample.createOrReplaceTempView("sample")

    # Exercise both SQL UDF registration and direct Column expressions in one
    # session. Defer actions until both generated modules have been loaded.
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always", RuntimeWarning)
        # A named import lets cloudpickle choose a module reference if the
        # generated helpers aren't self-contained. Only the driver sees it.
        sys.path.insert(0, str(directory / "driver"))
        try:
            strict = import_module("standalone_strict_job")
        finally:
            sys.path.pop(0)
        sql_result, = strict.run(spark, partitions={})
        lazy = runpy.run_path(str(directory / "idiomatic.py"))["run"]
        _, (column_result,) = lazy(spark, inputs={"sample": sample}, partitions={})
    assert sum("BETA requires mpmath" in str(w.message) for w in seen) == 2
    for result in (sql_result, column_result):
        assert dict(result.dtypes)["skipped"] == "double"
        rows = result.orderBy("n").collect()
        assert [tuple(row) for row in rows] == [
            (1., 1., 1., "02JAN1960", 5., None),
            (4., 2., 24., "1960-01-05", 3., None),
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

        replace = runpy.run_path(str(directory / "replacements.py"))["run"]
        for version in range(2):
            work, _ = replace(spark, inputs={"sample": sample})
            assert "position" not in work["prior"].columns and work["prior"].count() == 2
            assert [r.amount for r in work["dups"].collect()] == [9.]
            assert all(not c.startswith("__sas_") for c in work["events"].columns)
            result = spark.table("default.ranked")
            assert dict(result.dtypes)["first_day"] == "date"
            rows = result.orderBy("position").collect()
            assert [(r.id, r.total, r.flag, r.n_missing, r.matched, r.position) for r in rows] == [
                (1., 4., 1., 1., 1., 1.), (2., 2., 0., 0., 0., 2.), (4., 0., None, 0., 1., 3.)
            ], rows
            assert str(rows[0].first_day) == "2026-01-01"
            assert spark.sql("DESCRIBE HISTORY default.ranked").count() == version + 1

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
        (directory / "driver").mkdir()
        generate(directory / "driver" / "standalone_strict_job.py", "strict")
        generate(directory / "idiomatic.py", "idiomatic")
        generate(directory / "export.py", "strict", EXPORT)
        builder = (SparkSession.builder.master("local[2]").appName("Standalone jobs")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.warehouse.dir", (directory / "warehouse").as_uri())
                   .config("spark.ui.enabled", "false")
                   .config("spark.sql.shuffle.partitions", 2))
        if args.delta:
            assert find_spec("delta") is None, "Use Delta jars without the delta-spark Python package"
            generate(directory / "mutations.py", "idiomatic", MUTATIONS)
            generate(directory / "replacements.py", "idiomatic", REPLACEMENTS)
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
                with patch.object(spark.sparkContext, "addPyFile",
                                  side_effect=AssertionError("Standalone jobs may not ship packages")):
                    verify(spark, directory, args)
            finally:
                spark.stop()
        finally:
            os.chdir(previous)
    print("Standalone SQL and Column jobs passed" + (" with Delta mutations" if args.delta else ""))


if __name__ == "__main__":
    main()
