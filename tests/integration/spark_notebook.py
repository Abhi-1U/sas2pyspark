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

"""Validate and execute interactive standalone notebook cells in a shared PySpark session."""
import argparse
import ast
from contextlib import ExitStack
from datetime import date
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
PROGRAM = """%let factor=2;
libname analytics '/data/analytics';

data sales;
  infile datalines dsd dlm='|' truncover;
  input id amount posted :date9.;
  format posted date9.;
datalines;
1|3|29FEB2024
1|4|01MAR2024
2|5|11MAR2024
;
run;
proc sort data=sales; by id; run;
data adjusted;
  set sales;
run;
data adjusted;
  set adjusted;
  amount=amount*&factor.;
run;
proc sql;
  create table totals as select id, sum(amount) as total from adjusted group by id;
quit;
data analytics.monthly; set totals; run;
data analytics.yearly; set totals; annual=total*12; run;
proc sql;
  select id, total from totals order by id;
quit;
"""


def generate(folder):
    folder = Path(folder).resolve()
    folder.mkdir(parents=True, exist_ok=True)
    sas = folder / "interactive.sas"
    sas.write_text(PROGRAM)
    notebook = folder / "interactive.ipynb"
    subprocess.run([
        "lua", ROOT / "cli/sas2pyspark", "--input", sas, "--output", notebook,
        "--target", "pyspark", "--output-format", "ipynb", "--standalone",
        "--spark-profile", "minio-delta", "--spark-code-style", "clean",
        "--spark-fidelity", "idiomatic", "--spark-rounding", "idiomatic",
        "--spark-native-inputs", "--retain-macros", "--spark-lazy-work",
        "--spark-row-number", "unique", "--collapse-special-missing",
        "--fail-on-incomplete", "--allow-incomplete", "mpmath,openpyxl",
        "--spark-schema", "analytics", "--spark-temporal-mode", "native",
        "--spark-persist-reused",
    ], cwd=ROOT, check=True)
    code_cells(folder)


def code_cells(folder):
    notebook = json.loads((Path(folder) / "interactive.ipynb").read_text())
    assert notebook["nbformat"] == 4
    cells = notebook["cells"]
    first_code = next(i for i, cell in enumerate(cells) if cell["cell_type"] == "code")
    header = "\n".join("".join(cell["source"]) for cell in cells[:first_code])
    for expected in ("--standalone", "--spark-temporal-mode", "native", "--spark-persist-reused",
                     "SAS-LIBNAME-MAPPED", "SEM-SORT-LOGICAL"):
        assert expected in header, expected

    code = []
    for cell in cells:
        if cell["cell_type"] != "code":
            continue
        assert cell["outputs"] == [] and cell["execution_count"] is None
        source = "".join(cell["source"])
        compile(source, "interactive.ipynb", "exec")
        assert not any(isinstance(node, ast.FunctionDef) and node.name == "run"
                       for node in ast.parse(source).body)
        for forbidden in ("sas_runtime", "addPyFile", "import mpmath", "import openpyxl",
                          "parse_args(", ".stop()"):
            assert forbidden not in source, forbidden
        code.append(source)
    # These transformations must be independently executable notebook cells.
    positions = [next(i for i, text in enumerate(code) if assignment in text)
                 for assignment in ("df_sales =", "df_adjusted_v1 =", "df_adjusted =", "df_totals =",
                                    "df_analytics_monthly =", "df_analytics_yearly =")]
    assert positions == sorted(set(positions)), positions
    return code


def verify(spark, folder):
    from pyspark import StorageLevel

    code = code_cells(folder)
    spark = spark.newSession()
    namespace = {"spark": spark, "__name__": "__main__"}

    def execute(factor, fail=False):
        writes = {}

        def capture(io, frame, name, *dates):
            assert namespace["df_totals"].storageLevel != StorageLevel.NONE
            if fail and name == "analytics.yearly":
                raise RuntimeError("simulated notebook write failure")
            writes[name] = sorted(tuple(row) for row in frame.collect())

        with ExitStack() as patches:
            writer = None
            for i, source in enumerate(code):
                # Simulate editing an existing macro default before Run All.
                source = source.replace("SAS_FACTOR: int = 2", f"SAS_FACTOR: int = {factor}")
                exec(compile(source, f"interactive.ipynb[{i}]", "exec"), namespace)
                # Each rerun defines a fresh, self-contained JobIO class.
                if namespace.get("JobIO") is not writer:
                    writer = namespace["JobIO"]
                    patches.enter_context(patch.object(writer, "write", capture))
        return writes

    # Repeat Run All in the same kernel with a different parameter.
    for factor in (2, 3):
        writes = execute(factor)
        assert namespace["spark"] is spark and namespace["SAS_FACTOR"] == factor
        work = namespace["work"]
        assert set(work) == {"sales", "adjusted", "totals"}
        assert dict(work["adjusted"].dtypes)["posted"] == "date"
        assert sorted(row.posted for row in work["sales"].collect()) == [
            date(2024, 2, 29), date(2024, 3, 1), date(2024, 3, 11)]
        totals = [(1., 7. * factor), (2., 5. * factor)]
        assert writes == {"analytics.monthly": totals,
                          "analytics.yearly": [(key, value, 12 * value) for key, value in totals]}
        query, = namespace["queries"]
        assert [tuple(row) for row in query.collect()] == totals
        assert namespace["df_totals"].storageLevel == StorageLevel.NONE

        # Executing only the adjustment cell twice must still read the original
        # amount on both passes. Do not rerun the write cells or recreate inputs.
        adjustment = next(source for source in code if "df_adjusted =" in source)
        exec(compile(adjustment, "adjustment-rerun", "exec"), namespace)
        assert sorted(row.amount for row in namespace["df_adjusted"].collect()) == [
            x * factor for x in (3., 4., 5.)]

    try:
        execute(2, fail=True)
    except RuntimeError as error:
        assert str(error) == "simulated notebook write failure"
    else:
        raise AssertionError("Expected the second write to fail")
    assert namespace["df_totals"].storageLevel == StorageLevel.NONE
    assert spark.range(1).count() == 1
    print("PASS standalone notebook Run All, single-cell reruns, editable macros, dates, SQL and cache cleanup")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--generate", type=Path)
    group.add_argument("--jobs", type=Path)
    args = parser.parse_args()
    if args.generate:
        generate(args.generate)
    else:
        from pyspark.sql import SparkSession

        with TemporaryDirectory() as tmp:
            folder = args.jobs or Path(tmp)
            if not args.jobs:
                generate(folder)
            session = (SparkSession.builder.master("local[2]")
                       .config("spark.sql.catalogImplementation", "in-memory")
                       .config("spark.sql.shuffle.partitions", 2)
                       .config("spark.sql.warehouse.dir", Path(tmp, "warehouse").as_uri()).getOrCreate())
            try:
                verify(session, folder)
            finally:
                session.stop()
