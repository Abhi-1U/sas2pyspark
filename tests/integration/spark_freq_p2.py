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

"""Execute PROC FREQ cell counts and Pearson statistics with standalone PySpark."""
from math import erfc, isclose, sqrt
from pathlib import Path
from runpy import run_path
from subprocess import check_output
from tempfile import TemporaryDirectory
from unittest.mock import patch

SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,grp,numeric,8,1
WORK,SRC,color,character,4,2
WORK,SRC,band,character,2,3
WORK,SRC,w,numeric,8,4
"""
BASIC = """
proc freq data=src;
  by descending grp;
  weight w;
  tables color / out=counts;
  tables color*band / out=matrix outpct chisq;
run;
"""
EXTRA = """
data good; set src; if grp<3; run;
proc freq data=good noprint;
  weight w;
  tables grp*color*band / out=strata outpct outexpect chisq;
  output out=stats pchi;
run;
proc freq data=good order=freq;
  weight w;
  tables color band / out=choice(drop=percent rename=(count=visits)) outcum;
run;
proc freq data=good;
  weight w;
  tables grp*color*band / out=native outpct;
  tables color / out=inclusive missing chisq;
run;
proc freq data=good noprint;
  weight w;
  tables grp*color*band / chisq;
  output out=prob(keep=grp p_pchi rename=(p_pchi=p)) pchi;
run;
"""


def generate(directory):
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "schema.csv").write_text(SCHEMA)
    for mode in ("strict", "idiomatic"):
        flags = ["--spark-lazy-work", "--spark-native-inputs", "--retain-macros"] if mode == "idiomatic" else []
        program = directory / (mode + ".sas")
        program.write_text(BASIC + (EXTRA if mode == "idiomatic" else ""))
        code = check_output([
            "lua", "cli/sas2pyspark", "-i", program, "-s", directory / "schema.csv", "-t", "pyspark",
            "--spark-profile", "minio-delta", "--spark-fidelity", mode, "--spark-code-style", "clean",
            "--collapse-special-missing", "--standalone", "--fail-on-incomplete", *flags, "-o", "-"
        ], text=True, cwd=Path(__file__).resolve().parents[2])
        assert all(token not in code for token in ("sas_runtime", "addPyFile", "mpmath", "openpyxl"))
        compile(code, mode, "exec")
        (directory / (mode + ".py")).write_text(code)


def verify(spark, directory):
    source = spark.createDataFrame([
        (1., "A", "a", 1.), (1., "A ", "b", 3.), (1., "B", "a", 4.), (1., "B", "b", 2.),
        (1., None, "a", 8.), (1., "C", "c", 0.), (1., "D", "d", None),
        (2., "B", "a", 2.), (2., "A", "b", 2.),
        (3., "A", "a", -1.), (3., "B", "b", 2.),
        (4., "A", "a", 1.5), (4., "A", "b", 3.5),
    ], "grp double, color string, band string, w double")
    source.createOrReplaceTempView("src")

    def pearson(frame, groups):
        values = {row.grp: row for row in frame.collect()}
        assert set(values) == groups, values
        for i, size, missing, stat in [(1, 10, 8, 5/3), (2, 4, 0, 4)]:
            row = values[i]
            assert (row.N, row.NMISS, row.DF_PCHI) == (size, missing, 1), row
            assert isclose(row["_PCHI_"], stat) and isclose(row.P_PCHI, erfc(sqrt(stat/2))), row
        if 4 in groups:
            assert values[4]["_PCHI_"] is None and values[4].P_PCHI is None

    for mode in ("strict", "idiomatic"):
        scope = run_path(str(directory / (mode + ".py")))
        if mode == "idiomatic":
            work, queries = scope["run"](spark, inputs={"src": source})
        else:
            work = {}

            def capture(session, frame, name, **kwargs):
                work[name] = frame

            with patch.object(scope["SasSession"], "write", capture):
                queries = scope["run"](spark)
        # The strict write hook sees the original SAS padding. The returned
        # idiomatic WORK frames have already normalized blank strings to null.
        missing = None if mode == "idiomatic" else ""
        rows = [(r.grp, r.color.rstrip() if r.color is not None else None, r.COUNT, r.PERCENT)
                for r in work["counts"].collect()]
        assert rows == [
            (4, "A", 5, 100), (3, "A", -1, None), (3, "B", 2, None), (2, "A", 2, 50), (2, "B", 2, 50),
            (1, missing, 8, None), (1, "A", 4, 40), (1, "B", 6, 60),
        ], rows
        cell = work["matrix"].where("grp=1 AND trim(color)='A' AND trim(band)='a'").first()
        assert (cell.COUNT, cell.PERCENT, cell.PCT_TABL, cell.PCT_ROW, cell.PCT_COL) == (1, 10, 10, 25, 20), cell
        pearson(queries[0], {1, 2, 4})
        print("PASS", mode, "standalone FREQ BY, WEIGHT, missing counts and Pearson test")

    pearson(work["stats"], {1, 2})
    for name in ("strata", "native"):
        row = work[name].where("grp=1 AND trim(color)='A' AND trim(band)='a'").first()
        assert isclose(row.PERCENT, 100/14)
        assert (row.PCT_TABL, row.PCT_ROW, row.PCT_COL) == (10, 25, 20), row
        if name == "strata":
            assert row.EXPECTED == 2, row
    assert len(queries) == 3
    assert [(r.color.rstrip(), r.COUNT) for r in queries[1].collect()] == [("", 8), ("B", 8), ("A", 6)]
    assert work["choice"].columns == ["band", "visits", "CUM_FREQ", "CUM_PCT"]
    choice = [(r.band.strip(), r.visits, r.CUM_FREQ, r.CUM_PCT) for r in work["choice"].collect()]
    assert choice == [("a", 15, 15, 1500/22), ("b", 7, 22, 100)], choice
    overall = queries[2].first()
    assert (overall.N, overall.NMISS, overall.DF_PCHI) == (22, 0, 2)
    assert isclose(overall["_PCHI_"], 4/11), overall
    assert isclose(sum(row.PERCENT for row in work["inclusive"].collect()), 100)
    assert work["prob"].columns == ["grp", "p"]
    assert isclose(work["prob"].where("grp=2").first().p, erfc(sqrt(2)))
    print("PASS standalone FREQ multiway, OUTEXPECT, OUTCUM, ORDER=FREQ and OUTPUT PCHI")


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    with TemporaryDirectory() as tmp:
        directory = Path(tmp)
        generate(directory)
        session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.warehouse.dir", tmp).config("spark.sql.shuffle.partitions", "2")
                   .getOrCreate())
        try:
            verify(session, directory)
        finally:
            session.stop()
