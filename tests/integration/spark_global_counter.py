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

"""Generate standalone jobs, then verify global and BY counters against Python numbering."""

import argparse
from pathlib import Path
from runpy import run_path
import subprocess
from tempfile import TemporaryDirectory


ROOT = Path(__file__).resolve().parents[2]
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,id,numeric,8,1
WORK,SRC,paid,numeric,8,2
WORK,SRC,dept,character,8,3
WORK,SRC,__sas_range,numeric,8,4
"""
SOURCE = """proc sort data=src out=ordered; by descending paid dept id; run;
data numbered; set ordered; seq_no + 1; run;
data iterations; set src; iteration = _n_; run;
proc sort data=src out=departments; by dept id; run;
data within_dept;
  set departments; by dept;
  if first.dept then seq_no=0;
  seq_no + 1;
run;
"""


def generate(root):
    path = Path(root).resolve()
    path.mkdir(exist_ok=True, parents=True)
    sas, schema, order = [path / f"counter.{suffix}" for suffix in ("sas", "csv", "order.csv")]
    sas.write_text(SOURCE)
    schema.write_text(SCHEMA)
    order.write_text("dataset,sequence,sorted_by,unique_by\nwork.src,id,,id\n")
    for strategy in ("auto", "distributed", "single"):
        job = path / f"global_counter_{strategy}.py"
        options = [] if strategy == "auto" else ["--spark-window-strategy", strategy]
        subprocess.run([
            "lua", ROOT / "cli/sas2pyspark", "-i", sas, "-s", schema, "-t", "pyspark", "-o", job,
            "--observation-order", order, "--spark-lazy-work", "--spark-row-number", "sequential",
            "--standalone", "--fail-on-incomplete", *options,
        ], cwd=ROOT, check=True)
        code = job.read_text()
        compile(code, str(job), "exec")
        assert not any(token in code for token in ("sas_runtime", "addPyFile", "mpmath", "openpyxl"))
        assert "with_running_state" not in code
        if strategy == "single":
            assert "with_row_counter" not in code and "_range_prefix" not in code
            assert code.count("F.count(F.lit(1)).over(Window.orderBy(") == 2
        else:
            assert code.count("SAS.with_row_counter(") == 2
        assert code.count("SAS-WINDOW-001") == (0 if strategy == "distributed" else 2)


def verify(spark, root):
    spark = spark.newSession()
    spark.conf.set("spark.sql.shuffle.partitions", 7)
    data = [(float(i), None if i % 13 == 0 else float(i % 17),
             (None, "B ", "a", "B", "Z")[i % 5], 103.) for i in range(1, 765)]
    ordered = sorted(data, key=lambda r: (r[1] is None, -(r[1] or 0), (r[2] or "").rstrip(), r[0]))
    schema = "id double, paid double, dept string, __sas_range double"
    for strategy, adaptive in (("auto", True), ("single", True), ("distributed", False),
                               ("distributed", True)):
        spark.conf.set("spark.sql.adaptive.enabled", str(adaptive).lower())
        spark.conf.set("spark.sql.exchange.reuse", str(adaptive).lower())
        spark.conf.set("spark.sql.ansi.enabled", str(not adaptive).lower())
        src = spark.createDataFrame(data, schema).repartition(5)
        run = run_path(str(Path(root) / f"global_counter_{strategy}.py"))["run"]
        work, _ = run(spark, inputs={"src": src})
        numbered = work["numbered"]
        rows = sorted(numbered.collect(), key=lambda r: r.seq_no)
        assert [r.id for r in rows] == [r[0] for r in ordered]
        assert [r.seq_no for r in rows] == list(range(1, len(data)+1))
        assert all(r["__sas_range"] == 103. for r in rows)
        assert numbered.columns == ["id", "paid", "dept", "__sas_range", "seq_no"]
        assert all(r.id == r.iteration for r in work["iterations"].collect())
        counts = {}
        for row in sorted(work["within_dept"].collect(), key=lambda r: r.id):
            counts[row.dept] = counts.get(row.dept, 0) + 1
            assert row.seq_no == counts[row.dept]
        if strategy == "distributed":
            plan = numbered._jdf.queryExecution().executedPlan().toString()
            assert "SinglePartition" not in plan, plan
            if not adaptive:
                assert numbered.rdd.getNumPartitions() > 1, plan
        print("PASS standalone counter", strategy, "AQE", adaptive)
    empty, _ = run(spark, inputs={"src": src.limit(0)})
    assert not empty["numbered"].collect()
    assert not empty["iterations"].collect()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--generate", type=Path)
    args = parser.parse_args()
    if args.generate:
        generate(args.generate)
    else:
        from pyspark.sql import SparkSession
        with TemporaryDirectory() as temp:
            generate(temp)
            spark = SparkSession.builder.master("local[2]").getOrCreate()
            try:
                verify(spark, temp)
            finally:
                spark.stop()
