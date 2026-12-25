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

"""Check standalone cache ownership and cleanup with a local Spark session."""
from argparse import ArgumentParser
from pathlib import Path
from runpy import run_path
from subprocess import check_output
from tempfile import TemporaryDirectory
from unittest.mock import patch

PROGRAM = """proc sql;
create table totals as select id, sum(amount) as total from sales group by id;
quit;
data analytics.monthly; set totals; run;
data analytics.yearly; set totals; annual=total*12; run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SALES,id,numeric,8,1
WORK,SALES,amount,numeric,8,2
"""


def stage(root):
    compiler = Path(__file__).resolve().parents[2] / "cli/sas2pyspark"
    with TemporaryDirectory() as tmp:
        program, schema = Path(tmp) / "persist.sas", Path(tmp) / "schema.csv"
        program.write_text(PROGRAM)
        schema.write_text(SCHEMA)
        script = check_output([
            "lua", compiler, "-i", program, "-s", schema, "-t", "pyspark",
            "--standalone", "--fail-on-incomplete", "--spark-lazy-work",
            "--spark-native-inputs", "--spark-persist-reused", "-o", "-",
        ], text=True)
        assert "sas_runtime" not in script
        (root / "persist_job.py").write_text(script)


def verify(spark, root):
    from pyspark import StorageLevel

    job = run_path(str(root / "persist_job.py"))
    sales = spark.createDataFrame([(1., 2.), (2., 4.), (1., 1.)], "id double, amount double")
    outputs, cached = {}, []

    def write(io, frame, name, *dates):
        if name == "analytics.monthly":
            assert frame.storageLevel != StorageLevel.NONE
            cached.append(frame)
        elif fail:
            raise RuntimeError("second write failed")
        outputs[name] = sorted(tuple(row) for row in frame.collect())

    with patch.object(job["JobIO"], "write", write):
        fail = False
        work, _ = job["run"](spark, inputs={"sales": sales})
        assert outputs == {"analytics.monthly": [(1., 3.), (2., 4.)],
                           "analytics.yearly": [(1., 3., 36.), (2., 4., 48.)]}
        assert cached[-1].storageLevel == StorageLevel.NONE
        assert work["totals"].count() == 2

        fail = True
        try:
            job["run"](spark, inputs={"sales": sales})
        except RuntimeError as error:
            assert str(error) == "second write failed"
        else:
            raise AssertionError("expected the write failure to propagate")
        assert cached[-1].storageLevel == StorageLevel.NONE

        # The caller can already own a cache for a logically identical plan.
        fail = False
        prior = work["totals"].persist(StorageLevel.MEMORY_ONLY)
        try:
            prior.count()
            job["run"](spark, inputs={"sales": sales})
            assert prior.storageLevel == StorageLevel.MEMORY_ONLY
        finally:
            prior.unpersist()


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--stage", type=Path, help="Only generate the job for a separate Spark environment")
    args = parser.parse_args()
    if args.stage:
        stage(args.stage)
    else:
        from pyspark.sql import SparkSession

        with TemporaryDirectory() as tmp:
            stage(Path(tmp))
            session = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 2)
                       .getOrCreate())
            try:
                verify(session, Path(tmp))
            finally:
                session.stop()
