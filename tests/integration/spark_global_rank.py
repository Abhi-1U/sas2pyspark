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

"""Exercise standalone PROC RANK with a Python reference and an isolated Spark session."""
import argparse
from datetime import datetime, timedelta
import math
from pathlib import Path
from runpy import run_path
import subprocess
from tempfile import TemporaryDirectory
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,id,numeric,8,1
WORK,SRC,score,numeric,8,2
WORK,SRC,event,date,8,3
WORK,SRC,stamp,datetime,8,4
WORK,SRC,absent,numeric,8,5
WORK,SRC,__sas_rank_value,numeric,8,6
WORK,SRC,__sas_rank_1,numeric,8,7
"""
SOURCE = """proc rank data=src out=pol_rank descending ties=dense;
  var score; ranks pos;
run;
proc rank data=src out=quart groups=4;
  var score; ranks pos;
run;
proc rank data=src out=normalized fraction ties=low;
  var score absent; ranks pos null_rank;
run;
proc rank data=src out=ratio nplus1 descending ties=high;
  var score;
run;
proc rank data=src out=percentile percent descending ties=dense;
  var score event stamp; ranks pos event_pos stamp_pos;
run;
proc rank data=src out=mean_rank;
  var score; ranks pos;
run;
"""


def generate(root):
    path = Path(root).resolve()
    path.mkdir(parents=True, exist_ok=True)
    sas, schema = path / "global_rank.sas", path / "global_rank.csv"
    sas.write_text(SOURCE)
    schema.write_text(SCHEMA)
    for strategy in ("auto", "distributed"):
        job = path / f"global_rank_{strategy}.py"
        subprocess.run([
            "lua", ROOT / "cli/sas2pyspark", "-i", sas, "-s", schema, "-t", "pyspark", "-o", job,
            "--spark-profile", "minio-delta", "--spark-code-style", "clean",
            "--spark-fidelity", "idiomatic", "--spark-native-inputs", "--spark-lazy-work",
            "--spark-temporal-mode", "native", "--spark-timestamp-mode", "ntz",
            "--spark-window-strategy", strategy, "--standalone", "--fail-on-incomplete",
        ], cwd=ROOT, check=True)
        code = job.read_text()
        compile(code, str(job), "exec")
        assert all(token not in code for token in ("sas_runtime", "addPyFile", "mpmath", "openpyxl"))
        assert "SAS.with_global_rank(" in code and "def _range_prefix(" in code
        assert ("SAS.rank_strategies(" in code) == (strategy == "auto")
        assert ("approx_count_distinct" in code) == (strategy == "auto")


def verify_planner(session, root):
    from pyspark.sql import functions as F

    sas = run_path(str(Path(root) / "global_rank_auto.py"))["SAS"]
    choose = sas.rank_strategies
    key = F.col("id")
    # Range supplies optimizer statistics for id. The derived columns need
    # one shared estimate, regardless of their different rank strategies.
    frame = session.range(2_000_000, numPartitions=4).select(
        key, (key % 4096).cast("double").alias("repeated"),
        F.when(key % 31 != 0, (key * 17).cast("double")).alias("near_unique"),
        F.when(key % 10 == 0, key).alias("sparse"))
    with patch.object(frame, "agg", wraps=frame.agg) as aggregate:
        assert choose(frame, {"ID": key}) == {"ID": "single"}
        aggregate.assert_not_called()
        values = {name: F.col(name) for name in frame.columns}
        modes = choose(frame, values)
        assert modes == {
            "id": "single", "repeated": "distributed",
            "near_unique": "single", "sparse": "distributed"}, modes
        aggregate.assert_called_once()
        # A total row count and three estimates. The known id is excluded.
        assert len(aggregate.call_args.args) == 4
    ranked = sas.with_global_rank(frame, "r1", key, ties="DENSE", strategy=modes["id"])
    ranked = sas.with_global_rank(ranked, "r2", values["repeated"], ties="DENSE",
                                  source=frame, strategy=modes["repeated"])
    assert ranked.where("r1 = id + 1 AND r2 = repeated + 1").count() == 2_000_000
    for source, expected in [
            (frame.limit(20), "single"),
            (session.createDataFrame([(1,)], "id long"), "single"),
            (session.range(8_000_000), "distributed")]:
        with patch.object(source, "agg", side_effect=AssertionError("unexpected rank scan")):
            assert choose(source, {"id": key}) == {"id": expected}
    print("PASS standalone rank selection with known, derived, sparse and unknown statistics")


def expected(values, ties, descending=False, method=None):
    clean = [None if isinstance(v, float) and math.isnan(v) else v for v in values]
    present = [v for v in clean if v is not None]
    ordered = sorted(set(present) if ties == "dense" else present, reverse=descending)
    result = []
    for val in clean:
        if val is None:
            result.append(None)
            continue
        ranks = [i for i, x in enumerate(ordered, 1) if x == val]
        pos = {"mean": sum(ranks) / len(ranks), "high": ranks[-1]}.get(ties, ranks[0])
        n = len(ordered)
        result.append({"quart": math.floor(4 * pos / (n + 1)), "fraction": pos / n,
                       "percent": 100 * pos / n, "nplus1": pos / (n + 1)}.get(method, pos))
    return result


def verify(spark, root):
    previous = spark.conf.get("spark.sql.cbo.enabled")
    try:
        spark.conf.set("spark.sql.cbo.enabled", True)
        verify_planner(spark, root)
    finally:
        spark.conf.set("spark.sql.cbo.enabled", previous)
    spark = spark.newSession()
    spark.conf.set("spark.sql.shuffle.partitions", 5)
    scores = [-2., 5., 2., None, 5., 8., 8., 11., 5., 2., 0., -0., float("nan"),
              7., 8., 9., 1., 17., 21., -4., 8., 3., 13., 6.]
    epoch = datetime(1959, 12, 30, 23, 59, 59, 123456)
    events = [None if i == 3 else epoch.date() + timedelta(days=i % 8) for i in range(len(scores))]
    stamps = [None if i == 2 else epoch + timedelta(microseconds=i % 6) for i in range(len(scores))]
    result = {
        "pol_rank": expected(scores, "dense", True),
        "quart": expected(scores, "mean", method="quart"),
        "normalized": expected(scores, "low", method="fraction"),
        "ratio": expected(scores, "high", True, "nplus1"),
        "percentile": expected(scores, "dense", True, "percent"),
        "mean_rank": expected(scores, "mean"),
    }
    schema = ("id double, score double, event date, stamp timestamp_ntz, absent double, "
              "__sas_rank_value double, __sas_rank_1 double")
    data = [(float(i), score, events[i], stamps[i], None, 51., 52.) for i, score in enumerate(scores)]
    for strategy, adaptive in (("auto", "true"), ("distributed", "false")):
        spark.conf.set("spark.sql.adaptive.enabled", adaptive)
        spark.conf.set("spark.sql.exchange.reuse", adaptive)
        spark.conf.set("spark.sql.ansi.enabled", "true" if strategy == "distributed" else "false")
        src = spark.createDataFrame(data, schema).repartition(4)
        run = run_path(str(Path(root) / f"global_rank_{strategy}.py"))["run"]
        work, queries = run(spark, inputs={"src": src})
        assert not queries and set(work) == set(result)
        for table, reference in result.items():
            rows = sorted(work[table].collect(), key=lambda row: row.id)
            assert [r.id for r in rows] == list(range(len(data))), (strategy, table, rows)
            assert [r["score" if table == "ratio" else "pos"] for r in rows] == reference, (strategy, table, rows)
            assert all(r["__sas_rank_value"] == 51. and r["__sas_rank_1"] == 52. for r in rows)
            if table == "normalized":
                assert all(r.null_rank is None for r in rows)
            if table == "percentile":
                assert [r.event_pos for r in rows] == expected(events, "dense", True, "percent")
                assert [r.stamp_pos for r in rows] == expected(stamps, "dense", True, "percent")
                assert dict(work[table].dtypes)["stamp"] == "timestamp_ntz"
        print("PASS standalone PROC RANK", strategy, "AQE and exchange reuse", adaptive)
    empty, _ = run(spark, inputs={"src": src.limit(0)})
    assert not empty["quart"].collect()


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
                       .config("spark.sql.warehouse.dir", Path(tmp, "warehouse").as_uri()).getOrCreate())
            try:
                verify(session, folder)
            finally:
                session.stop()
