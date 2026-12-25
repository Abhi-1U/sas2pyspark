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

"""Compare frozen standalone compiler output and the current window strategies.

Run --generate JOBS --baseline PATH_TO_OLD_COMPILER_ROOT on the compiler host,
then --jobs JOBS in a local Spark environment. No lakehouse tables are changed.
"""
import argparse
from pathlib import Path
from runpy import run_path
from statistics import median
from subprocess import run
from time import perf_counter
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,id,numeric,8,1
WORK,SRC,paid,numeric,8,2
WORK,SRC,dept,numeric,8,3
"""
CASES = {
    "counter": """proc sort data=src; by descending paid id; run;
data result; set src; pos+1; run;""",
    "dense": "proc rank data=src out=result descending ties=dense; var paid; ranks pos; run;",
    "quartile": "proc rank data=src out=result groups=4; var paid; ranks pos; run;",
    "reuse": """proc sql;
create table totals as select dept as id, sum(paid) as total from src group by dept;
quit;
data analytics.a; set totals; pos=total; run;
data analytics.b; set totals; pos=total*2; run;
data analytics.c; set totals; pos=total*3; run;""",
}


def modes(case):
    if case == "reuse":
        return ("baseline", "auto", "persist")
    return ("baseline", "single", "distributed", "auto")


def generate(folder, baseline):
    folder.mkdir(parents=True, exist_ok=True)
    schema, order = folder / "window.csv", folder / "order.csv"
    schema.write_text(SCHEMA)
    order.write_text("dataset,sequence,sorted_by,unique_by\nwork.src,id,,id\n")
    for case, program in CASES.items():
        source = folder / (case + ".sas")
        source.write_text(program)
        for mode in modes(case):
            job = folder / f"{case}_{mode}.py"
            compiler = (baseline if mode == "baseline" else ROOT) / "cli/sas2pyspark"
            flags = ["--spark-persist-reused"] if mode == "persist" else (
                ["--spark-window-strategy", mode] if mode in ("single", "distributed") else [])
            run(["lua", compiler, "-i", source, "-s", schema, "--observation-order", order,
                 "-t", "pyspark", "--spark-profile", "minio-delta", "--spark-code-style", "clean",
                 "--spark-fidelity", "idiomatic", "--spark-rounding", "idiomatic", "--spark-native-inputs",
                 "--spark-temporal-mode", "native", "--spark-lazy-work", "--retain-macros",
                 "--spark-row-number", "unique", "--collapse-special-missing", "--standalone",
                 "--fail-on-incomplete", "--allow-incomplete", "mpmath,openpyxl",
                 "--spark-schema", "analytics", *flags, "-o", job], check=True)
            text = job.read_text()
            assert "sas_runtime" not in text and "addPyFile" not in text
            compile(text, str(job), "exec")


def measure(spark, folder, size, rounds, cases, cardinality=4096):
    from pyspark.sql import functions as F

    def digest(df):
        # Read both the computed value and its originating ID. count() alone
        # can prune the entire window. Keep checksum sums within signed Long.
        return tuple(df.agg(F.count("*"), F.count("pos"), F.sum("pos"),
                            F.sum(F.pmod(F.xxhash64("id", "pos"), F.lit(1000000007)))).first())

    def invoke(job, src, inspect):
        outputs = {}

        def sink(io, df, name, *dates):
            outputs[name] = digest(df)

        # WORK-only jobs omit the writer from their standalone helper set.
        with patch.object(job["JobIO"], "write", sink, create=True):
            start = perf_counter()
            work, _ = job["run"](spark, inputs={"src": src})
            if "result" in work:
                outputs["result"] = digest(work["result"])
            seconds = perf_counter() - start
        if inspect and "result" in work:
            plan = work["result"]._jdf.queryExecution().executedPlan().toString()
            print("PLAN", inspect, "SinglePartition", "SinglePartition" in plan)
            if inspect == "distributed":
                assert "SinglePartition" not in plan, plan
        return seconds, outputs

    print("SPARK", spark.version, spark.sparkContext.master, "rows", size, "cardinality", cardinality,
          "shuffle", spark.conf.get("spark.sql.shuffle.partitions"),
          "adaptive", spark.conf.get("spark.sql.adaptive.enabled"))
    key = F.col("id")
    src = spark.range(1, size + 1, numPartitions=8).select(
        key.cast("double").alias("id"),
        F.when(key % 31 != 0, (key * 7919 % cardinality).cast("double")).alias("paid"),
        (key % 50003).cast("double").alias("dept")).cache()
    try:
        assert src.count() == size
        print("STATS", src._jdf.queryExecution().optimizedPlan().stats().toString())
        for case in cases:
            variants = modes(case)
            jobs = {v: run_path(str(folder / f"{case}_{v}.py")) for v in variants}
            results, reference = {v: [] for v in variants}, None
            for i in range(rounds + 1):
                shift = i % len(variants)
                for name in variants[shift:] + variants[:shift]:
                    seconds, actual = invoke(jobs[name], src, name if i == 0 else None)
                    if reference is None:
                        reference = actual
                        print("REFERENCE", case, actual)
                    assert actual and actual == reference, (case, name, actual, reference)
                    if i:
                        results[name].append(seconds)
                    print(f"SAMPLE,{size},{cardinality},{case},{name},{i},{seconds:.6f}", flush=True)
            for name, samples in results.items():
                print(f"MEDIAN,{size},{cardinality},{case},{name},{median(samples):.6f}", flush=True)
    finally:
        src.unpersist()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    choice = p.add_mutually_exclusive_group(required=True)
    choice.add_argument("--generate", type=Path)
    choice.add_argument("--jobs", type=Path)
    p.add_argument("--baseline", type=Path)
    p.add_argument("--rows", type=int, default=1000000)
    p.add_argument("--cardinality", type=int, default=4096)
    p.add_argument("--rounds", type=int, default=4)
    p.add_argument("--cases", nargs="+", choices=CASES, default=list(CASES))
    args = p.parse_args()
    if args.generate:
        if not args.baseline:
            p.error("--generate requires a baseline compiler root")
        generate(args.generate, args.baseline)
    else:
        from pyspark.sql import SparkSession
        session = (SparkSession.builder.master("local[4]").config("spark.sql.shuffle.partitions", 8)
                   .config("spark.ui.enabled", False).getOrCreate())
        try:
            measure(session, args.jobs, args.rows, args.rounds, args.cases, args.cardinality)
        finally:
            session.stop()
