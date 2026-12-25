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

"""Execute standalone counted DO guards and sum statements with and without row resets."""
import argparse
from pathlib import Path
from runpy import run_path
import subprocess
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = """libname,memname,name,type,length,varnum
WORK,POLICY,pol_id,numeric,8,1
WORK,POLICY,premium,numeric,8,2
"""
# Deliberately unordered to distinguish the declared row sequence from the physical input.
POLICIES = [(204., 1800.), (201., 1200.), (206., 950.), (202., 2100.), (203., None), (205., 1300.)]
LOCAL = """data forecast;
  set policy(keep=pol_id premium);
  projected = premium;
  do yr = 1 to 5 while (projected < 2000);
    projected = round(projected * 1.15, 0.01);
  end;
  steps = 0;
  do k = 10 to 1 by -3;
    steps + k;
  end;
run;
data snapshots;
  set policy;
  subtotal = 0;
  do i = 10 to 1 by -3 while (i > 1);
    if i = 7 then continue;
    subtotal + i;
    output;
  end;
run;
data guards;
  set policy;
  seen = 0;
  tail_count = 0;
  do j = 1 to 6 until (seen >= 3);
    seen + j;
    if j = 2 then continue;
    tail_count + 1;
  end;
  once = 0;
  do h = 1 to 4 until (once >= 0);
    once + 1;
  end;
  skipped = 0;
  do q = 4 to 2 until (skipped > 0);
    skipped + q;
  end;
  charges = 7;
  recovered = .;
  do m = 1 to 5 while (m <= 4);
    if m = 3 then leave;
    charges + premium;
    recovered + m;
  end;
run;
data nested;
  set policy;
  total = 0;
  do x = 1 to 3 while (total < 10);
    do y = 3 to 1 by -1 until (y = 2);
      if y > 1 then total + y;
    end;
  end;
  turns = 0;
  do while (turns < 2);
    turns + 1;
  end;
  do until (turns >= 4);
    turns + 1;
  end;
run;
"""
RUNNING = """data rolling;
  set policy;
  do j = 1 to 2;
    running + premium;
  end;
run;
data history;
  set policy;
  retain balance 10;
  if pol_id = 204 then balance = 100;
  do k = 1 to 3 while (balance < 5000);
    balance + premium;
    output;
  end;
run;
"""


def compile_job(folder, name, source, ordered=False):
    folder = Path(folder).resolve()
    folder.mkdir(parents=True, exist_ok=True)
    sas, schema, job = (folder / (name + ext) for ext in (".sas", ".csv", ".py"))
    sas.write_text(source)
    schema.write_text(SCHEMA)
    options = []
    if ordered:
        order = folder / (name + "_order.csv")
        order.write_text("dataset,sequence\nwork.policy,pol_id\n")
        options = ["--observation-order", order]
    subprocess.run(["lua", ROOT / "cli/sas2pyspark", "-i", sas, "-s", schema, "-o", job,
                    "-t", "pyspark", "--output-format", "python", "--spark-code-style", "clean",
                    "--spark-profile", "minio-delta", "--spark-fidelity", "idiomatic",
                    "--spark-rounding", "idiomatic", "--spark-native-inputs", "--retain-macros",
                    "--spark-lazy-work", "--spark-row-number", "unique", "--collapse-special-missing",
                    "--standalone", "--fail-on-incomplete", "--allow-incomplete", "mpmath,openpyxl",
                    "--spark-schema", "analytics", "--spark-temporal-mode", "native", *options],
                   cwd=ROOT, check=True)
    code = job.read_text()
    compile(code, str(job), "exec")
    assert all(token not in code for token in ("sas_runtime", "addPyFile", "mpmath", "openpyxl"))


def generate_local(folder):
    compile_job(folder, "counted_local", LOCAL)


def generate_running(folder):
    compile_job(folder, "counted_running", RUNNING, ordered=True)


def generate(folder):
    generate_local(folder)
    generate_running(folder)


def run_job(spark, folder, name):
    run = run_path(str(Path(folder) / (name + ".py")))["run"]
    session = spark.newSession()
    policy = session.createDataFrame(POLICIES, "pol_id double, premium double").repartition(2)
    for ansi in ("false", "true"):
        session.conf.set("spark.sql.ansi.enabled", ansi)
        work, queries = run(session, inputs={"policy": policy})
        assert not queries
        yield ansi, work


def verify_local(spark, folder):
    for ansi, work in run_job(spark, folder, "counted_local"):
        assert set(work) == {"forecast", "snapshots", "guards", "nested"}
        # Failed WHILE leaves the tested index. A missing SAS number remains
        # below 2000 through all five iterations, ending at yr=6.
        rows = work["forecast"].orderBy("pol_id").collect()
        assert rows == [
            (201, 1200, 2098.81, 5, 22, -2),
            (202, 2100, 2100, 1, 22, -2),
            (203, None, None, 6, 22, -2),
            (204, 1800, 2070, 2, 22, -2),
            (205, 1300, 2273.71, 5, 22, -2),
            (206, 950, 1910.81, 6, 22, -2),
        ], (ansi, rows)
        rows = work["snapshots"].select("pol_id", "i", "subtotal").orderBy("pol_id", "i").collect()
        assert rows == [(p, i, total) for p, _ in sorted(POLICIES) for i, total in [(4, 14), (10, 10)]], rows
        # CONTINUE still tests UNTIL. LEAVE preserves the active index.
        # An empty counted range suppresses even an UNTIL body.
        rows = work["guards"].select("pol_id", "j", "seen", "tail_count", "h", "once",
                                     "q", "skipped", "m", "charges", "recovered").orderBy("pol_id").collect()
        assert rows == [(p, 2, 3, 1, 1, 1, 4, 0, 3, 7 + 2 * (premium or 0), 3)
                        for p, premium in sorted(POLICIES)], (ansi, rows)
        rows = work["nested"].select("pol_id", "total", "x", "y", "turns").orderBy("pol_id").collect()
        assert rows == [(p, 10, 3, 2, 4) for p, _ in sorted(POLICIES)], (ansi, rows)
        print("PASS standalone counted WHILE/UNTIL, resets, OUTPUT, LEAVE and CONTINUE, ANSI", ansi)


def verify_running(spark, folder):
    for ansi, work in run_job(spark, folder, "counted_running"):
        assert set(work) == {"rolling", "history"}
        rows = work["rolling"].select("pol_id", "j", "running").orderBy("pol_id").collect()
        assert rows == [(201, 3, 2400), (202, 3, 6600), (203, 3, 6600),
                        (204, 3, 10200), (205, 3, 12800), (206, 3, 14700)], (ansi, rows)
        rows = work["history"].select("pol_id", "k", "balance").orderBy("pol_id", "k").collect()
        assert rows == [(201, 1, 1210), (201, 2, 2410), (201, 3, 3610), (202, 1, 5710),
                        (204, 1, 1900), (204, 2, 3700), (204, 3, 5500)], (ansi, rows)
        print("PASS standalone automatic sum retention across observations, ANSI", ansi)


def verify(spark, folder):
    verify_local(spark, folder)
    verify_running(spark, folder)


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
                       .config("spark.sql.warehouse.dir", Path(tmp, "warehouse").as_uri())
                       .config("spark.sql.shuffle.partitions", 2).getOrCreate())
            try:
                verify(session, folder)
            finally:
                session.stop()
