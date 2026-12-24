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

"""Run --generate DIR [--standalone] at the repository root, then --jobs DIR with PySpark 3.5.1."""
import argparse
from pathlib import Path
import runpy
import subprocess
from tempfile import TemporaryDirectory

SCHEMA = """libname,memname,name,type,length,varnum
WORK,SEED,id,numeric, 8, 1
WORK,SEED,x,numeric, 8, 2
WORK,SEED,s,character, 8, 3
WORK,SHORT,id,numeric,8,1
WORK,SHORT,y,character,2,2
WORK,WIDE,Y,character,8,1
WORK,WIDE,id,numeric,8,2
WORK,SPARSE,id,numeric,8,1
"""
ROWS = [(1., None, "        "), (2., -2., "ab,c    "), (3., 3., "éx      ")]
# Current conversion limits. Check that these fail with actionable diagnostics.
LIMITS = {
    "hugearray": ("array a[1000000];", "SEM-ARRAY"),
    "hugerange": ("array a[*] v1-v1000000;", "SEM-ARRAY"),
    "hugetemp": ("array a[1000000] _temporary_ (1000000*1);", "SEM-ARRAY"),
}
# Check exact storage blanks for fixed-width assignments, including UTF-8 boundaries.
WIDTH_CASES = {
    "setfirst": ("data setfirst; set sparse short wide; run;",
                 [("  ",), ("AB",), ("é",), ("  ",)]),
    "setdeclared": ("data setdeclared; length y $4; set short wide sparse; run;",
                    [("    ",), ("AB  ",), ("éxy",), ("    ",)]),
    "setfilter": ("data setfilter; length y $2; set wide(where=(y='éxy')); run;",
                  [("é",)]),
    "width": ("length y $2 z $1; y=s; z=s;",
              [("  ", " "), ("ab", "a"), ("é", " ")]),
    "inferredwidth": ("if id=1 then y='ok'; else y=s; s=y; z=s;",
                      [("ok", "ok      "), ("ab", "ab      "), ("é", "é      ")]),
    "branchwidth": ("""length y $3 z $10;
        if id>1 then do;
            if id=2 then do; y=upcase(s); end;
            else do; y=s; end;
        end;
        else y='x';
        z=y;""", [("x  ", "x         "), ("AB,", "AB,       "), ("éx", "éx       ")]),
}
# Expected values in ID order. Ignore trailing SAS storage blanks in other cases.
CASES = {
    **WIDTH_CASES,
    "power": ("y=-2**2; z=2**3**2;", [(-4, 512)]*3),
    "missing": ("if x<0 then y=1; else y=0;", [(1,), (1,), (0,)]),
    "assignment": ("y=x; x=99; z=y+1;", [(None,None), (-2, -1), (3, 4)]),
    "division": ("y=x/(x-3);", [(None,), (.4,), (None,)]),
    "branch": ("if x then y=1; else y=0;", [(0,), (1,), (1,)]),
    "aggregate": ("y=sum(x,.); z=nmiss(x,.);", [(None, 2), (-2, 1), (3, 1)]),
    "unicode": ("y=klength(s); z=lengthn(s);", [(1, 0), (4, 4), (2, 3)]),
    "scan": ("y=scan(s, -1,',');", [("",), ("c",), ("éx",)]),
    "quote": ("""y="O'Brien";""", [("O'Brien",)]*3),
    "calendar": ("y=year(yyq(24, 1)); z=year(datejul(24001));", [(2024, 2024)]*3),
    "dateparts": ("y=year('01jan24'd); z=year(mdy(1,1,24));", [(2024, 2024)]*3),
    "dateboundary": ("y=year(yyq(49,1)); z=year(yyq(50,1));", [(2049, 1950)]*3),
    "sqlsimple": ("proc sql; create table sqlsimple as select id, case x when 3 then 7 when -2 then 8 end as y from seed; quit;", [(None,), (8,), (7,)]),
    "regex": ("y=prxmatch('/x/',s); z=prxmatch('/x/','😀x');", [(0, 5), (0, 5), (3, 5)]),
    "bytepair": ("y=rank(byte(65)); z=rank(byte(233));", [(65, 233)]*3),
    # The direct probes below also call this job's helpers with other arguments.
    "probes": ("""pattern='/x/';
        y=tzoneoff(0); z=tzones2u(0); local_time=tzoneu2s(0);
        matchpos=prxmatch(pattern,'éx'); octet=rank(byte(233));""",
        [(19800, -19800, 19800, 3, 233)]*3),
    "sqlsum": ("proc sql; create table sqlsum as select id, sum(x, 1) as y from seed; quit;", [(1,), (-1,), (4,)]),
    "sqlcase": ("proc sql; create table sqlcase as select id, case when x<0 then 1 else 0 end as y from seed; quit;", [(1,), (1,), (0,)]),
}
MODES = ("strict", "idiomatic")


def programs(mode):
    # Idiomatic assignments convert predicates to SAS numbers. Missing x
    # compares below zero and equals an ordinary missing value.
    expected = "SEM-ASSIGN" if mode == "strict" else [(1, 1), (1, 0), (0, 0)]
    bounds = ("if 0<=x<=2 then y=1; else y=0; if -2<=x<=3 then z=1; else z=0;"
              if mode == "strict" else "y=(0<=x<=2); z=(-2<=x<=3);")
    return CASES | LIMITS | {
        "bounds": (bounds, [(0, 0), (0, 1), (0, 1)]),
        "boolassign": ("y=(x<0); z=(x=.);", expected),
    }


def generate(root, standalone=False):
    root.mkdir(parents=True, exist_ok=True)
    schema = root / "seed.csv"
    schema.write_text(SCHEMA)
    errors = []
    flags = ["--standalone"] if standalone else []
    for mode in MODES:
        for name, (body, expected) in programs(mode).items():
            source = root / (name + ".sas")
            source.write_text(body if body.startswith(("proc ", "data ")) else f"data {name}; set seed; {body} run;")
            job = root / f"{name}_{mode}.py"
            job.unlink(missing_ok=True)
            result = subprocess.run(["lua", "cli/sas2pyspark", "-i", source, "-s", schema,
                                     "-t", "pyspark", "--spark-profile", "generic", *flags,
                                     "--spark-fidelity", mode, "--yearcutoff", "1950", "-o", job],
                                    capture_output=True, text=True, timeout=15)
            if isinstance(expected, str):
                if result.returncode != 1 or expected not in result.stderr or job.exists():
                    errors.append((job.name, "expected " + expected, result.stderr))
                continue
            if result.returncode:
                errors.append((job.name, result.stderr.strip()))
                continue
            try:
                compile(job.read_bytes(), str(job), "exec")
            except SyntaxError as e:
                errors.append((job.name, str(e)))
    return errors


def execute(root, warehouse):
    from pyspark.sql import SparkSession
    # Standalone jobs expose only the helpers used by their SAS source.
    sas = runpy.run_path(str(root / "probes_idiomatic.py"))["SAS"]
    spark = (SparkSession.builder.master("local[2]").appName("SAS review")
             .config("spark.sql.catalogImplementation", "in-memory")
             .config("spark.sql.warehouse.dir", warehouse.as_uri())
             .config("spark.sql.shuffle.partitions", 2).config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "+05:30").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    errors = []
    try:
        spark.createDataFrame(ROWS, "id double,x double,s string").createOrReplaceTempView("seed")
        spark.createDataFrame([(1.,)], "id double").createOrReplaceTempView("sparse")
        spark.createDataFrame([(2., "AB")], "id double,y string").createOrReplaceTempView("short")
        spark.createDataFrame([("éxy", 3.), (None, 4.)], "Y string,id double").createOrReplaceTempView("wide")
        for mode in MODES:
            spark.sql(f"CREATE DATABASE review_{mode}")
            spark.catalog.setCurrentDatabase(f"review_{mode}")
            for name, (_, expected) in programs(mode).items():
                if isinstance(expected, str):
                    continue
                job = root / f"{name}_{mode}.py"
                if not job.exists():
                    errors.append((job.name, "no generated file"))
                    continue
                try:
                    runpy.run_path(str(job))["run"](spark)
                    fields = ["y", "z"][:len(expected[0])]
                    if name == "probes":
                        fields.extend(["local_time", "matchpos", "octet"])
                    rows = spark.table(name).orderBy("id").select(*fields).collect()
                    actual = [tuple(row) for row in rows]
                    if name not in WIDTH_CASES:
                        actual = [tuple(x.rstrip(" ") if isinstance(x, str) else x for x in row) for row in rows]
                    if actual != expected:
                        errors.append((job.name, actual, expected))
                except Exception as exc:
                    errors.append((job.name, type(exc).__name__, str(exc)[:300]))
        from pyspark.sql import functions as F
        probes = {
            "session_offset": (sas.tzoneoff(0.), 19800),
            "negative_offset": (sas.tzoneoff(0., "-03:30"), -12600),
            "invalid_offset": (sas.tzoneoff(0., "+18:01"), None),
            "to_utc": (sas.tzones2u(0.), -19800),
            "from_utc": (sas.tzoneu2s(0.), 19800),
            "named_offset": (sas.tzoneoff(0., "Asia/Kolkata"), 19800),
            "pattern_udf": (sas.prxmatch(F.lit("/x/"), "éx"), 3),
            "byte_roundtrip": (sas.rank(sas.byte(233)), 233),
        }
        for name, (expr, expected) in probes.items():
            actual = spark.range(1).select(expr).first()[0]
            if actual != expected:
                errors.append((name, actual, expected))
    finally:
        spark.stop()
    return errors


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--generate", type=Path)
    group.add_argument("--jobs", type=Path)
    parser.add_argument("--standalone", action="store_true",
                        help="Inline only the helpers each job uses and their dependencies")
    args = parser.parse_args()
    if args.standalone and not args.generate:
        parser.error("--standalone is a generation option")
    with TemporaryDirectory() as tmp:
        failures = generate(args.generate, args.standalone) if args.generate else execute(args.jobs, Path(tmp))
    for failure in failures:
        print("FAIL", failure)
    print(len(failures), "failures")
    raise SystemExit(bool(failures))
