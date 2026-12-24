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

"""Verify standalone model output against analytical examples in local Spark."""
import argparse
from math import isclose, log, sqrt
from pathlib import Path
from runpy import run_path
from subprocess import run
from tempfile import TemporaryDirectory
from unittest.mock import patch


PROGRAM = """
proc reg data=obs; model y=x; run; quit;
proc reg data=obs noprint outest=fitted; model y=x; run;
proc score data=obs score=fitted out=scored type=parms predict; var x y; run;
proc score data=obs score=weights out=factors; var x y; run;
proc reg data=obs noprint; model y=x; output out=fit p=expected r=err; run;
proc glm data=obs; class grp; model y=grp / solution; run;
proc genmod data=obs; model y=x / dist=normal link=identity; run;
proc mixed data=obs; class id; model y=x / solution; random intercept / subject=id; run;
proc logistic data=cases; model flag(event='1')=x; run;
proc logistic data=cases descending; model flag=x; output out=prob p=p1; run;
proc logistic data=classes; model label=x / link=glogit; run;
proc phreg data=durations; model duration*flag(0)=x / ties=breslow; run;
proc lifetest data=durations outsurv=curve; time duration*flag(0); run;
proc lifetest data=durations; time duration; strata x; run;
proc princomp data=points; var x y; run;
proc princomp data=points n=1 std prefix=PC out=scaled; var x y; run;
proc cluster data=points method=ward; var x; id name; run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,OBS,id,numeric,8,1
WORK,OBS,grp,character,2,2
WORK,OBS,x,numeric,8,3
WORK,OBS,y,numeric,8,4
WORK,CASES,x,numeric,8,1
WORK,CASES,flag,numeric,8,2
WORK,CLASSES,x,numeric,8,1
WORK,CLASSES,label,character,2,2
WORK,DURATIONS,duration,numeric,8,1
WORK,DURATIONS,flag,numeric,8,2
WORK,DURATIONS,x,numeric,8,3
WORK,POINTS,name,character,2,1
WORK,POINTS,x,numeric,8,2
WORK,POINTS,y,numeric,8,3
WORK,WEIGHTS,_TYPE_,character,8,1
WORK,WEIGHTS,_NAME_,character,8,2
WORK,WEIGHTS,x,numeric,8,3
WORK,WEIGHTS,y,numeric,8,4
"""


def generate(directory):
    directory.mkdir(exist_ok=True, parents=True)
    (directory / "examples.sas").write_text(PROGRAM)
    (directory / "schema.csv").write_text(SCHEMA)
    (directory / "domains.csv").write_text("dataset,id,type,value,column_name\nwork.weights,_name_,character,F1,risk\n")
    for mode in ("idiomatic", "strict"):
        flags = ["--spark-lazy-work", "--spark-native-inputs", "--spark-schema", "analytics",
                 "--spark-row-number", "unique", "--spark-rounding", "idiomatic"] if mode == "idiomatic" else []
        path = directory / (mode + ".py")
        run(["lua", "cli/sas2pyspark", "-i", directory / "examples.sas", "-s", directory / "schema.csv",
             "--target", "pyspark", "--standalone", "--fail-on-incomplete", "--spark-code-style", "clean",
             "--transpose-domains", directory / "domains.csv",
             "--spark-fidelity", mode, "--retain-macros", "--spark-profile", "minio-delta",
             "--collapse-special-missing", *flags, "-o", path], cwd=Path(__file__).resolve().parents[2], check=True)
        code = path.read_text()
        compile(code, str(path), "exec")
        for dep in ("sas_runtime", "addPyFile", "openpyxl", "mpmath", "numpy", "scipy", "stats_anova",
                    "model_hash", "stats_ttest", "stats_srs", "report_print", "forecast_esm"):
            assert dep not in code, dep


def close(value, expected):
    assert isclose(value, expected, rel_tol=1e-6, abs_tol=1e-8), (value, expected)


def verify(spark, directory, delta=False):
    values = [(float(i), "A " if offset < 0 else "B", x, 5 + offset + 2*x + noise)
              for i, offset in enumerate([-3, -1, 1, 3])
              for x, noise in [(-1., 1), (0., -2), (1., 1)]]
    values.append((1., " ", None, None))
    cases = [(x, float(i < count)) for x, count in [(0., 1), (1., 3)] for i in range(4)]
    classes = [(x, v) for x, counts in [(0., (1, 2, 3)), (1., (3, 2, 1))]
               for v, count in zip("ABC", counts) for _ in range(count)]
    frames = {
        "obs": spark.createDataFrame(values, "id double, grp string, x double, y double"),
        "weights": spark.createDataFrame([("SCORE","F1",1.,2.), ("MEAN","",0.,5.), ("STD","",1.,2.)],
                                          "_TYPE_ string, _NAME_ string, x double, y double"),
        "cases": spark.createDataFrame(cases, "x double, flag double"),
        "classes": spark.createDataFrame(classes, "x double, label string"),
        "durations": spark.createDataFrame([(1.,1.,0.), (1.,1.,1.), (2.,0.,0.), (2.,0.,0.)],
                                            "duration double, flag double, x double"),
        "points": spark.createDataFrame([("a",0.,0.), ("b",1.,2.), ("c",5.,10.), ("d",None,1.)],
                                         "name string, x double, y double")
    }
    for name, frame in frames.items():
        frame.createOrReplaceTempView(name)
    for mode in ("idiomatic", "strict"):
        scope = run_path(str(directory / (mode + ".py")))
        if mode == "idiomatic":
            work, reports = scope["run"](spark, inputs=frames)
        elif delta:
            # Use only the isolated test catalog and never replace existing tables.
            targets = ("fitted", "scored", "factors", "fit", "prob", "curve", "scaled")
            if any(spark.catalog.tableExists(name) for name in targets):
                raise RuntimeError("Run model Delta tests in a fresh local catalog")
            reports = scope["run"](spark)
            work = {name: spark.table(name) for name in targets}
            for name in targets:
                assert spark.sql("DESCRIBE DETAIL " + name).first()["format"] == "delta"
        else:
            work = {}

            def write(_session, frame, name, **_options):
                target = name.split(".")[-1]
                work[target] = frame
                if target == "fitted":
                    frame.createOrReplaceTempView(target)

            try:
                with patch.object(scope["SasSession"], "write", write):
                    reports = scope["run"](spark)
            finally:
                spark.catalog.dropTempView("fitted")
        assert len(reports) == 10, len(reports)
        for index in [0, 2]:
            fit = {r.Variable: r for r in reports[index].collect()}
            close(fit["Intercept"].Estimate, 5.)
            close(fit["x"].Estimate, 2.)
            close(fit["x"].RootMSE, sqrt(8.4))
            close(fit["x"].RSquare, 32./116)
            close(fit["x"].StdErr, sqrt(8.4/8))
            assert fit["x"].N == 12 and fit["x"].ErrorDF == 10
        weights = work["fitted"].first()
        assert weights._TYPE_ == "PARMS" and weights._MODEL_ == "MODEL1"
        close(weights.Intercept, 5.)
        close(weights.y, -1.)
        close(weights.x, 2.)
        for dataset, label in [("scored", "MODEL1"), ("fit", "expected")]:
            rows = work[dataset].collect()
            assert len(rows) == 13
            for r in rows:
                if r.x is None:
                    assert r[label] is None
                else:
                    close(r[label], 5. + 2*r.x)
                    if dataset == "fit":
                        close(r.err, r.y - r[label])
        for r in work["factors"].collect():
            if r.x is None:
                assert r.risk is None
            else:
                close(r.risk, r.x + r.y - 5)
        glm = {r.Variable: r.Estimate for r in reports[1].collect()}
        close(glm["Intercept"], 7.)
        close(glm["grp=A"], -4.)
        mixed = {r.Variable: r for r in reports[3].collect()}
        close(mixed["Intercept"].Estimate, 5.)
        close(mixed["x"].Estimate, 2.)
        close(mixed["x"].ResidualVariance, 24/7)
        close(mixed["x"].SubjectVariance, 20/3 - 8/7)
        binary = {r.Variable: r for r in reports[4].collect()}
        close(binary["Intercept"].Estimate, -log(3))
        close(binary["x"].Estimate, 2*log(3))
        close(binary["x"].StdErr, sqrt(8/3))
        for r in work["prob"].collect():
            close(r.p1, .25 + .5*r.x)
        multi = {(r.Response, r.Variable): r.Estimate for r in reports[5].collect()}
        close(multi["A", "Intercept"], -log(3))
        close(multi["A", "x"], 2*log(3))
        close(multi["B", "Intercept"], log(2/3))
        close(multi["B", "x"], log(3))
        cox = reports[6].first()
        close(cox.HazardRatio, 3.)
        close(cox.Estimate, log(3))
        close(cox.StdErr, sqrt(2))
        curve = work["curve"].orderBy("duration").collect()
        assert len(curve) == 3 and [r._AT_RISK_ for r in curve] == [4., 4., 2.]
        close(curve[1].SURVIVAL, .5)
        close(curve[1].SDF_STDERR, .25)
        close(curve[2].SURVIVAL, .5)
        assert curve[2]._CENSOR_ == 1 and curve[1]._EVENTS_ == 2
        terminal = [r for r in reports[7].collect() if r.SURVIVAL == 0.]
        assert len(terminal) == 2 and all(r.SDF_STDERR == 0. for r in terminal)
        pca = [r for r in reports[8].collect() if r.Component == "Prin1"]
        assert len(pca) == 2
        for r in pca:
            close(r.Eigenvalue, 2.)
            close(r.Loading, 1/sqrt(2))
            close(r.Proportion, 1.)
        for r in work["scaled"].collect():
            if r.x is None:
                assert r.PC1 is None
            else:
                close(r.PC1, (r.x - 2) / sqrt(7))
        ward = reports[9].orderBy("Size").collect()
        assert len(ward) == 2 and {ward[0].Left, ward[0].Right} == {"a", "b"}
        close(ward[0].Delta, .5)
        close(ward[1].Delta, 13.5)
        close(ward[1].RSquared, 0.)
        # A completely separated training set has no finite logistic fit.
        separated = spark.createDataFrame([(0.,0.), (1.,1.)], "x double, flag double")
        try:
            scope["model_logistic"](separated, "flag", ["x"], "1", False, False, False)
        except ValueError as exc:
            assert "separation" in str(exc), exc
        else:
            raise AssertionError("Accepted a separated logistic fit")
        try:
            scope["model_ward"](spark.range(513), ["id"], False)
        except ValueError as exc:
            assert "512" in str(exc), exc
        else:
            raise AssertionError("Ward driver limit was ignored")
        print("PASS", mode, "ten model procedures, predictions, parameters and survival curves", flush=True)


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--delta", action="store_true", help="Use local Delta writes with supplied Spark jars")
    args = parser.parse_args()
    with TemporaryDirectory() as scratch:
        folder = Path(scratch)
        generate(folder)
        builder = (SparkSession.builder.master("local[2]")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.warehouse.dir", (folder / "warehouse").as_uri())
                   .config("spark.sql.shuffle.partitions", 2))
        if args.delta:
            builder = (builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                       .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                       .config("spark.databricks.delta.snapshotPartitions", 2))
        session = builder.getOrCreate()
        try:
            with patch.object(session.sparkContext, "addPyFile", side_effect=AssertionError("Package delivery")):
                verify(session, folder, delta=args.delta)
        finally:
            session.stop()
