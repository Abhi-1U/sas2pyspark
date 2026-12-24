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

"""Check statistical reports and transformations against small analytical examples."""
from math import isclose, sqrt
from pathlib import Path
from runpy import run_path
from subprocess import run
from tempfile import TemporaryDirectory
from unittest.mock import patch


PROGRAM = """
proc univariate data=observations; var x; run;
proc univariate data=observations noprint; var x;
  output out=quantiles n=n median=middle p90=high; run;
proc corr data=observations; var x y; run;
proc corr data=observations noprint outp=matrix; var x y; run;
proc stdize data=observations method=std out=scaled; var x; run;
proc standard data=observations mean=10 std=2 out=transformed; by grp; var x; run;
proc surveyselect data=observations out=sample method=srs seed=123 sampsize=2 stats; run;
proc surveyselect data=observations out=selection method=srs seed=123 samprate=.5 outall;
  strata grp; run;
proc surveymeans data=observations; var x; weight wt; run;
proc ttest data=observations h0=3.5; var x; run;
proc ttest data=observations; class grp; var x; run;
proc npar1way data=observations wilcoxon; class grp; var x; run;
proc anova data=observations; class grp; model x=grp; run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,OBSERVATIONS,id,numeric,8,1
WORK,OBSERVATIONS,grp,character,3,2
WORK,OBSERVATIONS,x,numeric,8,3
WORK,OBSERVATIONS,y,numeric,8,4
WORK,OBSERVATIONS,wt,numeric,8,5
"""


def generate(directory):
    directory.mkdir(exist_ok=True, parents=True)
    (directory / "examples.sas").write_text(PROGRAM)
    (directory / "schema.csv").write_text(SCHEMA)
    for mode in ("idiomatic", "strict"):
        flags = ["--spark-lazy-work", "--spark-native-inputs", "--spark-schema", "analytics",
                 "--spark-row-number", "unique", "--spark-rounding", "idiomatic"] if mode == "idiomatic" else []
        path = directory / (mode + ".py")
        run(["lua", "cli/sas2pyspark", "-i", directory / "examples.sas", "-s", directory / "schema.csv",
             "--target", "pyspark", "--standalone", "--fail-on-incomplete", "--spark-code-style", "clean",
             "--spark-fidelity", mode, "--retain-macros", "--spark-profile", "minio-delta",
             "--collapse-special-missing", *flags, "-o", path], cwd=Path(__file__).resolve().parents[2], check=True)
        code = path.read_text()
        compile(code, str(path), "exec")
        assert not any(dep in code for dep in ("sas_runtime", "addPyFile", "openpyxl", "mpmath", "numpy", "scipy"))


def verify(spark, directory):
    data = [(float(i), "A " if i <= 2 else ("A" if i == 3 else "B"),
             float(i), float(2*i), float(i)) for i in range(1, 7)]
    data.append((7., "B", None, 20., 2.))
    source = spark.createDataFrame(data, "id double, grp string, x double, y double, wt double")
    source.createOrReplaceTempView("observations")
    for mode in ("idiomatic", "strict"):
        scope = run_path(str(directory / (mode + ".py")))
        if mode == "idiomatic":
            work, reports = scope["run"](spark, inputs={"observations":source})
        else:
            work = {}

            def write(_session, frame, name, **_options):
                work[name.split(".")[-1]] = frame

            with patch.object(scope["SasSession"], "write", write):
                reports = scope["run"](spark)
        assert len(reports) == 7, len(reports)
        profile = reports[0].first()
        assert (profile.N, profile.NMiss, profile.Mean, profile.Median, profile.Q1, profile.Q3) == (6, 1, 3.5, 3.5, 2, 5)
        assert tuple(work["quantiles"].first()) == (6, 3.5, 6)
        pair = next(r for r in reports[1].collect() if r.Variable == "x" and r.WithVariable == "y")
        assert pair.N == 6 and isclose(pair.Pearson, 1) and pair.Prob < 1e-15, pair
        matrix = {r._NAME_: r for r in work["matrix"].collect() if r._TYPE_ == "CORR"}
        assert isclose(matrix["x"].y, 1.) and isclose(matrix["y"].x, 1.)
        scaled = work["scaled"].orderBy("id").collect()
        assert isclose(scaled[0].x, -2.5/sqrt(3.5)) and scaled[-1].x is None
        assert [r.x for r in work["transformed"].orderBy("id").collect()] == [8.,10.,12.,8.,10.,12.,None]
        sample = work["sample"].collect()
        assert len(sample) == len({r.id for r in sample}) == 2
        assert all(isclose(r.SelectionProb, 2/7) and r.SamplingWeight == 3.5 for r in sample)
        selected = [r.grp.rstrip() for r in work["selection"].collect() if r.Selected]
        assert sorted(selected) == ["A","A","B","B"], selected
        survey = reports[2].first()
        assert (survey.N, survey.SumWgt, survey.Sum) == (6., 21., 91.), survey
        residual_ss = sum((i * (i - 91/21))**2 for i in range(1, 7))
        assert isclose(survey.Mean, 91/21) and isclose(survey.StdErr, sqrt(residual_ss * 6/5) / 21), survey
        one = reports[3].first()
        assert one.DF == 5 and one.tValue == 0 and one.Probt == 1
        assert isclose(one.UpperCL, 3.5 + sqrt(3.5/6) * 2.5705818356363146)
        two = reports[4].collect()
        assert len(two) == 2 and all(isclose(r.Probt, .02131164112875673) for r in two), two
        ranks = {r.Test:r for r in reports[5].collect()}
        assert isclose(ranks["Kruskal-Wallis"].Statistic, 27/7)
        assert isclose(ranks["Kruskal-Wallis"].Prob, .04953461343562674)
        assert isclose(ranks["Wilcoxon Z"].Prob, .0808555983700523)
        model = next(r for r in reports[6].collect() if r.Source == "Model")
        assert model.DF == 1 and isclose(model.FValue, 13.5) and isclose(model.ProbF, .02131164112875673), model
        print("PASS", mode, "nine statistical procedures, named outputs and report values", flush=True)


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    with TemporaryDirectory() as scratch:
        folder = Path(scratch)
        generate(folder)
        session = SparkSession.builder.master("local[2]").getOrCreate()
        try:
            verify(session, folder)
        finally:
            session.stop()
