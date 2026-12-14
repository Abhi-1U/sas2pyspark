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

"""Regression checks for generated queries and both runtime paths."""
import argparse
import subprocess
from pathlib import Path
from spark_delta_formats import ROOT, LUA, S, F, SparkSession, native, check_reference


def query(spark, program, config=LUA):
    scope = {}
    exec(subprocess.check_output(["lua", "-e", config], input=program, cwd=ROOT, text=True), scope)
    result, = scope["run"](spark, partitions={})
    return result


def verify(spark, reference):
    source = Path(__file__).with_name("format_edges.sas").read_text()
    raw = source.split("datalines;")[1].split(";")[0].strip().splitlines()
    values = [(float(i), None if v == "." else float(v)) for i, v in map(str.split, raw)]
    src = spark.createDataFrame(values, "seq double,x double")
    src.createOrReplaceTempView("src")
    program = source.split("/* BEGIN SHARED */")[1].split("/* END SHARED */")[0]
    rows = native(query(spark, program.replace("create table results as", "")).orderBy("seq"))
    if reference:
        check_reference(rows, reference)
    x = F.col("x")
    output = [(x, "best12."), (x, "percent9."), (x, "commax18.2"), (x, "nlmny20.2"),
              (1, "worddate18."), (1, "mmddyy8."), (1, "ddmmyy8."), (1, "yymmdd6.")]
    inputs = [("01/02/60", "mmddyy8."), ("02/01/60", "ddmmyy8."), ("600102", "yymmdd6."),
              ("JAN60", "monyy5."), ("31DEC1959:23:59:59.875", "datetime22."),
              ("12:34:56.125", "time12."), ("($1,234.50)", "dollar12."),
              ("28.5%", "percent8."), ("1.234,50", "commax12.")]
    direct = native(src.orderBy("seq").select(*(S.put(v, f) for v, f in output),
                                             *(S.input(v, f) for v, f in inputs)))
    dynamic = src.orderBy("seq").select(*(S.putn(v, F.lit(f)) for v, f in output),
                                        *(S.inputn(v, F.lit(f)) for v, f in inputs)).collect()
    cats = native(src.orderBy("seq").select(S.cat(x), S.cats(x), S.catt(x), S.catx("-", x)))
    for row, col, dyn, cat in zip(rows, direct, dynamic, cats):
        assert row[1:2] + row[3:] == col[:] == dyn[:], (row.seq, col[:], dyn[:])
        rendered = row.rendered.strip()
        assert len(rendered) <= 12 and row.joined.rstrip() == "[" + rendered + "]", row
        assert cat[:] == (rendered,) * 4, cat
    assert [row.pct.strip() for row in rows[:4]] == ["29%", "15%", "101%", "(    29%)"]
    assert rows[4].rendered == "3.1415926536" and rows[6].rendered == "1234567890.1"
    assert rows[0][6].strip() == "January 2, 1960"
    assert rows[0][7:] == ("01/02/60", "02/01/60", "600102", 1, 1, 1, 0, -0.125, 45296.125,
                           -1234.5, 0.285, 1234.5), rows[0]
    config = LUA.replace("schema_provider=", "locale='de_DE',schema_provider=").replace(
        "name='seq',type='numeric'", "name='s',type='character',length=32")
    data = spark.createDataFrame([("abc", 2.), ("é", 2.), ("abc", 0.), ("a", 7.)], "s string,x double")
    data.createOrReplaceTempView("src")
    records = query(spark, "data _null_; set src; put s $varying4. x; run;", config)
    assert records.columns == ["line"] and not spark.catalog.tableExists("_null_")
    assert native(records) == native(data.select(S.varying(F.col("s"), x, 4))) == [("ab",), ("é",), ("",), ("a   ",)]
    money = query(spark, "proc sql; select put(1234.5,nlmny16.2) as a, "
                  "putn(1234.5,cats('nlmny','16.2')) as b from src; quit;", config).first()
    assert money.a.strip() == "1.234,50 €" and money.a == money.b, money
    presets = ("en_US", "en_GB", "de_DE", "fr_FR")
    money = spark.range(1).select(*(expr for locale in presets for expr in (
        S.vvalue(1234.5, "nlmny16.2", locale=locale),
        S.putn(1234.5, F.lit("nlmny16.2"), locale=locale)))).first()
    assert money[::2] == money[1::2]
    assert [v.strip() for v in money[::2]] == ["$1,234.50", "£1,234.50", "1.234,50 €", "1 234,50 €"]
    words = native(spark.range(1).select(*(S.put(19158, f"worddate{w}.") for w in (3, 9, 12, 20))))[0]
    assert [v.strip() for v in words] == ["Jun", "June", "Jun 14, 2012", "June 14, 2012"]
    samples = [("1:15 PM", "time8.", 47700), ("12.10.05", "time8.", 43805),
               ("12:78", "time8.", None), ("31FEB2020:00:00:00", "datetime18.", None),
               ("28.5", "percent8.", 28.5), ("(29%)", "percent8.", -0.29),
               ("12-345", "comma8.", 12345), ("01021960", "mmddyy8.", 1)]
    cases = spark.range(1).select(*(expr for v, fmt, _ in samples for expr in
                                   (S.input(v, fmt), S.inputn(v, F.lit(fmt))))).first()
    assert cases[::2] == cases[1::2] == tuple(v for _, _, v in samples), cases[:]
    bad = ["time8.", "datetime22.", "monyy7.", "percent8.", "dollar12."]
    assert native(data.select(*(S.input(F.col("s"), f) for f in bad))) == [(None,) * len(bad)] * 4
    print("Spark format edge comparisons passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--sas-reference")
    args = parser.parse_args()
    session = (SparkSession.builder.master("local[2]").config("spark.sql.ansi.enabled", "true")
               .config("spark.sql.shuffle.partitions", 2).getOrCreate())
    try:
        verify(session, args.sas_reference)
    finally:
        session.stop()
