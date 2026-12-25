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

"""Compare shared SAS code, Spark-Delta, native Columns and dynamic kernels."""
import argparse
import csv
import math
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F
from sas_runtime import functions as S
from sas_runtime import numeric, format_registry

ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local result=require('sas2pyspark').transpile(io.read('*a'),{
 dialect='pyspark',spark_profile='minio-delta',
 schema_provider={src={{name='seq',type='numeric'},{name='x',type='numeric'},{name='y',type='numeric'}}}
})
for _,d in ipairs(result.diagnostics) do io.stderr:write(d.code,' ',d.message,'\\n') end
assert(result.ok)
io.write(result.sql.python)
"""


def native(df):
    plan = df._jdf.queryExecution().executedPlan().toString()
    assert "Python" not in plan, plan[:500]
    return df.collect()


def check_reference(rows, path):
    with open(path, encoding="utf-8-sig", newline="") as stream:
        records = [{k.lower(): v.strip() for k, v in row.items()} for row in csv.DictReader(stream)]
    assert len(records) == len(rows)
    for row, ref in zip(rows, records):
        for name, actual in row.asDict().items():
            expected = ref[name.lower()]
            if isinstance(actual, str):
                ok = actual.strip() == expected
            elif actual is None:
                ok = expected in ("", ".")
            else:
                ok = math.isclose(actual, float(expected), abs_tol=1e-12)
            assert ok, (row.seq, name, actual, expected)


def verify_date_formats(spark):
    # 29 February 2024, day 60 of a leap year.
    from datetime import date
    day = (date(2024, 2, 29) - date(1960, 1, 1)).days
    expected = {"date9.": "29FEB2024", "yymmn6.": "202402", "mmyyn6.": "022024",
                "julian7.": "2024060", "b8601da8.": "20240229", "ddmmyyd10.": "29-02-2024",
                "yymm7.": "2024M02", "yymmdds10.": "2024/02/29", "year4.": "2024"}
    native_row = spark.range(1).select(*(S.put(day, f) for f in expected)).first()
    dynamic_row = spark.range(1).select(*(S.putn(day, F.lit(f)) for f in expected)).first()
    assert tuple(native_row) == tuple(dynamic_row) == tuple(expected.values())
    assert spark.range(1).select(S.input("20240229", "b8601da8."),
                                 S.input("29FEB2024", "date9.")).first() == (day, day)


def verify_year_month(spark):
    from datetime import date
    epoch = date(1960, 1, 1)
    dates = [date(2026, 1, 15), date(2024, 2, 29), date(2025, 12, 31), date(1959, 12, 1)]
    orders = spark.createDataFrame(
        [(float((d - epoch).days),) for d in dates] + [(None,)], "order_date double")
    orders.createOrReplaceTempView("calendar_orders")
    program = """
        data calendar_day;
            format year_month yymmn6.;
            year_month = mdy(01,15,2026);
        run;
        data calendar_text;
            set calendar_day;
            displayed = vvalue(year_month);
            explicit = put(year_month,yymmn6.);
            abbreviated = put(year_month,yymmn4.);
        run;
        data order_months;
            set calendar_orders;
            format year_month yymmn6.;
            year_month = mdy(month(order_date),10,year(order_date));
            displayed = vvalue(year_month);
        run;
    """
    for mode in ("idiomatic", "strict"):
        lazy = mode == "idiomatic"
        options = f"spark_fidelity='{mode}',spark_lazy_work={str(lazy).lower()}"
        config = LUA.replace("spark_profile='minio-delta'", options)
        config = config.replace("schema_provider={src=", "schema_provider={calendar_orders={{name='order_date',type='numeric',format='date9.'}},src=")
        scope = {}
        exec(subprocess.check_output(["lua", "-e", config], cwd=ROOT, input=program, text=True), scope)
        result = scope["run"](spark, inputs={"calendar_orders": orders}) if lazy else scope["run"](spark)
        frame = result[0]["calendar_text"] if lazy else spark.table("calendar_text")
        rows = frame.collect()
        assert rows == [(24121.0, "202601", "202601", "2601")], (mode, rows)
        derived = result[0]["order_months"] if lazy else spark.table("order_months")
        rows = derived.orderBy("order_date").collect()
        assert len(rows) == len(dates) + 1 and rows[0].year_month is None, (mode, rows)
        for row, d in zip(rows[1:], sorted(dates)):
            assert row.year_month == (d.replace(day=10) - epoch).days, (mode, row)
            assert row.displayed == d.strftime("%Y%m"), (mode, row)


def verify_order_date_types(spark):
    from datetime import date
    epoch = date(1960, 1, 1)
    inputs = ["2026-01-15", "2024-02-29", "2025-12-31", None]
    expected = [(float((date.fromisoformat(v).replace(day=10) - epoch).days), v[:7].replace("-", ""))
                if v else (None, "     .") for v in inputs]
    for kind in ("date", "timestamp", "string", "character"):
        values = list(inputs)
        want = list(expected)
        if kind in ("string", "character"):
            values += ["invalid", "2026-02-30", "15JAN2026", "20240229", "2025-12-31 23:59:59"]
            want += [expected[3], expected[3], *expected[:3]]
            if kind == "string":
                values += ["24121", "20240229junk", " "]
                want += [expected[0], expected[3], expected[3]]
        orders = spark.createDataFrame(list(enumerate(values)), "seq long, order_date string")
        if kind == "timestamp":
            orders = orders.withColumn("order_date", F.concat("order_date", F.lit(" 23:59:59")).cast(kind))
        elif kind == "date":
            orders = orders.withColumn("order_date", F.col("order_date").cast(kind))
        orders.createOrReplaceTempView("typed_orders")
        field = "type='character',length=32" if kind == "character" else "type='numeric'"
        schema = "typed_orders={{name='seq',type='numeric'},{name='order_date'," + field + "}}"
        for mode in ("idiomatic", "strict"):
            target = f"months_{kind}_{mode}"
            program = f"""
                data {target};
                    set typed_orders;
                    format year_month yymmn6.;
                    year_month = mdy(month(order_date),10,year(order_date));
                    displayed = vvalue(year_month);
                run;
            """
            lazy = mode == "idiomatic"
            options = f"spark_fidelity='{mode}',spark_lazy_work={str(lazy).lower()}"
            config = LUA.replace("spark_profile='minio-delta'", options)
            config = config.replace("schema_provider={", "schema_provider={" + schema + ",")
            scope = {}
            exec(subprocess.check_output(["lua", "-e", config], cwd=ROOT, input=program, text=True), scope)
            if lazy:
                frame = scope["run"](spark, inputs={"typed_orders": orders})[0][target]
            else:
                scope["run"](spark)
                frame = spark.table(target)
            rows = frame.orderBy("seq").collect()
            assert [(r.year_month, r.displayed) for r in rows] == want, (kind, mode, rows)
            if kind == "character":
                assert [r.order_date for r in rows] == values


def verify_checkout_month(spark):
    from datetime import date
    from sas_runtime.session import SasSession

    source = """
        data work.test;
            set work.test;
            format checkout_yearmonth yymmn6.;
            if missing(checkout_date) or checkout_date = '' then do;
                checkout_yearmonth = '';
            end;
            else do;
                checkout_yearmonth = mdy(month(checkout_date),15,year(checkout_date));
            end;
        run;
    """

    def compile_job(mode, lazy=False, character=False):
        field = "type='character',length=32" if character else "type='numeric'"
        schema = '["work.test"]={{name="id",type="numeric"},{name="checkout_date",' + field + '}}'
        options = f"spark_fidelity='{mode}',spark_lazy_work={str(lazy).lower()},"
        if lazy:
            # Preserve original input bytes, including blank strings.
            options += "spark_work_format='sas',"
        config = LUA.replace("schema_provider={", options + "schema_provider={" + schema + ",")
        scope = {}
        exec(subprocess.check_output(["lua", "-e", config], cwd=ROOT, input=source, text=True), scope)
        return scope["run"]

    raw = spark.createDataFrame([(1., "2026-01-31"), (2., "2024-02-29"), (3., None)],
                                "id double, checkout_date string")
    epoch = date(1960, 1, 1)
    expected = [(1., 24121., "202601"), (2., (date(2024, 2, 15) - epoch).days, "202402"), (3., None, "     .")]

    def check(frame, original, want):
        assert frame.columns == ["id", "checkout_date", "checkout_yearmonth"]
        assert frame.dtypes[:2] == original.dtypes
        assert frame.dtypes[-1][1] == "double"
        actual = frame.orderBy("id").select("*", S.put(F.col("checkout_yearmonth"), "yymmn6.")).collect()
        assert [row[:2] for row in actual] == original.orderBy("id").collect(), actual
        assert [(row.id, row.checkout_yearmonth, row[-1]) for row in actual] == want, actual

    numeric = raw.withColumn("checkout_date", F.datediff("checkout_date", F.lit(epoch)).cast("double"))
    strings = raw.union(spark.createDataFrame([(4., ""), (5., "  ")], raw.schema))
    with_blanks = expected + [(4., None, "     ."), (5., None, "     .")]
    timestamps = raw.withColumn("checkout_date", F.concat("checkout_date", F.lit(" 19:15:00")).cast("timestamp"))
    dates = raw.withColumn("checkout_date", F.col("checkout_date").cast("date"))
    cases = [(numeric, expected), (dates, expected), (timestamps, expected), (strings, with_blanks)]
    run = compile_job("idiomatic", lazy=True)
    for frame, want in cases:
        check(run(spark, inputs={"test": frame})[0]["test"], frame, want)
    run = compile_job("idiomatic", lazy=True, character=True)
    check(run(spark, inputs={"test": strings})[0]["test"], strings, with_blanks)

    assert spark.conf.get("spark.sql.catalogImplementation") == "in-memory"
    sas = SasSession(spark, partitions={})
    for mode, frame, want in [("idiomatic", *pair) for pair in cases] + [("strict", numeric, expected)]:
        sas.write(frame, "work.test")
        try:
            compile_job(mode)(spark, partitions={})
            updated = sas.read("work.test")
            check(updated, frame, want)
            if mode != "strict":
                continue
            try:
                sas.write(updated.drop("id"), "work.test", mode="replace", allow_work_additions=True)
            except ValueError as error:
                assert "column names, order or types differ" in str(error), error
            else:
                raise AssertionError("In-place WORK update dropped an existing field")
            check(sas.read("work.test"), frame, want)
        finally:
            spark.sql("DROP TABLE work.test")
    print("Conditional checkout month passed for lazy WORK and persistent Delta")


def verify(spark, reference):
    # A nested date parser must remain small enough for JVM code generation.
    fallback = spark.conf.get("spark.sql.codegen.fallback")
    try:
        spark.conf.set("spark.sql.codegen.fallback", "false")
        verify_checkout_month(spark)
    finally:
        spark.conf.set("spark.sql.codegen.fallback", fallback)
    verify_order_date_types(spark)
    verify_year_month(spark)
    verify_date_formats(spark)
    assert format_registry.lua_source() == (ROOT/"src/sas2pyspark/dialects/format_registry.lua").read_text()
    source = Path(__file__).with_name("delta_reference.sas").read_text()
    raw = source.split("datalines;")[1].split(";")[0].strip().splitlines()
    values = [tuple(None if val == "." else float(val) for val in line.split()) for line in raw]
    src = spark.createDataFrame(values, "seq double,x double,y double")
    src.createOrReplaceTempView("src")
    program = source.split("/* BEGIN SHARED */")[1].split("/* END SHARED */")[0]
    code = subprocess.check_output(["lua", "-e", LUA], cwd=ROOT, input=program, text=True)
    assert "sasrt_" not in code
    scope = {}
    exec(code, scope)
    scope["run"](spark, partitions={})
    rows = spark.table("results").orderBy("seq").collect()
    x, y = F.col("x"), F.col("y")
    fmts = ["comma8.0", "comma12.2", "dollar12.2", "percent12.2", "best12."]
    dates = ["date7.", "date11.", "monyy7.", "yymmddn8."]
    direct = native(src.orderBy("seq").select(
        *(S.put(x, fmt) for fmt in fmts),
        S.put(x, "bands.", rules={(0, 10, "[)"): "low", (10, 20): "high", ...: "out"}),
        S.catx("-", x, y), S.mod(x, y), S.modz(x, y),
        *(S.put(0, fmt) for fmt in dates), S.put(45296, "datetime20."),
        S.put(45296, "time8."), S.put("abc", "$upcase5."),
        S.input("19600101", "yymmdd8."), S.input("01/02/1960", "anydtdte32.")))
    dynamic = src.orderBy("seq").select(*(S.putn(x, F.lit(fmt)) for fmt in fmts),
        *(S.putn(0, F.lit(fmt)) for fmt in dates), S.putn(45296, F.lit("datetime20.")),
        S.putn(45296, F.lit("time8.")), S.putc("abc", F.lit("$upcase5.")),
        S.inputn("19600101", F.lit("yymmdd8.")), S.inputn("01/02/1960", F.lit("anydtdte32."))).collect()
    for row, other, dyn in zip(rows, direct, dynamic):
        for a,b in zip(row[3:], other):
            assert a == b or isinstance(a,str) and a.rstrip()==b.rstrip(), (row.seq,a,b)
        assert dyn[:] == other[:5] + other[9:], (row.seq, dyn, other)
        assert row.rem == numeric.mod.__wrapped__(row.x,row.y) if row.x is not None else row.rem is None
    assert [r.whole.strip() for r in rows[:2]] == ["3", "-3"]
    assert [r.cents.strip() for r in rows[2:5]] == ["0.13", "-0.13", "1,234.13"]
    assert rows[7].band.strip() == "high" and rows[9].band.strip() == "low"
    assert rows[8].joined == ".-3"
    assert rows[0].parsed == 0 and rows[0].ambig == 1
    assert rows[0].stamp.strip() == "01JAN1960:12:34:56" and rows[0].clock == "12:34:56"
    assert rows[0].d7 == "01JAN60" and rows[0].d11 == "01-JAN-1960"
    assert rows[0].mon == "JAN1960" and rows[0].ymd == "19600101"
    assert rows[4].money.strip() == "$1,234.13" and rows[0].rate.strip() == "250.00%"
    assert rows[1].rate.startswith("(") and rows[1].rate.endswith("%)")
    if reference:
        check_reference(rows, reference)

    dates = spark.createDataFrame([("01/02/1960",), ("1960-01-02",), ("31FEB2023",),
                                   ("01JAN60",), ("19600102",), ("1960-01-02T12:00:00",)], "s string")
    opts = dict(datestyle="DMY", yearcutoff=1950)
    expected = [31, 1, None, 0, 1, 1]
    assert [r[0] for r in native(dates.select(S.input(F.col("s"), "anydtdte32.", **opts)))] == expected
    assert [r[0] for r in dates.select(S.inputn(F.col("s"), F.lit("anydtdte32."), **opts)).collect()] == expected
    check = native(src.select(S.cat(x, y), S.cats(x, y), S.catt(x, y), S.catx("-", x, y)))
    assert check[0][:] == ("2.52", "2.52", "2.52", "2.5-2")
    dates.createOrReplaceTempView("src")
    parse = """proc sql; select input(s,anydtdte32.) as fixed,
        inputn(s, cats('ANYDTDTE', '32.')) as dynamic,
        input('01JAN49',date7.) as y49, input('01JAN50',date7.) as y50 from src; quit;"""
    config = LUA.replace("schema_provider=", "datestyle='DMY',yearcutoff=1950,schema_provider=")
    config = config.replace("name='seq',type='numeric'", "name='s',type='character',length=32")
    exec(subprocess.check_output(["lua", "-e", config], input=parse, text=True, cwd=ROOT), scope)
    query, = scope["run"](spark, partitions={})
    actual = query.collect()
    assert [row.fixed for row in actual] == expected and [row.dynamic for row in actual] == expected, actual
    assert actual[0].y49 > 32000 and actual[0].y50 < 0, actual[0]
    # Test generated SQL as well as the DataFrame builder, including
    # fractional remainders next to exact powers of two.
    cases = [(a,b) for a in (-7., 0., 0.9, 1.5, 2**43 + 0.5, 2.**53, math.nextafter(1., 0.), 1e-200)
             for b in (0., -3., 0.1, 0.3, 1., 1e-100)]
    rems = spark.createDataFrame(cases, "x double,y double")
    rems.createOrReplaceTempView("src")
    sql = "proc sql; select x,y,mod(x,y) as fuzzy,modz(x,y) as raw from src; quit;"
    exec(subprocess.check_output(["lua", "-e", LUA], input=sql, text=True, cwd=ROOT), scope)
    query, = scope["run"](spark, partitions={})
    for result in [query, rems.select(x,y,S.mod(x,y),S.modz(x,y))]:
        for a,b,fuzzy,raw in native(result):
            assert fuzzy == numeric.mod.__wrapped__(a,b), (a,b,fuzzy)
            assert raw == numeric.modz.__wrapped__(a,b), (a,b,raw)
    extra = [("best12.", 123456.789123456), ("best12.", -123.456789123456), ("best12.", 1e-14),
             ("best12.", 1e20), ("time12.3", 45296.125), ("datetime22.3", -0.125)]
    pair = spark.range(1).select(*(expr for fmt,v in extra for expr in (S.put(v,fmt), S.putn(v,F.lit(fmt))))).first()
    assert pair[::2] == pair[1::2], pair
    assert pair[0] == "123456.78912" and pair[-1].strip() == "31DEC1959:23:59:59.875"
    print("Spark Delta format comparisons passed", len(rows), "rows")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--sas-reference")
    args = parser.parse_args()
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]")
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.warehouse.dir", tmp)
                   .config("spark.sql.ansi.enabled", "true")
                   .config("spark.sql.shuffle.partitions", 2)
                   .config("spark.databricks.delta.snapshotPartitions", 2).getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            verify(session, args.sas_reference)
        finally:
            session.stop()
