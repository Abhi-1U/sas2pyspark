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

"""Exercise MERGE shortcuts and retained date expressions on Spark/Delta."""
from datetime import date
from subprocess import check_output
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from spark_ordering import ROOT

LUA = r"""
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local r=require('sas2pyspark').transpile(io.read('*a'),{
  dialect='pyspark',spark_lazy_work=true,retain_macros=true,spark_native_inputs=NATIVE,
  schema_provider={
    orders={{name='id',type='numeric'},{name='amount',type='numeric'},{name='code',type='character',length=4}},
    delivery={{name='id',type='numeric'},{name='rate',type='numeric'}},
    labels={{name='id',type='numeric'},{name='label',type='character',length=4}}},
  observation_order={labels={unique_by={'id'}}}
})
assert(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
io.write(r.sql.python)
"""


def compile_job(program, native=True):
    code = check_output(["lua", "-e", LUA.replace("NATIVE", str(native).lower())],
                        input=program, cwd=ROOT, text=True)
    assert all(t not in code for t in ("spark.sql(", "F.expr(", "SAS.assert_unique", '"full"')), code
    scope = {}
    exec(compile(code, "generated.py", "exec"), scope)
    return scope["run"]


def verify(spark, root):
    orders = spark.createDataFrame([(1., 7., "a"), (1., None, "b"), (None, 2., "c"), (3., 4., "d")],
                                   "id double, amount double, code string")
    labels = spark.createDataFrame([(1., "one"), (None, "null"), (4., "four")], "id double, label string")
    delivery = spark.createDataFrame([(1., 3.), (1., 7.), (None, 8.), (2., 6.), (2., 5.)],
                                     "id double, rate double")
    delivery.write.format("delta").save(root + "/delivery")
    inputs = dict(orders=orders, delivery=spark.read.format("delta").load(root + "/delivery"), labels=labels)
    for native in (True, False):
        job = compile_job("""
          data kept;merge orders(in=x) labels(in=y);by id;if x=1;run;
          data unmatched;merge orders(in=x) delivery(in=y);by id;if x=0 and y=1;run;
          data filled;set kept;if missing(amount) then amount=0;run;
        """, native)
        frames, _ = job(spark, inputs=inputs)
        assert frames["kept"].columns == ["id", "amount", "code", "label"]
        assert [(r.code, r.amount, r.label) for r in frames["filled"].orderBy("code").collect()] == [
            ("a", 7, "one"), ("b", 0, "one"), ("c", 2, "null"), ("d", 4, "    ")]
        anti = frames["unmatched"]
        assert anti.columns == ["id", "amount", "code", "rate"]
        assert [tuple(r) for r in anti.orderBy("rate").collect()] == [(2, None, "    ", 5), (2, None, "    ", 6)]
        assert "LeftAnti" in anti._jdf.queryExecution().executedPlan().toString()

    dates = compile_job("""
      % let valdate=mdy(1,1,2026);
      % let date_2=mdy(month(&valdate),15,year(&valdate));
      % let date_3=intnx("months",&date_2,-11,'sameday');
      %let prev=intnx('month',&valdate,-1,'same');
      data dated;set orders;d2=&date_2;d3=&date_3;prev=&prev;run;
      proc sql;select &date_3 as d3 from orders;quit;
    """)
    epoch = date(1960, 1, 1)
    assert dates.__globals__["SAS_DATE_2"] == (date(2026, 1, 15) - epoch).days
    assert dates.__globals__["SAS_DATE_3"] == (date(2025, 2, 15) - epoch).days
    for args, expected in [
        ({}, [date(2026, 1, 15), date(2025, 2, 15), date(2025, 12, 1)]),
        (dict(sas_valdate=date(2024, 3, 31)), [date(2024, 3, 15), date(2023, 4, 15), date(2024, 2, 29)]),
    ]:
        frames, queries = dates(spark, inputs=inputs, **args)
        days = [(d - date(1960, 1, 1)).days for d in expected]
        row = frames["dated"].first()
        assert [row.d2, row.d3, row.prev] == days, row
        assert queries[0].first().d3 == days[1]

    nested = compile_job("""
      %let yr=2024;
      %let month=03;
      %let start=mdy(&month.,31,&yr.);
      %let copy=&start.;
      %let prior=intnx('month',&copy.,-1,'same');
      %let first=%sysfunc(mdy(1,1,&yr.));
      data dated; set orders; d=&copy; prev=&prior; y=&first; run;
    """)
    assert nested.__globals__["SAS_COPY"] == date(2024, 3, 31)
    for args, start, prior, year in [
        ({}, date(2024, 3, 31), date(2024, 2, 29), 2024),
        (dict(sas_yr=2025), date(2025, 3, 31), date(2025, 2, 28), 2025),
        (dict(sas_yr=2025, sas_start=date(2022, 1, 31)), date(2022, 1, 31), date(2021, 12, 31), 2025),
    ]:
        frames, _ = nested(spark, inputs=inputs, **args)
        row = frames["dated"].first()
        assert (row.d, row.prev, row.y) == tuple((d - epoch).days for d in (start, prior, date(year, 1, 1)))

    literal = compile_job("""
      %let valdate='31MAR2024'd;
      %let prior=intnx("month",&valdate,-1,"same");
      data dated;set orders;start=&valdate;prev=&prior;run;
    """)
    frames, _ = literal(spark, inputs=inputs, sas_valdate=date(2025, 3, 31))
    row = frames["dated"].first()
    assert row.start == (date(2025, 3, 31) - date(1960, 1, 1)).days
    assert row.prev == (date(2025, 2, 28) - date(1960, 1, 1)).days


if __name__ == "__main__":
    with TemporaryDirectory() as root:
        spark = (SparkSession.builder.master("local[2]")
                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.warehouse.dir", root + "/warehouse")
                 .config("spark.sql.shuffle.partitions", 2)
                 .config("spark.databricks.delta.snapshotPartitions", 2)
                 .config("spark.ui.showConsoleProgress", "false")
                 .config("spark.sql.ansi.enabled", "true").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            verify(spark, root)
            print("MERGE and date macro regressions passed", spark.version)
        finally:
            spark.stop()
