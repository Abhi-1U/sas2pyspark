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

"""Run PYTHONPATH=. python3 tests/integration/spark_group_summary.py from the repository root."""
from collections import Counter
from subprocess import check_output
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local result=require('sas2pyspark').transpile(io.read('*a'),{
  dialect='pyspark',spark_fidelity='idiomatic',spark_lazy_work=true,
  schema_provider={sales={
    {name='seq',type='numeric'},{name='store',type='numeric'},
    {name='category',type='character',length=4},{name='amount',type='numeric'}
  }},
  observation_order={sales={key='seq',stable=true,unique=true,source='metadata',
    sorted_by={'store','category'}}}
})
assert(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
io.write(result.sql.python)
"""
PROGRAM = """
data totals(keep=store category high low n refunds total closing);
    set sales;
    by store category;
    retain high low;
    if first.category then do; n=0; refunds=0; total=0; high=.; low=.; end;
    n+1;
    if amount<0 then refunds+1;
    total+amount;
    high=max(high,amount);
    low=min(low,amount);
    if last.category then do; closing=amount; output; end;
run;
data stores(keep=store positives positive_total average);
    set sales;
    by store category;
    if first.store then do; positives=0; positive_total=0; end;
    positives+(amount>0);
    if amount>0 then positive_total+amount;
    if last.store;
    average=positive_total/positives;
run;
"""


def run_program(spark, program, sales, arithmetic="idiomatic"):
    lua = LUA.replace("spark_lazy_work=true", f"spark_lazy_work=true,spark_arithmetic='{arithmetic}'")
    code = check_output(["lua", "-e", lua], input=program, text=True)
    scope = {}
    exec(code, scope)
    work, _ = scope["run"](spark, inputs={"sales": sales})
    return code, work


def verify(spark):
    # Shuffled input, ordinary missing below zero, equivalent character
    # spellings and a missing last value that must not be skipped.
    sales = spark.createDataFrame([
        (6., 2., "A", None), (1., None, "A", None), (4., 1., "A ", -2.),
        (2., 1., None, 3.), (5., 1., "A   ", None), (3., 1., " ", 4.),
        (7., 2., "A", 9.),
    ], "seq double,store double,category string,amount double").repartition(3)
    code, work = run_program(spark, PROGRAM, sales)
    assert code.count(".groupBy(") == 2 and "with_running_state" not in code, code
    totals = work["totals"]
    assert totals.columns == ["store", "category", "high", "low", "n", "refunds", "total", "closing"]
    assert dict(totals.dtypes) == {c: "string" if c == "category" else "double" for c in totals.columns}
    actual = Counter(tuple(row) for row in totals.collect())
    assert actual == Counter([
        (None, "A", None, None, 1, 1, 0, None),
        (1, " ", 4, 3, 2, 0, 7, 4),
        (1, "A   ", -2, -2, 2, 2, -2, None),
        (2, "A", 9, 9, 2, 1, 9, 9),
    ]), actual
    stores = work["stores"]
    assert stores.columns == ["store", "positives", "positive_total", "average"]
    actual = Counter(tuple(row) for row in stores.collect())
    assert actual == Counter([(None, 0, 0, None), (1, 2, 7, 3.5), (2, 1, 9, 9)]), actual
    print("Grouped DATA step counts, sums, extrema and last-row fields passed.")


def verify_history(spark):
    sales = spark.createDataFrame([
        (6., 2., "B", 7.), (1., None, "A", None), (4., 2., "B", 1e308),
        (3., 1., " ", 4.), (5., 2., "B", 1e308), (2., 1., None, 3.),
        (7., 2., "C", -5.), (8., 2., "C   ", None),
    ], "seq double,store double,category string,amount double").repartition(3)
    code, work = run_program(spark, """
        data detail(keep=seq n idx prev opening total)
             closing(keep=seq n idx missing_count balance high);
          set sales;
          by store category;
          retain opening high;
          if first.store then n=0;
          if first.category then do;
            idx=0; total=0; balance=0; missing_count=0; opening=amount; high=.;
          end;
          n+1;
          idx+1;
          prev=lag(amount);
          if first.category then prev=.;
          if missing(amount) then missing_count+1;
          else do; total+amount; balance+amount; high=max(high,amount); end;
          output detail;
          if last.category then output closing;
        run;
    """, sales)
    assert code.count("SAS.with_running_state(") == 1 and "reset_segment" not in code, code
    expected = {
        "detail": (["seq", "n", "idx", "prev", "opening", "total"], [
            (1, 1, 1, None, None, 0), (2, 1, 1, None, 3, 3), (3, 2, 2, 3, 3, 7),
            (4, 1, 1, None, 1e308, 1e308), (5, 2, 2, 1e308, 1e308, None),
            (6, 3, 3, 1e308, 1e308, 7), (7, 4, 1, None, -5, -5), (8, 5, 2, -5, -5, -5),
        ]),
        "closing": (["seq", "n", "idx", "missing_count", "balance", "high"], [
            (1, 1, 1, 1, 0, None), (3, 2, 2, 0, 7, 4), (6, 3, 3, 0, 7, 1e308),
            (8, 5, 2, 1, -5, -5),
        ]),
    }
    for name, (columns, rows) in expected.items():
        frame = work[name].select(*columns)
        assert all(t == "double" for _, t in frame.dtypes)
        actual = Counter(tuple(row) for row in frame.collect())
        assert actual == Counter(rows), (name, actual)
        plan = frame._jdf.queryExecution().executedPlan().toString()
        assert "SinglePartition" not in plan, plan

    # The raw SAS queue and a conditional queue cross store boundaries.
    _, work = run_program(spark, """
        data detail; set sales; by store;
          prev=lag(amount); original=prev; if first.store then prev=.;
          if amount>0 then positive=lag(amount);
        run;
    """, sales)
    row = work["detail"].filter("seq=4").select("prev", "original", "positive").first()
    assert tuple(row) == (None, 4, 4), row
    code, work = run_program(spark, """
        data totals(keep=store category total);
          set sales; by store category;
          if first.category then total=0;
          total+amount;
          if last.category;
        run;
    """, sales, arithmetic="strict")
    assert "partition_by=" in code and ".groupBy(" not in code
    assert work["totals"].filter("category='B'").first()["total"] == 7
    print("Partitioned history, overflow recovery, nullable keys and queue boundaries passed.")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                   .config("spark.sql.ansi.enabled", "true")
                   .config("spark.sql.shuffle.partitions", "2")
                   .config("spark.sql.warehouse.dir", tmp + "/warehouse")
                   .getOrCreate())
        try:
            verify(session)
            verify_history(session)
        finally:
            session.stop()
