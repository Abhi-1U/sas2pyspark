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

"""Run from the repository root with Spark 3.5 and Lua on PATH."""
from datetime import date
from subprocess import check_output
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local r=require('sas2pyspark').transpile(io.read('*a'),{
  dialect='pyspark',spark_fidelity='MODE',spark_lazy_work=LAZY,spark_loop_strategy='auto',
  schema_provider={src={{name='seq',type='numeric'},{name='flag',type='numeric'},
    {name='warranty_start_date',type='numeric',format='DATE9.'},
    {name='warranty_end_date',type='numeric',format='DATE9.'}}}
})
assert(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
io.write(r.sql.python)
"""

PROGRAM = """
data standalone;
    set src;
    if flag;
    do i = 0 to intck('MONTH', warranty_start_date, warranty_end_date);
        monthdays = day(intnx('month', warranty_start_date, 0, 'end'));
    end;
run;
data branched;
    set src;
    i = 42;
    total = 0;
    if flag then do;
        flag = 0;
        do i = 0 to intck('MONTH', warranty_start_date, warranty_end_date);
            total = total + day(intnx('month', warranty_start_date, i, 'end'));
        end;
    end;
    else do j = 3 to 1 by -1;
        total = total + j;
    end;
    exit_index = i;
run;
data monthly;
    set src;
    if flag then do i = 0 to intck('MONTH', warranty_start_date, warranty_end_date);
        monthdays = day(intnx('month', warranty_start_date, i, 'end'));
        output;
    end;
run;
data mixed;
    set src;
    if flag then do i = 0 to intck('month', warranty_start_date, warranty_end_date);
        monthdays = day(intnx('month', warranty_start_date, i, 'end'));
        output;
    end;
    else output;
run;
data nested;
    set src;
    j = 99;
    total = 0;
    do i = 1 to 2;
        if flag and i = 1 then do j = 1 to 2;
            total = total + j;
        end;
    end;
run;
data goal;
    set src;
    array rate{3} _temporary_ (0.01 0.02 0.03);
    balance = seq * 100; years = 0;
    do while (balance < 300 and years < 5);
        balance = round(balance * 1.2, 0.01);
        years = years + 1;
    end;
    remaining = seq - 2; payments = 0;
    do until (remaining <= 0);
        remaining = remaining - 1;
        payments = payments + 1;
    end;
    bonus = 0;
    do i = 1 to 3;
        if i = 2 then continue;
        bonus = round(bonus + seq * 100 * rate{i}, 0.01);
    end;
run;
data skipped;
    set src;
    do i = 1 to 2;
        j = 0;
        do until (j >= 3);
            j = j + 1;
            if j = 1 then continue;
            if j = 3 then continue;
            output;
        end;
    end;
run;
"""


def verify(spark):
    source = spark.createDataFrame([
        (1., 1., date(2024, 2, 15), "2024-04-01"),
        (2., 1., date(2025, 2, 1), "2025-02-28"),
        (3., 1., date(2025, 3, 1), "2025-02-28"),
        (4., 0., None, None),
    ], "seq double, flag double, warranty_start_date date, warranty_end_date string")
    source.createOrReplaceTempView("src")
    for mode in ("idiomatic", "strict"):
        lazy = mode == "idiomatic"
        lua = LUA.replace("MODE", mode).replace("LAZY", str(lazy).lower())
        scope = {}
        exec(check_output(["lua", "-e", lua], input=PROGRAM, text=True), scope)
        if lazy:
            work, _ = scope["run"](spark, inputs={"src": source})
        else:
            scope["run"](spark)

        def check(name, fields, expected):
            frame = work[name] if lazy else spark.table(name)
            rows = frame.orderBy("seq", "i").select(*fields.split()).collect()
            assert rows == expected, (mode, name, rows)

        check("standalone", "seq i monthdays", [(1, 3, 29), (2, 1, 28), (3, 0, None)])
        check("branched", "seq exit_index j total", [
            (1, 3, None, 90), (2, 1, None, 28), (3, 0, None, 0), (4, 42, 0, 6)])
        check("monthly", "seq i monthdays", [(1, 0, 29), (1, 1, 31), (1, 2, 30), (2, 0, 28)])
        check("mixed", "seq i monthdays", [
            (1, 0, 29), (1, 1, 31), (1, 2, 30), (2, 0, 28), (4, None, None)])
        check("nested", "seq i j total", [(1, 3, 3, 3), (2, 3, 3, 3), (3, 3, 3, 3), (4, 3, 99, 0)])
        check("goal", "seq balance years remaining payments bonus i", [
            (1, 248.83, 5, -2, 1, 4, 4), (2, 345.6, 3, -1, 1, 8, 4),
            (3, 300, 0, 0, 1, 12, 4), (4, 400, 0, 0, 2, 16, 4)])
        check("skipped", "seq i j", [(seq, i, 2) for seq in range(1, 5) for i in (1, 2)])
        print(mode, "counted and conditional DO passed", flush=True)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.ansi.enabled", "true")
                   .config("spark.sql.warehouse.dir", tmp).getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            verify(session)
        finally:
            session.stop()
