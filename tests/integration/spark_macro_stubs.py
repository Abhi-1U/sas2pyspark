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

"""Run from the repository root with Lua and Spark 3.5 on PATH."""
from subprocess import check_output
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local result=require('sas2pyspark').transpile(io.read('*a'), {
    dialect='pyspark',spark_fidelity='MODE',spark_lazy_work=LAZY,retain_macros=true,
    schema_provider={src={{name='x',type='numeric'}}}
})
assert(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
assert(result.sql.requires_python and not result.sql.authoritative)
io.write(result.sql.python)
"""

PROGRAM = """
%let code=blue;
%macro review(region);
  %audit(start,region=&region);
  %let scale=%custom_rate(&region,%sysfunc(custom_today()));
  %let tier=%lookup(&scale.);
  data adjusted; set src;
    length label $16;
    amount=x*&scale;
    label="&tier.";
    double=2*&scale;
    array amounts[2] x amount;
    chosen=amounts[%pick()];
  run;
  %audit(after);
  proc sql; select amount+&scale as answer, "&tier." as category from adjusted; quit;
%mend;
%review(&code);
"""


def verify(spark):
    source = spark.createDataFrame([(4.,), (6.,)], "x double")
    source.createOrReplaceTempView("src")
    for mode in ("idiomatic", "strict"):
        lazy = mode == "idiomatic"
        lua = LUA.replace("MODE", mode).replace("LAZY", str(lazy).lower())
        scope = {}
        exec(check_output(["lua", "-e", lua], input=PROGRAM, text=True), scope)
        kwargs = {"inputs": {"src": source}} if lazy else {}
        try:
            scope["run"](spark, **kwargs)
        except NotImplementedError as error:
            assert "stub_macro_audit" in str(error)
        else:
            raise AssertionError("Blank macro silently ran")

        calls = []

        def audit(session, *args):
            assert session is spark
            calls.append(args)

        def rate(session, *args):
            assert session is spark
            calls.append(args)
            return 2.5

        def lookup(session, scale):
            assert session is spark and scale == "2.5"
            return "Tier 'A'"

        scope.update(stub_macro_audit=audit, stub_sysfunc_custom_today=lambda session: 24200,
                     stub_macro_pick=lambda session: 2,
                     stub_macro_custom_rate=rate, stub_macro_lookup=lookup)
        result = scope["run"](spark, **kwargs)
        if lazy:
            work, queries = result
            frame = work["adjusted"]
        else:
            queries = result
            frame = spark.table("adjusted")
        assert calls == [("start", "region=blue"), ("blue", "24200"), ("after",)], calls
        assert [(r.amount, r.double, r.label.rstrip(), r.chosen) for r in frame.orderBy("x").collect()] == [
            (10., 5., "Tier 'A'", 10.), (15., 5., "Tier 'A'", 15.)]
        assert [(r.answer, r.category) for r in queries[0].orderBy("answer").collect()] == [
            (12.5, "Tier 'A'"), (17.5, "Tier 'A'")]
        print(mode, "macro stubs passed", flush=True)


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
