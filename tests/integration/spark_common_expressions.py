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

"""Exercise SAS comparison, range, logical, and power operators on Spark."""
from subprocess import check_output
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local result=require('sas2pyspark').transpile(io.read('*a'),{
  dialect='pyspark',spark_fidelity='MODE',spark_lazy_work=LAZY,
  schema_provider={src={{name='id',type='numeric'},{name='x',type='numeric'},
    {name='s',type='character',length=6},{name='t',type='character',length=1}}}
})
if not result.ok then error(result.diagnostics[1].code..' '..result.diagnostics[1].message) end
io.write(result.sql.python)
"""
PROGRAM = """
data expression_results;
  set src;
  if 0 <= x < 100 then bounded=1; else bounded=0;
  if 100 gt x ge 0 then descending=1; else descending=0;
  if ^missing(x) & (x > 0 | x = -1) then logic=1; else logic=0;
  if x in (-3:-1, 1:4, 7.5) then member=1; else member=0;
  if x not in (1:4 .) then other=1; else other=0;
  if s=:'AB' then starts=1; else starts=0;
  if t=:'AB' then shorter=1; else shorter=0;
  if s in: ('AB' 'Z') then any_prefix=1; else any_prefix=0;
  if s ne: 'AB' then different=1; else different=0;
  padded=ifn(s=:'A ',1,0);
  multibyte=ifc(s=:'é','yes','no');
  sign=ifn(x>0,1,0,-77);
  raw=ifn(x,1,0,-77);
  square=x**2;
  root=x**0.5;
  inverse=x**-1;
  precedence=-2**2 + 2**3**2;
run;
"""


def verify(spark):
    data = [(1., None, None, None), (2., -3., "AB", "A"), (3., -1., "A", "A"),
            (4., 0., "ABCD", "B"), (5., 1., "Z", "Z"), (6., 1.5, "ABC", "A"),
            (7., 4., "ABé", "A"), (8., 7.5, " AB", " "), (9., 100., "aB", "a"),
            (10., 2., "éAB", "A")]
    source = spark.createDataFrame(data, "id double, x double, s string, t string")
    source.createOrReplaceTempView("src")
    for mode in ("idiomatic", "strict"):
        lazy = mode == "idiomatic"
        lua = LUA.replace("MODE", mode).replace("LAZY", str(lazy).lower())
        scope = {}
        exec(check_output(["lua", "-e", lua], input=PROGRAM, text=True), scope)
        if lazy:
            frame = scope["run"](spark, inputs={"src": source})[0]["expression_results"]
        else:
            scope["run"](spark)
            frame = spark.table("expression_results")
        rows = frame.orderBy("id").collect()
        assert len(rows) == len(data)
        for row, (key, x, s, t) in zip(rows, data):
            assert row.id == key
            assert row.bounded == row.descending == (x is not None and 0 <= x < 100), row
            assert row.logic == (x is not None and (x > 0 or x == -1)), row
            assert row.member == (x in (-3, -2, -1, 1, 2, 3, 4, 7.5)), row
            assert row.other == (x not in (1, 2, 3, 4, None)), row
            assert row.starts == (s or "").startswith("AB"), row
            assert row.shorter == (t == "A"), row
            assert row.any_prefix == (s or "").startswith(("AB", "Z")), row
            assert row.different == (not row.starts), row
            assert row.padded == ((s or "").ljust(6).startswith("A ")), row
            assert row.multibyte.rstrip() == ("yes" if (s or "").startswith("é") else "no"), row
            assert row.sign == (x is not None and x > 0), row
            assert row.raw == (-77 if x is None else int(bool(x))), row
            assert row.square == (None if x is None else x**2), row
            assert row.root == (None if x is None or x < 0 else x**0.5), row
            assert row.inverse == (None if not x else 1/x), row
            assert row.precedence == 508, row
        print(mode, "common expressions passed", flush=True)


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
