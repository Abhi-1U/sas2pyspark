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
  dialect='pyspark',spark_fidelity='MODE',spark_lazy_work=LAZY,
  schema_provider={src={{name='d',type='numeric',format='DATE9.'},
    {name='dt',type='numeric',format='DATETIME20.'},{name='s',type='character',length=4}}}
})
assert(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
io.write(r.sql.python)
"""
EXPRESSIONS = {
    "yr": "compress(year(d))",
    "mo": "compress(month(d))",
    "ym": "compress(year(d)||'-'||month(d))",
    "padded": "s||'X'",
    "trimmed": "strip(s)||'X'",
    "raw": "'['||month(d)||']'",
    "formatted": "compress(put(d,date9.))",
    "stamp": "compress(put(dt,datetime20.),,'kd')",
    "storage": "compress(d)",
    "hourpart": "compress(hour(dt))",
    "timepart_text": "compress(put(timepart(dt),time8.))",
    "month_text": "compress(month(datepart(dt)))",
    "precedence": "compress('Y'||year(d)+1)",
    "combined": "compress(year(d)||put(month(d),z2.))",
}


def verify(spark):
    days = (date(2024, 2, 29) - date(1960, 1, 1)).days
    source = spark.createDataFrame([(float(days), float(days*86400+45296), 'é'), (None, None, None)],
                                   "d double, dt double, s string")
    source.createOrReplaceTempView("src")
    expected = [('2024', '2', '2024-2', 'é  X', 'éX', '['+' '*11+'2]', '29FEB2024',
                 '292024123456', str(days), '12', '12:34:56', '2', 'Y2025', '202402'),
                ('.', '.', '.-.', '    X', 'X', '['+' '*11+'.]', '.', '', '.', '.', '.', '.', 'Y.', '..')]
    for mode in ("idiomatic", "strict"):
        lazy = mode == "idiomatic"
        program = "data result; set src;" + "".join(f"{k}={v};" for k,v in EXPRESSIONS.items())
        program += "run; proc sql; select d, " + ", ".join(f"{v} as {k}" for k,v in EXPRESSIONS.items())
        program += " from src; quit;"
        lua = LUA.replace("MODE", mode).replace("LAZY", str(lazy).lower())
        code = check_output(["lua", "-e", lua], input=program, text=True)
        scope = {}
        exec(compile(code, "generated.py", "exec"), scope)
        if lazy:
            work, queries = scope["run"](spark, inputs={"src": source})
            result = work["result"]
        else:
            queries = scope["run"](spark)
            result = spark.table("result")
        for frame in (result, queries[0]):
            rows = frame.orderBy(frame.d.desc_nulls_last()).select(*EXPRESSIONS).collect()
            # Ignore only the target variable's trailing storage padding.
            actual = [tuple(v.rstrip(" ") for v in row) for row in rows]
            assert actual == expected, (mode, actual)
        print(mode, "DATA and PROC SQL passed", flush=True)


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
