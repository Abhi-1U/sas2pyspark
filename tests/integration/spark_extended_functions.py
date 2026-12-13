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

"""Exercise all 45 reviewed operations through the compiler and Column API."""
import math
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from uuid import UUID

from pyspark.sql import SparkSession, functions as F

from sas_runtime import functions as S

ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local result=require('sas2pyspark').transpile(io.read('*a'),{
  dialect='pyspark', schema_provider={src={{name='id',type='numeric'},
    {name='fmt',type='character',length=10}}}
})
for _,d in ipairs(result.diagnostics) do io.stderr:write(d.code,' ',d.message,'\\n') end
assert(result.ok)
io.write(result.sql.python)
"""

# Literal inputs are shared so the two implementations face the same cases.
CASES = {
    "scanq": (('a,"b,c",d', 2, ','), '"b,c"'),
    "nliteral": (("a b",), "'a b'n"),
    "inputc": (("abc", "$char2."), "ab"),
    "inputn": (("01JAN1960", "date9."), 0),
    "putc": (("x", "$char3."), "x  "),
    "putn": ((23, "z5."), "00023"),
    "choosen": ((-1, 4, 8), 8),
    "ordinal": ((2, 5, None, 1), 1),
    "whichc": (("b ", "a", "b"), 2),
    "whichn": ((2, 3, None, 2), 3),
    "css": ((1, None, 2, 3), 2),
    "cv": ((1, 2, 3), 50),
    "geomean": ((1, None, 4), 2),
    "harmean": ((2, 6), 3),
    "iqr": ((4, 2, 1, 3), 2),
    "pctl": ((25, 4, None, 2, 1, 3), 1.5),
    "uss": ((2, 3), 13),
    "compound": ((100, None, 0.1, 2), 121),
    "irr": ((2, -100, 110), 21),
    "mort": ((100, None, 0, 10), 10),
    "npv": ((21, 2, -100, 110), 0),
    "saving": ((None, 100, 0.1, 2), 231),
    "arcos": ((1,), 0), "arsin": ((1,), math.pi/2), "atan": ((1,), math.pi/4),
    "atan2": ((1, -1), 3*math.pi/4), "sin": ((0,), 0), "cos": ((0,), 1),
    "cosh": ((0,), 1), "sinh": ((0,), 0), "tan": ((0,), 0), "tanh": ((0,), 0),
}
RANDOM = {"rand": ("uniform",), "normal": (10,), "ranuni": (11,), "uniform": (12,),
          "ranbin": (13, 8, .5), "ranexp": (14,), "rannor": (15,), "ranpoi": (16, 3)}
ARGS = {**{k: v[0] for k, v in CASES.items()}, **RANDOM, "uuidgen": ()}


def literal(x):
    return "." if x is None else repr(x)


def verify(rows):
    row = rows[0].asDict()
    for name, (_, expected) in CASES.items():
        x = row["f_" + name]
        assert x is not None, name
        if isinstance(expected, str):
            assert x == expected, (name, x)
        else:
            assert math.isclose(x, expected, abs_tol=1e-9), (name, x)
    for name in RANDOM:
        values = [r["f_" + name] for r in rows]
        assert all(x is not None and math.isfinite(x) for x in values), name
        if name in ("rand", "uniform", "ranuni"):
            assert all(0 <= x < 1 for x in values) and len(set(values)) > 1
        if name in ("ranbin", "ranpoi"):
            assert all(x >= 0 and x.is_integer() for x in values)
    assert len({UUID(r.f_uuidgen) for r in rows}) == len(rows)
    assert row["a"] == "a" and row["b"] == "z"
    assert row["vn"].strip() == "id" and row["vl"].strip() == "Code"
    assert row["vv"] == row["dyn"] == "00023"


def test_functions(spark):
    src = spark.range(12).select(F.lit(23.0).alias("id", metadata={"label": "Code", "format": "z5."}),
                                 F.lit("z5.").alias("fmt"))
    src.createOrReplaceTempView("src")
    program = """data result;set src;
    label id='Code'; format id z5.;
    a='z'; b='a'; call sortc(of a b);
    vn=vname(id);vl=vlabel(id);vv=vvalue(id);dyn=putn(id,fmt);
    """
    for name, args in ARGS.items():
        program += f"f_{name}={name}({','.join(map(literal, args))});\n"
    code = subprocess.check_output(["lua", "-e", LUA], input=program + "run;", text=True, cwd=ROOT)
    scope = {}
    exec(code, scope)
    scope["run"](spark)
    verify(spark.table("result").collect())
    cols = [getattr(S, name)(*args).alias("f_" + name) for name, args in ARGS.items()]
    ordered = S.sortc("z", "a")
    verify(src.select(*cols, ordered[0].alias("a"), ordered[1].alias("b"),
                      S.vname(F.col("id")).alias("vn"), S.vlabel("id", schema=src.schema).alias("vl"),
                      S.vvalue("id", schema=src.schema).alias("vv"),
                      S.putn(F.col("id"), F.col("fmt")).alias("dyn")).collect())
    query = """proc sql;
        select inputn('123', '8.', 8, 2), putn(id,'z3.',5), inputc('abcd','$4.',2),
               putc('abcd','$4.',2), uuidgen(1,1), rand('binomial',1,5),
               rand('poisson',100), rand('normal'), rand('uniform'), vvalue(id),
               pctl(0,id,1), ordinal(1,.,id), whichn(.,1,2), mort(100,.,0,4)
        from src; quit;"""
    exec(subprocess.check_output(["lua", "-e", LUA], input=query, text=True, cwd=ROOT), scope)
    result = scope["run"](spark)[0].first()
    assert result[:4] == (1.23, "00023", "ab", "ab"), result
    assert len(result[4]) == 16 and result[5] == 5 and result[6] >= 0
    assert math.isfinite(result[7]) and 0 <= result[8] < 1
    assert result[9:] == ("23".rjust(12), 1, None, None, 25), result
    native = src.select(S.pctl(50, F.col("id"), 3), S.choosen(1, 2, 3),
                        S.sin(F.col("id")), S.rand("normal"), S.uuidgen(1, 1))
    assert "Python" not in native._jdf.queryExecution().executedPlan().toString()
    assert len(native.first()[-1]) == 16
    edge = src.select(S.pctl(100, 1, None, 2), S.pctl(0, None), S.cv(-1, 1),
                      S.whichc(" ", " "), S.harmean(1, 0), S.geomean(-1, 2), S.arcos(2),
                      S.inputn("123", F.lit("8.2")), S.mort(100, 10, None, 10)).first()
    assert tuple(edge) == (2, None, None, None, 0, None, None, 1.23, 0), edge


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]").appName("extended-functions")
                   .config("spark.sql.warehouse.dir", tmp).config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.ansi.enabled", "true").getOrCreate())
        try:
            test_functions(session)
            print("Extended functions passed")
        finally:
            session.stop()
