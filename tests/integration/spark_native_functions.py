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

"""Live parity checks for compiled SQL and public PySpark Column expressions."""
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F
from sas_runtime import functions as S

ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local schema={['work.a']={{name='x',type='numeric'},{name='y',type='numeric'},
                          {name='s',type='character',length=12}}}
local c=require('sas2pyspark')
local body=io.read('*a')
local res=c.transpile('data b;set a;'..body..'run;',{dialect='pyspark',schema_provider=schema})
if not res.ok then error(res.diagnostics[1].message) end
io.write(res.sql.statements[1].sql)
"""


def query(spark, body):
    sql = subprocess.check_output(["lua", "-e", LUA], cwd=ROOT, input=body, text=True)
    assert "sasrt_" not in sql, sql
    return spark.sql(sql.split(" AS\n", 1)[1])


def native(frame):
    plan = frame._jdf.queryExecution().executedPlan().toString()
    assert "Python" not in plan, plan
    return frame.collect()


def verify(spark):
    data = spark.createDataFrame([(2., 4., "  Bé  "), (None, 0., " "), (-2.5, 1., None)],
                                 "x double,y double,s string")
    data.createOrReplaceTempView("a")
    x, y, s = map(F.col, ("x", "y", "s"))

    def compare(body, *columns):
        actual = [r[3:] for r in native(query(spark, body))]
        expected = [r[:] for r in native(data.select(*columns))]
        assert actual == expected, (actual, expected)
        return actual

    compare("""a1=strip(s);a2=trim(s);a3=trimn(s);a4=upcase(s);a5=lowcase(s);
        a6=compbl(s);a7=length(s);a8=lengthn(s);a9=lengthc(s);a10=lengthm(s);
        a11=qtr(x);a12=ceil(x);a13=ceilz(x);a14=floor(x);a15=floorz(x);a16=intz(x);
        a17=rounde(x);a18=roundz(x);a19=ifc(x,s,'no','na');a20=ifn(x,1,0,2);""",
        S.strip(s), S.trim(s), S.trimn(s), S.upcase(s), S.lowcase(s), S.compbl(s),
        S.length(s), S.lengthn(s), S.lengthc(s, width=12), S.lengthm(s, width=12),
        S.qtr(x), S.ceil(x), S.ceilz(x), S.floor(x), S.floorz(x), S.intz(x),
        S.rounde(x), S.roundz(x), S.ifc(x, s, "no", "na"), S.ifn(x, 1, 0, 2))
    compare("a1=rounde(x,y);a2=roundz(x,y);a3=rounde(x,.01);",
            S.rounde(x, y), S.roundz(x, y), S.rounde(x, .01))
    stats = compare("""a1=cmiss(s,x);a2=std(x,y,.);a3=var(x,y);a4=median(x,.,y);
        a5=largest(2,x,y);a6=smallest(1,x,y);a7=median(x,x,x);a8=smallest(0,x,y);""",
        S.cmiss(s, x), S.std(x, y, None), S.var(x, y), S.median(x, None, y),
        S.largest(2, x, y), S.smallest(1, x, y), S.median(x, x, x), S.smallest(0, x, y))
    assert stats[0] == (0, 2**0.5, 2, 3, 2, 2, 2, None)
    assert stats[1] == (2, None, None, 0, None, 0, None, None)
    formats = compare("""a1=put(x,z5.);a2=put(y,8.2);a3=put(y,comma8.2);
        a4=put(y,date9.);a5=input('12345',8.2);a6=input('1960-01-01',yymmdd10.);
        a7=input('31FEB2020',date9.);a8=put(s,$char5.);""",
        S.put(x, "z5."), S.put(y, "8.2"), S.put(y, "comma8.2"), S.put(y, "date9."),
        S.input("12345", "8.2"), S.input("1960-01-01", "yymmdd10."),
        S.input("31FEB2020", "date9."), S.put(s, "$char5."))
    assert formats[0][:7] == ("00002", "    4.00", "    4.00", "05JAN1960", 123.45, 0, None)
    row = native(data.select(S.time(), S.datetime(), S.put(x, "label.", rules={(1, 3): "yes", ...: "no"}),
                             S.input("yes", "flag.", rules={"yes": 1})))[0]
    assert 0 <= row[0] < 86400 and abs(row[1] % 86400 - row[0]) < 1e-6 and row[2:] == ("yes", 1)


    try:
        S.put(x, "label.", rules={(1, 3): "a", 3: "b"})
    except ValueError as exc:
        assert "Overlapping" in str(exc)
    else:
        raise AssertionError("Overlapping ranges accepted")
    strings = compare("""a1=substr(s,3,2);a2=substr(s,5,2);a3=tranwrd(s,'B','');
        a4=scan(s,1);a5=countw(s);a6=compress(s);a7=find(s,'é');
        a8=catx('-',s,' xyz ');a9=cats(s,' x ');""",
        S.substr(S.char_pad(s, 12), 3, 2), S.substr(S.char_pad(s, 12), 5, 2),
        S.tranwrd(s, 'B', ''), S.scan(s, 1), S.countw(s), S.compress(s), S.find(s, 'é'),
        S.catx("-", s, " xyz ", character_only=True), S.cats(s, " x ", character_only=True))
    assert strings[0][:2] == ("B", " ")
    assert strings[0][3:] == ("Bé", 1, "Bé", 4, "Bé-xyz", "Béx")
    compare("a1=prxchange('s/B/X/',-1,s);a2=prxmatch('/B/',s);",
            S.prxchange("s/B/X/", -1, s), S.prxmatch("/B/", s))
    fields = data.select(S.catx("|", s, x, y), S.cats(s, x, y))
    assert fields.collect()[1][:] == (".|0", ".0")
    assert fields._jdf.queryExecution().executedPlan().toString().count("BatchEvalPython") == 1
    assert data.select(S.prxmatch(F.lit(r"/\p{L}/"), s)).first()[0] is None
    with S.strict_errors():
        bad = S.prxmatch(F.lit(r"/\p{L}/"), s)
    try:
        data.select(bad).first()
    except Exception as exc:
        assert "Unsupported PRX pattern" in str(exc), exc
    else:
        raise AssertionError("Expected a worker error for an unsupported pattern")
    assert data.select(S.divide(x, 0)).first()[0] is None
    S.register_sql(spark, ["divide"], strict=True)
    try:
        spark.sql("SELECT sasrt_divide(1D, 0D)").first()
    except Exception as exc:
        assert "ZeroDivisionError" in str(exc), exc
    else:
        raise AssertionError("Strict SQL registration did not propagate arithmetic failure")

    for unit, boundary in [("hour", 3600), ("minute", 60), ("second", 1), ("weekday", 3),
                           ("semimonth", 15), ("tenday", 10), ("hour8.7", 21600), ("weekv", 3),
                           ("yearv", 3), ("r445mon", 3), ("weekday67w", 2), ("dtsemimonth", 1296000)]:
        body = f"a1=intnx('{unit}',0,1);a2=intck('{unit}',0,{boundary});"
        result = compare(body, S.intnx(unit, 0, 1), S.intck(unit, 0, boundary))
        dynamic = data.select(S.intnx(F.lit(unit), 0, 1), S.intck(F.lit(unit), 0, boundary)).first()
        assert result[0] == dynamic[:] == (boundary, 1), (unit, result[0], dynamic)
    for unit in ["weekday", "semimonth2.2", "tenday", "hour", "r454qtr.2", "yearv"]:
        body = f"a1=intnx('{unit}',30,1,'same');a2=intck('{unit}',30,60,'c');"
        result = compare(body, S.intnx(unit, 30, 1, "same"), S.intck(unit, 30, 60, "c"))
        dynamic = data.select(S.intnx(F.lit(unit), 30, 1, "same"), S.intck(F.lit(unit), 30, 60, "c")).first()
        assert result[0] == dynamic[:], (unit, result[0], dynamic)


if __name__ == "__main__":
    with TemporaryDirectory() as work:
        session = (SparkSession.builder.master("local[2]").config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.warehouse.dir", work).config("spark.sql.ansi.enabled", "true")
                   .config("spark.ui.enabled", "false").getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            verify(session)
        finally:
            session.stop()
