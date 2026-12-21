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
from subprocess import check_output
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local r=require('sas2pyspark').transpile(io.read('*a'),{
  dialect='pyspark',spark_fidelity='MODE',spark_lazy_work=LAZY,
  schema_provider={src={{name='flag',type='numeric'},{name='x',type='numeric'},
    {name='y',type='numeric'},{name='s',type='character',length=12}}}
})
if not r.ok then error(r.diagnostics[1].code..' '..r.diagnostics[1].message) end
io.write(r.sql.python)
"""

# Use small batches to limit the size of individual Spark plans.
CASES = [
    ["md5(s)", "sha1(s)", "sha224(s)", "sha256(s)", "sha384(s)", "sha512(s)", "uuidgen(1,1)"],
    ["year(x)", "month(x)", "day(x)", "mdy(month(x),10,year(x))", "intck('month',x,y)",
     "intnx('month',x,1,'end')", "put(x,yymmn6.)", "input('123',8.)"],
    ["abs(x)", "sum(x,y)", "mean(x,y)", "min(x,y)", "max(x,y)", "round(x,1)",
     "nmiss(x,y)", "missing(s)", "ifn(x,y,0)", "sqrt(x)"],
    ["strip(s)", "compress(s,,'kd')", "upcase(s)", "substr(s,1,2)", "scan(s,1)",
     "catx('-',s,x)", "length(s)", "index(s,'a')", "ifc(x,s,'no')"],
    ["prxmatch('/a/',s)", "prxchange('s/a/b/',1,s)", "anydigit(s)", "find(s,'a')",
     "vvalue(x)", "vname(x)", "putn(y,'z5.')", "inputn('12','8.')"],
]


def verify(spark):
    source = spark.createDataFrame([(1., 2., 31., "ab123"), (0., 3., 63., "cde"), (None, 4., 96., None)],
                                   "flag double, x double, y double, s string")
    source.createOrReplaceTempView("src")
    for mode in ("idiomatic", "strict"):
        lazy = mode == "idiomatic"
        lua = LUA.replace("MODE", mode).replace("LAZY", str(lazy).lower())

        def run(name, body):
            print(mode, name, flush=True)
            scope = {}
            program = f"data {name}; set src; {body} run;"
            exec(check_output(["lua", "-e", lua], input=program, text=True), scope)
            if lazy:
                frame = scope["run"](spark, inputs={"src": source})[0][name]
            else:
                scope["run"](spark)
                frame = spark.table(name)
            return frame.orderBy("y").collect()

        rows = run("loop_attributes", """
            do;
                do i=1 to 2;
                    if flag then do;
                        length tag $8;
                        format event yymmn6.;
                        label event="Event month";
                        event=intnx('month',mdy(1,1,2024),i,'end');
                        tag=vvalue(event);
                    end;
                    else do;
                        keep y i tag;
                        tag=upcase('skip');
                    end;
                    output;
                end;
            end;
        """)
        assert list(rows[0].asDict()) == ["y", "i", "tag"]
        assert sorted((r.y, r.i, r.tag.strip()) for r in rows) == [
            (31, 1, "202402"), (31, 2, "202403"), (63, 1, "SKIP"),
            (63, 2, "SKIP"), (96, 1, "SKIP"), (96, 2, "SKIP")], rows

        rows = run("loop_functions", """
            length label $8;
            total=0;
            do i=1 to 2;
                if flag and i=1 then do;
                    label=upcase(substrn(s,1,2));
                    total=gamma(x);
                end;
                else if i=2 then do;
                    label=cats('M',put(i,z2.));
                    total=sum(total,i);
                end;
                else do;
                    label='skip';
                    total=0;
                end;
                output;
            end;
        """)
        assert sorted((r.y, r.i, r.label.strip(), round(r.total, 6)) for r in rows) == [
            (31, 1, "AB", 1), (31, 2, "M02", 3), (63, 1, "skip", 0),
            (63, 2, "M02", 2), (96, 1, "skip", 0), (96, 2, "M02", 2)], rows

        rows = run("loop_rows", """
            array nums[2] x y;
            if flag then do i=1 to dim(nums);
                do j=2 to 1 by -1;
                    if j=1 then do;
                        v=round(nums[i]/2,1);
                        d=day(intnx('month',mdy(1,1,2024),i,'end'));
                    end;
                    else do; v=-1; d=.; end;
                    if i=1 or j=1 then output;
                end;
            end;
            else output;
        """)
        assert sorted((r.y, r.i, r.j, r.v, r.d) for r in rows) == [
            (31, 1, 1, 1, 29), (31, 1, 2, -1, None), (31, 2, 1, 16, 31),
            (63, None, None, None, None), (96, None, None, None, None)], rows

        rows = run("loop_digests", """
            do i=1 to 2;
                if i=1 then h=md5(s); else h=md5('a');
                output;
            end;
        """)
        assert len(rows) == 6 and all(len(r.h) == 16 for r in rows), rows

        if lazy:
            rows = run("index_calls", """
                do i=1 to 3;
                    if i in (1,3) then do;
                        digit=anydigit(s,i);
                        piece=ksubstr(s,i,1);
                        n=divide(y,i);
                    end;
                    else do; digit=-1; piece=' '; n=0; end;
                    output;
                end;
            """)
            assert sorted((r.i, r.digit, r.piece.strip(), r.n) for r in rows if r.flag) == [
                (1, 3, "a", 31), (2, -1, "", 0), (3, 3, "1", 31/3)], rows
        print(mode, "combined loop functions passed", flush=True)

        rows = run("captures", """
            re=prxparse('/([a-z]+)([0-9]+)/');
            if prxmatch(re,s)>0 then do;
                digits=prxposn(re,2,s);
                last_group=prxparen(re);
            end;
            matched=prxmatch(re,s);
            if matched then letters=prxposn(re,1,s);
            if flag then do;
                pos=prxmatch(re,s);
                part=prxposn(re,1,s);
            end;
        """)
        assert [(r.digits.strip(), r.last_group, r.letters.strip(), r.part.strip()) for r in rows] == [
            ("123", 2, "ab", "ab"), ("", None, "", ""), ("", None, "", "")], rows
        if lazy:
            rows = run("comparisons", "if flag then result=2; else result=(index(s,'c')>0);")
            assert [r.result for r in rows] == [2, 1, 0], rows

        for j, expressions in enumerate(CASES):
            body = "".join(f"a{i}={e}; if flag then b{i}={e}; "
                           f"if flag then do; c{i}={e}; end; else do; c{i}={e}; end;"
                           for i, e in enumerate(expressions))
            rows = run(f"case{j}", body)
            assert len(rows) == 3
            for i, expr in enumerate(expressions):
                for row in rows:
                    plain, guarded, grouped = (row[f"{prefix}{i}"] for prefix in "abc")
                    if expr.startswith("uuidgen"):
                        assert len(plain) == len(grouped) == len(guarded) == 16
                    else:
                        assert plain == grouped, (mode, expr, row)
                        if row.flag:
                            assert plain == guarded, (mode, expr, row)
                    if not row.flag:
                        assert guarded is None or isinstance(guarded, (str, bytes, bytearray)) and not guarded.strip(), (expr, guarded)
        print(mode, "IF/ELSE functions passed", flush=True)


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
