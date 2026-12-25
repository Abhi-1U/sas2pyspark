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

"""Check conditional assignment types in a private Delta warehouse."""
import argparse
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local r=require('sas2pyspark').transpile(io.read('*a'),{
    dialect='pyspark',spark_fidelity='MODE',spark_profile='minio-delta',spark_lazy_work=LAZY,
    schema_provider={src={{name='id',type='numeric'},{name='checkout_date',type='numeric',format='date9.'},
                          {name='code',type='character',length=6}}}
})
for _,d in ipairs(r.diagnostics) do
    if d.severity=='error' then io.stderr:write(d.code,' ',d.message,'\\n') end
end
assert(r.ok)
io.write(r.sql.python)
"""

BRANCHES = """
    format declared_day yymmn6.;
    informat parsed_day yymmdd10.;
    length fixed $2 fixed_number $4;
    if missing(checkout_date) then do;
        amount='';
        midmonth='';
        label_text='';
        declared_day='';
        parsed_day='';
        fixed='';
        fixed_number='';
    end;
    else do;
        amount=id;
        midmonth=mdy(month(checkout_date),15,year(checkout_date));
        if id=7 then label_text='OK';
        else label_text=code;
        declared_day=checkout_date;
        parsed_day=checkout_date;
        fixed='ABC';
        fixed_number=id;
    end;
    if missing(checkout_date) then calendar='' ; else calendar='15JAN2026'd;
    if missing(checkout_date) then onlyblank=''; else onlyblank='';
    if id>0 then reversed=123; else reversed='';
    if id>0 then dot=checkout_date; else dot=.;
    if id>0 then calc=''; else calc='ABC';
    first='';
    if id>0 then first=id*2;
    if id=0 then month_text=''; else month_text=put(checkout_date,yymmn6.);
    copied='';
    later='';
    if id=7 then copied=later;
    later=id;
    if id=123 then copied=later;
    if id=0 then tiny=''; else tiny=0.000005;
"""

LOOP = """
    do i=1 to 2;
        if i=1 then do;
            loop_value='';
            loop_text='';
        end;
        else do;
            loop_value=id;
            loop_text='XYZ';
        end;
        if i=1 then loop_day=''; else loop_day=mdy(1,15,2026);
        output;
    end;
"""


def compile_job(name, body, mode, lazy):
    # Compare declared character widths across all three execution paths.
    config = LUA.replace("MODE", mode).replace("LAZY", str(lazy).lower())
    if lazy:
        config = config.replace("spark_lazy_work=true,", "spark_lazy_work=true,spark_work_format='sas',")
    source = f"data work.{name}; set src; {body} run;"
    code = subprocess.check_output(["lua", "-e", config], cwd=ROOT, input=source, text=True)
    assert "# WARNING SAS-TYPE-INFERENCE" in code, name
    scope = {}
    exec(code, scope)
    return scope["run"]


def verify(spark):
    src = spark.createDataFrame([(0., None, "NONE"), (7., 24137., "SMALL"), (123., 24137., "LONGER")],
                                "id double, checkout_date double, code string")
    src.createOrReplaceTempView("src")
    for mode, lazy in (("idiomatic", True), ("idiomatic", False), ("strict", False)):
        strict = mode == "strict"

        def read(body, target):
            name = target + "_" + mode
            run = compile_job(name, body, mode, lazy)
            if lazy:
                return run(spark, inputs={"src": src})[0][name]
            run(spark, partitions={})
            info = spark.sql(f"DESCRIBE DETAIL work.{name}").first()
            assert info.format == "delta" and info.location.startswith(spark.catalog.getDatabase("work").locationUri)
            return spark.table("work." + name)

        result = read(BRANCHES, "branches")
        for col in ("amount", "midmonth", "calendar", "first"):
            assert dict(result.dtypes)[col] == ("string" if strict else "double"), result.dtypes
        rows = result.orderBy("id").collect()
        assert len(rows) == 3
        assert [r.amount for r in rows] == ([" ", "7", "*"] if strict else [None, 7., 123.]), rows
        for col in ("midmonth", "calendar"):
            assert [r[col] for r in rows] == ([" ", "*", "*"] if strict else [None, 24121., 24121.]), rows
        assert [r.first for r in rows] == ([" ", "*", "*"] if strict else [None, 14., 246.]), rows
        assert [r.label_text for r in rows] == ([" ", "O", "L"] if strict else ["      ", "OK    ", "LONGER"]), rows
        assert [r.calc for r in rows] == (["A", " ", " "] if strict else ["ABC", "   ", "   "]), rows
        assert [r.onlyblank for r in rows] == [" "] * 3, rows
        assert [r.fixed for r in rows] == ["  ", "AB", "AB"], rows
        assert [r.fixed_number for r in rows] == ["    ", "   7", " 123"], rows
        assert [r.month_text for r in rows] == ([" ", "2", "2"] if strict else ["      ", "202601", "202601"]), rows
        assert [r.copied for r in rows] == ([" ", " ", "*"] if strict else [None, None, 123.]), rows
        assert [r.tiny for r in rows] == ([" ", "0", "0"] if strict else [None, 0.000005, 0.000005]), rows
        assert [r.reversed for r in rows] == [None, 123., 123.], rows
        for col in ("declared_day", "parsed_day", "dot"):
            assert [r[col] for r in rows] == [None, 24137., 24137.], rows
        print(mode, "lazy" if lazy else "Delta", "conditional assignments passed", flush=True)

        loops = read(LOOP, "loops").orderBy("id", "i").collect()
        assert len(loops) == 6, loops
        for row in loops:
            if row.i == 1:
                want = (" ", " ", " ") if strict else (None, "   ", None)
            else:
                want = (str(int(row.id)) if row.id < 10 else "*", "X", "*") if strict else (row.id, "XYZ", 24121.)
            assert (row.loop_value, row.loop_text, row.loop_day) == want, row
        if strict:
            mixed = read("""if id then txt='ABC'; else txt=123;
                            if id=0 then num=4; else if id=7 then num='12'; else num='bad';""", "mixed")
            assert mixed.orderBy("id").select("txt", "num").collect() == [("123", 4.), ("ABC", 12.), ("ABC", None)]
        print(mode, "lazy" if lazy else "Delta", "counted DO passed", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--minio", action="store_true", help="Use a private warehouse under SAS_RUNTIME_WAREHOUSE")
    args = parser.parse_args()
    with TemporaryDirectory() as tmp:
        root = os.environ["SAS_RUNTIME_WAREHOUSE"] if args.minio else Path(tmp).as_uri()
        warehouse = root.rstrip("/") + "/assignment_types_" + uuid4().hex
        spark = (SparkSession.builder.master("local[2]")
                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.warehouse.dir", warehouse)
                 .config("spark.sql.ansi.enabled", "true")
                 .config("spark.sql.codegen.fallback", "false")
                 .config("spark.sql.shuffle.partitions", 2)
                 .config("spark.databricks.delta.snapshotPartitions", 2).getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            assert spark.conf.get("spark.sql.catalogImplementation") == "in-memory"
            assert not spark.catalog.databaseExists("work")
            spark.sql("CREATE DATABASE work")
            location = spark.catalog.getDatabase("work").locationUri
            assert warehouse.split("/")[-1] in location and (not args.minio or location.startswith("s3a://")), location
            try:
                verify(spark)
            finally:
                spark.sql("DROP DATABASE work CASCADE")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
