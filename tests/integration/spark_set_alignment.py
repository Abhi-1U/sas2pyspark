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

"""Exercise generated lazy SET and UNION ALL jobs against local Spark DataFrames."""
from datetime import date, datetime, timezone
from pathlib import Path
import runpy
import subprocess
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = """libname,memname,name,type,length,varnum,format
ORDER,NORTH,ID,numeric,8,1,
ORDER,NORTH,NAME,character,5,2,
ORDER,SOUTH,ID,numeric,8,1,
ORDER,SOUTH,NAME,character,12,2,
ORDER,SOUTH,START,numeric,8,3,DATE9.
ORDER,EAST,START,date,8,1,
ORDER,EAST,id,numeric,8,2,
ORDER,WEST,ID,numeric,8,1,
ORDER,WEST,DT,datetime,8,2,
"""
SOURCE = """
data work.append;
  set order.north order.south order.east order.west;
run;
data work.twice;
  set order.north order.north;
  next_id=id+1;
run;
data work.filtered;
  set order.north(where=(id>1)) order.south(rename=(name=city)) order.east(keep=id);
run;
proc sql;
  create table work.sql_append as
    select * from order.north
    union all select id as code, name as city from order.south
    union all select * from order.north where id=1;
  create table work.swapped as
    select id, start from order.east
    union all select start, id from order.east;
quit;
"""


def verify(spark, folder):
    source, schema, script = folder / "set.sas", folder / "schema.csv", folder / "set.py"
    source.write_text(SOURCE)
    schema.write_text(SCHEMA)
    subprocess.run(["lua", ROOT / "cli/sas2pyspark", "-i", source, "-s", schema,
                    "-t", "pyspark", "--spark-lazy-work", "--spark-work-format", "sas",
                    "-o", script], check=True, cwd=ROOT)
    inputs = {
        "order.north": spark.createDataFrame([(1., "A"), (2., "B")], "ID double, NAME string"),
        "order.south": spark.createDataFrame([(3, "abcdé", date(1960, 1, 2))],
                                              "ID int, NAME string, START date"),
        "order.east": spark.createDataFrame([(-1., 4.)], "START double, id double"),
        "order.west": spark.createDataFrame([(5., datetime(1960, 1, 2, 1, 2, 3, 500000, tzinfo=timezone.utc))],
                                             "ID double, DT timestamp"),
    }
    work, _ = runpy.run_path(str(script))["run"](spark, inputs=inputs)
    assert work["append"].dtypes == [("ID", "double"), ("NAME", "string"),
                                     ("START", "double"), ("DT", "double")]
    rows = work["append"].orderBy("ID").collect()
    assert rows == [
        (1., "A", None, None), (2., "B", None, None), (3., "abcd ", 1., None),
        (4., " " * 5, -1., None), (5., " " * 5, None, 90123.5)], rows
    assert work["sql_append"].columns == ["ID", "NAME"]
    assert work["sql_append"].orderBy("ID").collect() == [
        (1., "A"), (1., "A"), (2., "B"), (3., "abcdé")]
    assert work["swapped"].orderBy("id").collect() == [(-1., 4.), (4., -1.)]
    assert work["twice"].orderBy("ID").collect() == [
        (1., "A", 2.), (1., "A", 2.), (2., "B", 3.), (2., "B", 3.)]
    assert work["filtered"].orderBy("ID").collect() == [
        (2., "B", " " * 12, None), (3., " " * 5, "abcdé", 1.), (4., " " * 5, " " * 12, None)]


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                   .config("spark.sql.warehouse.dir", tmp).config("spark.sql.ansi.enabled", "true")
                   .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        try:
            verify(session, Path(tmp))
        finally:
            session.stop()
