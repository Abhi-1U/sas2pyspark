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

"""Execute standalone PROC SQL filters and name-aligned unions in local Spark."""
from pathlib import Path
from subprocess import check_output
from tempfile import TemporaryDirectory


SOURCE = r"""proc sql;
create table present as select * from src t where
  exists (select 1 from ref r where r.id=t.id and r.x>0);
create table absent as select t.* from src t where
  not exists (select * from ref r where t.id=r.id and t.s=r.s);
create table mixed as select * from src t where x=102 or
  exists (select s from ref r where t.s=r.s);
create table earlier as select * from src t where
  exists (select 1 from src r where r.x<t.x and r.id=t.id);
create table no_match as select * from src where
  not exists (select 1 from ref where x>1000);
create table patterns as select x,
  case when s like 'D__' then 1 else 0 end as width,
  case when s like 'D!_%' escape '!' then 1 else 0 end as escaped,
  case when s not like 'D%' then 1 else 0 end as negative,
  case when s like 'a\b' then 1 else 0 end as slash,
  case when s like s then 1 else 0 end as dynamic
  from src;
create table both as select id,s,x from src union corr select s,id from ref;
create table aligned as select id,x from src union all corresponding
  select x,id,s from ref order by id;
create table stack as select id,x from src outer union corr select s,id from ref;
quit;
"""
SCHEMA = "libname,memname,name,type,length,varnum\n" + "".join(
    f"WORK,{name},id,numeric,8,1\nWORK,{name},x,numeric,8,2\nWORK,{name},s,character,12,3\n"
    for name in ("src", "ref")
)


def generate():
    with TemporaryDirectory() as directory:
        path = Path(directory)
        (path / "cases.sas").write_text(SOURCE)
        (path / "schema.csv").write_text(SCHEMA)
        return check_output([
            "lua", "cli/sas2pyspark", "--input", str(path / "cases.sas"),
            "--schema", str(path / "schema.csv"), "--target", "pyspark",
            "--output-format", "python", "--spark-code-style", "clean",
            "--spark-profile", "minio-delta", "--spark-fidelity", "idiomatic",
            "--spark-rounding", "idiomatic", "--spark-native-inputs",
            "--retain-macros", "--spark-lazy-work", "--spark-row-number", "unique",
            "--collapse-special-missing", "--standalone", "--spark-schema", "analytics",
            "--output", "-",
        ], cwd=Path(__file__).resolve().parents[2], text=True)


def verify(spark, code=None):
    code = generate() if code is None else code
    assert "sas_runtime" not in code and "addPyFile" not in code
    scope = {}
    exec(compile(code, "generated_sql_membership.py", "exec"), scope)
    src = [(1., 100., "D_"), (1., 101., "DEP "), (2., 102., "D%"), (3., 103., "a\\b"), (None, 104., None)]
    ref = [(1., 2., "D_ "), (1., 3., "D_"), (None, 1., " "), (3., -1., "w")]
    schema = "id double,x double,s string"
    frames, _ = scope["run"](spark, inputs={
        "src": spark.createDataFrame(src, schema), "ref": spark.createDataFrame(ref, schema)})
    for table, expected in {
        "present": [100, 101, 104], "absent": [101, 102, 103], "mixed": [100, 102, 104],
        "earlier": [101], "no_match": [100, 101, 102, 103, 104],
    }.items():
        assert frames[table].columns == ["id", "x", "s"], table
        actual = sorted(row.x for row in frames[table].collect())
        assert actual == expected, (table, actual)

    patterns = [tuple(row) for row in frames["patterns"].orderBy("x").collect()]
    assert patterns == [
        (100, 0, 1, 0, 0, 1), (101, 1, 0, 0, 0, 1), (102, 0, 0, 0, 0, 1),
        (103, 0, 0, 1, 1, 1), (104, 0, 0, 1, 0, 1),
    ], patterns
    assert frames["both"].columns == ["id", "s"]
    rows = frames["both"].collect()
    assert len(rows) == 6 and {(row.id, row.s.rstrip()) for row in rows} == {
        (i, (s or "").rstrip()) for i, _, s in src + ref}, rows
    assert frames["aligned"].columns == ["id", "x"]
    assert sorted((row.x, row.id) for row in frames["aligned"].collect()) == sorted(
        (x, i) for i, x, _ in src + ref)
    assert frames["stack"].columns == ["id", "x", "s"]
    stacked = frames["stack"].collect()
    assert len(stacked) == 9
    assert all(row.s.rstrip() == "" for row in stacked if row.x is not None)
    assert sorted(row.s.rstrip() for row in stacked if row.x is None) == ["", "D_", "D_", "w"]
    print("PASS standalone SQL existence filters, LIKE and corresponding unions", flush=True)


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2").getOrCreate()
    try:
        verify(spark)
    finally:
        spark.stop()
