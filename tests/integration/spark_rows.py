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

"""Compile the supplied SAS fixture archive on the host and check rows in Spark."""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile
import zipfile

COMPILE = r"""
package.path='./?.lua;'..package.path
local compiler=require('sas2pyspark')
local transpile=compiler.transpile
compiler.transpile=function(source,opts) opts.dialect='spark'; return transpile(source,opts) end
local compile=require('tests.compile_adapter')
local function read(path)
    local file=assert(io.open(path))
    local text=file:read('*a')
    file:close()
    return text
end
local function positive(path,id)
    local sql,diag=compile(read(path),{case_id=id})
    assert(sql,id..': '..(diag or 'empty SQL'))
    local file=assert(io.open(id..'.sql','w'))
    file:write(sql)
    file:close()
end
for _,case in ipairs(require('tests.cases')) do
    local path='tests/input/'..case.id..'.sas'
    if case.expected=='sql' then positive(path,case.id)
    else
        local sql,diag=compile(read(path),{case_id=case.id})
        assert(not sql and diag and diag:find('[error]',1,true),case.id..': expected compiler diagnostic')
        print('DIAGNOSTIC PASS '..case.id)
    end
end
positive('temporal.sas','temporal')
"""

def prepare(archive):
    integration = Path(__file__).resolve().parent
    root = integration.parents[1]
    with tempfile.TemporaryDirectory(prefix="sas2pyspark-fixtures-") as directory, zipfile.ZipFile(archive) as source:
        scratch = Path(directory)
        for member in source.namelist():
            # Read only the known fixture directories and adapter files.
            path = Path(member)
            if path.parts and path.parts[0] == "tests" and ".." not in path.parts and (
                len(path.parts) == 2 and path.suffix == ".lua"
                or len(path.parts) == 3 and
                (path.parts[1], path.suffix) in {("input", ".sas"), ("expected", ".sql")}
            ):
                target = scratch / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(source.read(member))
        (scratch / "temporal.sas").write_bytes((integration / "spark_temporal.sas").read_bytes())
        lua_path = f"{root}/src/?.lua;{root}/src/?/init.lua;;"
        subprocess.run(["lua", "-"], input=COMPILE, text=True, cwd=scratch,
                       env={**os.environ, "LUA_PATH": lua_path}, check=True)
        fixtures = [(p.stem, (scratch / p.name).read_text(), p.read_text())
                    for p in sorted((scratch / "tests/expected").glob("*.sql"))]
        return {"fixtures": fixtures, "temporal": (scratch / "temporal.sql").read_text()}

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixtures", type=Path, help="Path to the supplied tests.zip")
    parser.add_argument("--compose-dir", type=Path, help="Run in the Compose project's spark service")
    args = parser.parse_args()
    payload = prepare(args.fixtures)
    if args.compose_dir:
        # Stream the runner to the container. It needs no fixture mounts or Lua installation.
        runner = Path(__file__).read_text()
        runner = runner[:runner.rfind('if __name__ == "__main__":')]
        script = runner + f"\ncheck({payload!r})\n"
        subprocess.run(["docker", "compose", "exec", "-T", "spark", "python", "-"],
                       cwd=args.compose_dir, input=script, text=True, check=True)
    else:
        check(payload)


def check(payload):
    import datetime as dt
    import re
    import shutil
    import uuid
    from collections import Counter
    from pyspark.sql import SparkSession

    warehouse = tempfile.mkdtemp(prefix="sas2pyspark-spark-")
    spark = (SparkSession.builder.master("local[2]").appName("sas2pyspark verification")
             .config("spark.sql.warehouse.dir", warehouse)
             .config("spark.sql.shuffle.partitions", 2).config("spark.ui.enabled", "false")
             .config("spark.sql.ansi.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    db = "sas2pyspark_" + uuid.uuid4().hex[:12]
    spark.sql(f"CREATE DATABASE {db}")
    spark.catalog.setCurrentDatabase(db)

    def register(name, ddl, rows):
        spark.createDataFrame(rows, ddl).createOrReplaceTempView(name)

    register("customers", "id double, customer_name string", [(1., "Alice"), (2., "Bob"), (3., "Cy")])
    register("orders", "order_id double, customer_id double, amount double, region string", [
        (1., 1., 1000., "US"), (2., 1., 1100., "EU"), (3., 2., 90., "US"),
        (4., 9., None, "EU"), (5., 9., -5., "US"), (6., 9., 100., "US"),
        (7., 1., 42.5, "US"), (8., 1., 1100., "EU"),
    ])
    register("people", "id double, age double", [(1., 17.), (2., 18.), (3., 16.), (4., None)])
    register("accounts", "id double, active double, balance double", [
        (1., 1., 1.), (2., 0., 40.), (3., 1., 0.), (4., 1., None), (5., None, 9.),
    ])
    register("products", "sku string, price double", [("sku-1", 10.), ("sku-2", None)])
    register("jan", "id double, amount double", [(1., 20.), (2., None)])
    register("feb", "id double, amount double, region string", [(1., 20., "EU"), (3., 30., "")])

    def execute(sql):
        for name in ["customers", "orders", "people", "accounts", "products", "jan", "feb"]:
            sql = re.sub(rf"(?i)(?:`work`|work)\.(`{name}`|{name}\b)", r"\1", sql)
        sql = re.sub(r"(?i)(?:`work`|work)\.", f"{db}.", sql)
        sql = re.sub(r'(CREATE TABLE [^\s]+) AS', r'\1 USING PARQUET AS', sql)
        result, tables = [], []
        for statement in re.split(r";\s*(?=(?:CREATE TABLE|$))", sql.strip()):
            if not statement.strip():
                continue
            target = statement.split()[2] if statement.startswith("CREATE TABLE ") else None
            dataframe = spark.sql(statement)
            if target:
                tables.append(target)
                dataframe = spark.table(target)
            result.append((dataframe.columns, dataframe.collect()))
        for table in tables:
            spark.sql(f"DROP TABLE {table}")
        return result

    def canonical(row):
        return tuple(round(v, 8) if isinstance(v, float) else v.rstrip(" ") if isinstance(v, str) else v for v in row)

    try:
        assert spark.version == "3.5.7", spark.version
        for name, actual, expected in payload["fixtures"]:
            a = execute(actual)
            b = execute(expected)
            assert len(a) == len(b), name
            for (a_cols, a_rows), (b_cols, b_rows) in zip(a, b):
                assert a_cols == b_cols, (name, a_cols, b_cols)
                if name.startswith("06"):
                    assert any(row["tier"] == "HIGH  " for row in a_rows), a_rows
                if name.startswith("08"):
                    assert any(row["region"] == " " * 10 for row in a_rows), a_rows
                a_rows, b_rows = list(map(canonical, a_rows)), list(map(canonical, b_rows))
                if name.startswith("23"):
                    assert a_rows == b_rows, (name, a_rows, b_rows)
                else:
                    assert Counter(a_rows) == Counter(b_rows), (name, a_rows, b_rows)
            print("ROWS PASS", name, flush=True)

        def day(year, month, date):
            return (dt.date(year, month, date) - dt.date(1960, 1, 1)).days

        expected = dict(before=-0.25, epoch_date=0, clock_time=45296.125, day_before=-1, fraction=86399.75,
            leap=day(2024,2,29), invalid=None, rolled=-3599.5, yr=2024, mon=2, dy=29,
            hrs=12, pre_epoch_hour=23, mins=34, sec=56.125, hms_value=45296.125, month_same=day(2024,2,29),
            quarter_end=day(2024,3,31), sunday=day(2023,12,31), week_count=1, month_discrete=1,
            month_continuous=0, reverse_continuous=0, dt_mid=43199, due=3, start_date=day(2024,1,31),
            end_date=day(2024,2,28), increment=1, dynamic_next=day(2024,2,29),
            dynamic_count=0, dynamic_missing=None)
        for zone in ["UTC", "Asia/Kolkata"]:
            spark.conf.set("spark.sql.session.timeZone", zone)
            _, rows = execute(payload["temporal"])[0]
            row = rows[0].asDict()
            for key, value in expected.items():
                assert row[key] == value, (zone, key, row[key], value)
            assert row["today_date"] == int(row["now_stamp"] // 86400), row
            assert abs(row["clock_now"] - row["now_stamp"] % 86400) < 0.00001, row
            print("TEMPORAL PASS", zone, flush=True)
    finally:
        spark.sql(f"DROP DATABASE {db} CASCADE")
        spark.stop()
        shutil.rmtree(warehouse)


if __name__ == "__main__":
    main()
