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

"""Exercise generated PROC EXPORT jobs. Set EXPORT_TEST_BUCKET for a disposable MinIO bucket."""
import csv
from datetime import datetime
from io import BytesIO, StringIO
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from openpyxl import load_workbook
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local r=require('sas2pyspark').transpile(io.read('*a'),{
    dialect='pyspark',spark_profile='minio-delta',spark_lazy_work=true,
    schema_provider={src={{name='id',type='numeric',label='Order ID'},
        {name='name',type='character',length=32},{name='opened',type='numeric',format='date9.'}}},
    observation_order={src={key='id',stable=true,unique=true,source='metadata'}}
})
assert(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
assert(r.sql.requires_python)
io.write(r.sql.python)
"""


def compile_job(source):
    job = subprocess.check_output(["lua", "-e", LUA], input=source, cwd=ROOT, text=True)
    scope = {}
    exec(compile(job, "export_job.py", "exec"), scope)
    return scope["run"]


def verify(spark, root, read):
    src = spark.createDataFrame([(2., '=2+2', None), (1., 'Éva, "X"\nSmith  ', 0.)],
                                "id double, name string, opened double").repartition(2)

    def run(program):
        return compile_job(program)(spark, inputs={"src": src})

    run(f"""
        proc export data=src outfile="{root}/report.csv" dbms=csv label replace;
        run;
        proc export data=src outfile="{root}/report.xlsx" dbms=xlsx replace;
          sheet="All rows";
        run;
        proc export data=src(keep=id name where=(id>1)) outfile="{root}/report.xlsx" dbms=xlsx;
          sheet="Subset"; putnames=no;
        run;
    """)
    assert list(csv.reader(StringIO(read("report.csv").decode()))) == [
        ["Order ID", "name", "opened"], ["1", 'Éva, "X"\nSmith', "01JAN1960"], ["2", "=2+2", ""]]
    wb = load_workbook(BytesIO(read("report.xlsx")))
    assert wb.sheetnames == ["All rows", "Subset"]
    assert list(wb["All rows"].values)[1] == (1, 'Éva, "X"\nSmith', datetime(1960, 1, 1))
    assert wb["Subset"]["B1"].value == "=2+2" and wb["Subset"]["B1"].data_type == "s"
    for dbms, body in [("csv", ""), ("xlsx", 'sheet="Subset";')]:
        before = read("report." + dbms)
        try:
            run(f'proc export data=src dbms={dbms} outfile="{root}/report.{dbms}"; {body} run;')
        except FileExistsError:
            pass
        else:
            raise AssertionError("Overwrote an existing export without REPLACE")
        assert before == read("report." + dbms)

    run(f"""
        data work.test; set src(obs=1); run;
        proc export data=work.test(keep=id name) outfile="{root}/report.csv" dbms=csv replace;
          delimiter="|"; putnames=no;
        run;
        proc export data=src(obs=0) outfile="{root}/report.xlsx" dbms=xlsx replace;
          sheet="Subset";
        run;
    """)
    assert list(csv.reader(StringIO(read("report.csv").decode()), delimiter="|")) == [
        ["1", 'Éva, "X"\nSmith']]
    wb = load_workbook(BytesIO(read("report.xlsx")))
    assert list(wb["Subset"].values) == [("id", "name", "opened")]
    assert wb["All rows"].max_row == 3


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        builder = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 2)
                   .config("spark.sql.warehouse.dir", tmp).config("spark.sql.catalogImplementation", "in-memory"))
        bucket = os.environ.get("EXPORT_TEST_BUCKET")
        if bucket:
            import boto3
            endpoint = os.environ["MINIO_ENDPOINT"]
            builder = (builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
                       .config("spark.hadoop.fs.s3a.path.style.access", "true")
                       .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https")).lower()))
        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        try:
            verify(spark, tmp, lambda name: (Path(tmp) / name).read_bytes())
            print("Local exports passed", spark.version, flush=True)
            if bucket:
                s3 = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1")
                s3.create_bucket(Bucket=bucket)
                verify(spark, "s3a://" + bucket, lambda name: s3.get_object(Bucket=bucket, Key=name)["Body"].read())
                print("MinIO exports passed", flush=True)
        finally:
            spark.stop()
