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

"""Read-only deployment check for the installed and embedded Hive session builders."""
import runpy
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from sas_runtime.hive import create_session


def check_session(factory):
    spark = factory()
    try:
        spark.sparkContext.setLogLevel("ERROR")
        # Exercise both the metastore and S3A without creating any tables or objects.
        assert spark.sql("SHOW DATABASES").take(1)
        path = spark._jvm.org.apache.hadoop.fs.Path(spark.conf.get("spark.sql.warehouse.dir"))
        fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        assert fs.exists(spark._jvm.org.apache.hadoop.fs.Path("s3a://warehouse/"))
        print("Hive catalog and warehouse accessible via", factory.__module__)
    finally:
        spark.stop()


if __name__ == "__main__":
    check_session(create_session)
    with TemporaryDirectory() as directory:
        job = Path(directory) / "hive.py"
        source = Path(directory) / "check.sas"
        source.write_text("data check_hive; x=1; run;")
        subprocess.run(["lua", "/workspace/cli/sas2pyspark", "-i", source, "-t", "pyspark",
                        "--spark-profile", "minio-hive", "-o", job], check=True)
        check_session(runpy.run_path(str(job))["create_session"])
