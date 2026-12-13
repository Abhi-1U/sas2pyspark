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

"""Publish a generated SAS job's results to MinIO through Hive Metastore."""

from pathlib import Path
import runpy
import subprocess
from tempfile import TemporaryDirectory

from sas_runtime import create_delta_session


ROOT = Path(__file__).resolve().parents[2]


def main():
    with TemporaryDirectory() as directory:
        job = Path(directory) / "smoke_job.py"
        subprocess.run(
            [
                "lua", str(ROOT / "cli/sas2pyspark"),
                "--input", str(Path(__file__).with_name("smoke.sas")),
                "--target", "pyspark",
                "--spark-profile", "minio-delta",
                "--output", str(job),
            ],
            check=True,
        )
        spark = create_delta_session()
        try:
            spark.sparkContext.setLogLevel("WARN")
            assert spark.version == "3.5.1", spark.version
            runpy.run_path(str(job))["run"](spark)
            detail = spark.sql("DESCRIBE DETAIL lakehouse_smoke.totals").first()
            assert detail["format"] == "delta" and detail["location"].startswith("s3a://warehouse/"), detail
            row = spark.table("lakehouse_smoke.totals").first()
            assert (row.order_count, row.total) == (2.0, 40.0), row
            print(f"Spark {spark.version} wrote {detail['location']}: {row.order_count:g} rows, total {row.total:g}")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
