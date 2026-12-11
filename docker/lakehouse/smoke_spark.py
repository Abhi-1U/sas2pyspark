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
