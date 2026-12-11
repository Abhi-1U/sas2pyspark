"""Exercise the deployment emitter on Spark 3.5.1 with a local Hive warehouse."""
import os
from pathlib import Path
import runpy
import subprocess
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


CLI = Path(__file__).resolve().parents[2] / "cli/sas2pyspark"


def main():
    with TemporaryDirectory() as directory:
        work = Path(directory)
        os.chdir(work)
        source = work / "program.sas"
        source.write_text("""data orders;
input ID amount;
datalines;
1 10
2 20
;
run;
proc sql;
create table totals as select id, sum(amount) as total from orders group by id;
quit;
""")
        job = work / "job.py"
        subprocess.run(["lua", str(CLI), "-t", "pyspark", "-i", str(source), "-o", str(job)], check=True)
        generated = runpy.run_path(str(job))
        source.write_text(source.read_text() + "data extra; set orders; run; proc append base=orders data=extra; run;")
        rejected = subprocess.run(["lua", str(CLI), "-t", "pyspark", "-i", str(source), "-o", "-"],
                                  capture_output=True, text=True)
        assert rejected.returncode and "SPARK-PARTITION-APPEND" in rejected.stderr, rejected.stderr
        spark = (SparkSession.builder.master("local[2]").appName("sas2pyspark deployment writer")
                 .config("spark.sql.warehouse.dir", (work / "warehouse").as_uri())
                 .config("spark.sql.shuffle.partitions", "2").enableHiveSupport().getOrCreate())
        layouts = {"default.orders": ["id"], "default.totals": ["id"]}
        try:
            for _ in range(2):
                assert generated["run"](spark, layouts) == []
            assert sorted(tuple(row) for row in spark.table("totals").collect()) == [(10, 1), (20, 2)]
            changed = spark.createDataFrame([(1., 33.)], "ID double, AMOUNT double")
            generated["write_output"](changed, "orders", layouts)
            assert sorted(tuple(row) for row in spark.table("orders").collect()) == [(20, 2), (33, 1)]
            assert len(spark.sql("SHOW PARTITIONS orders").collect()) == 2
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
