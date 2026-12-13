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

"""Exercise the generated SHOP list macros against an isolated Delta catalog."""
from pathlib import Path
import runpy
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

JOBS = Path(__file__).resolve().parents[2] / "examples/shop_idiomatic"
SCHEMA = [
    ("Region", "string"), ("Order_Count", "double"), ("Net_Total", "double"),
    ("Tax_Total", "double"), ("Grand_Total", "double"), ("Avg_Order", "double"),
    ("First_Order", "double"), ("Last_Order", "double"),
]


def check(spark):
    region_job = runpy.run_path(str(JOBS / "04_region_tables.py"))
    stack = runpy.run_path(str(JOBS / "06_probe_macro_runtime.py"))["macro_stack"]
    run = region_job["run"]
    orders = spark.createDataFrame(
        [("EAST", 10., 1., 11., 10.), ("EAST ", 20., 2., 22., 11.),
         ("NEW", 30., 3., 33., 12.), ("NORTH", 50., 5., 55., 13.)],
        "Region string, Net_Amount double, Tax_Amount double, Total_Amount double, Order_Date double",
    )
    spark.sql("CREATE SCHEMA SHOP")
    orders.write.format("delta").saveAsTable("SHOP.Orders_Taxed")
    run(spark, {}, sas_regions=["EAST", "CENTRAL", "NEW"])
    assert not spark.catalog.tableExists("SHOP.Region_NORTH")
    central = spark.table("SHOP.Region_CENTRAL")
    assert central.dtypes == SCHEMA and not central.take(1), central.schema
    for name in ("First_Order", "Last_Order"):
        assert central.schema[name].metadata["sas_format"].lower() == "date9."
    print("Empty CENTRAL:", central.schema.json(), flush=True)
    east = spark.table("SHOP.Region_EAST").collect()
    assert len(east) == 1 and tuple(east[0]) == ("EAST ", 2., 30., 3., 33., 16.5, 10., 11.), east
    combined = stack(spark, "EAST CENTRAL NEW", target="SHOP.All_Regions")
    assert sorted(row.Region for row in combined.collect()) == ["EAST ", "NEW  "]
    for bad in (["NORTH", "bad.name"], ["NORTH", "north"]):
        try:
            run(spark, {}, sas_regions=bad)
        except ValueError:
            pass
        else:
            raise AssertionError(bad)
        assert not spark.catalog.tableExists("SHOP.Region_NORTH")
    print("Passed mixed padding, list overrides, dynamic SET and validation", flush=True)


if __name__ == "__main__":
    with TemporaryDirectory() as warehouse:
        spark = (SparkSession.builder.master("local[2]").appName("SHOP region macro")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.warehouse.dir", Path(warehouse).as_uri())
                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .config("spark.sql.shuffle.partitions", 2)
                 .config("spark.databricks.delta.snapshotPartitions", 1)
                 .config("spark.ui.enabled", "false")
                 .config("spark.ui.showConsoleProgress", "false").getOrCreate())
        try:
            spark.sparkContext.setLogLevel("ERROR")
            check(spark)
        finally:
            spark.stop()
